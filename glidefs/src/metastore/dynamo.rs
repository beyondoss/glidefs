//! DynamoDB, the durable fallback head store (DESIGN-v5.1 s10): the same [`MetaStore`] contract as S3 Standard, on one on-demand table whose only
//! key is `pk` (the table `scripts/ddb-table/up.sh` creates). An item is `pk` (the key under a pool namespace), `v` (the value, binary), `inc`
//! (the incarnation, 16 bytes, minted by the create: D19) and `ver` (the condition counter, 1 at the create, +1 on every write).
//!
//! * The version token (the etag) is `{inc:032x}.{ver}`. A conditional write and a conditional delete name BOTH (D18), so a stale holder of a
//!   purged incarnation is refused even when its `ver` equals the new item's. Every read is `ConsistentRead`; LIST is a consistent, paginated
//!   `Scan` to the end (an error on any page is no listing).
//! * Every decision is `glidefs_kernels::ddb_meta`'s (the condition, the reply's meaning, the value limit, the pairing verdict, the grant gate, the
//!   table clauses of the startup probe) or `metastore_reply`'s. This file builds requests, performs them and holds the gate's lock.
//! * One attempt per call. A throttle, a 5xx, a timeout, a transport error and a missing table are [`Failure::Ambiguous`] (C10).
//! * Pairing (D21 DIS-1, D22 CE-H/CE-I) and the grant gate (CE-D1): [`DdbMetaStore::connect`] reads both sentinel copies and the table's TableId and
//!   refuses to serve unless the kernel says `Paired`; [`MetaStore::before_grant`] re-validates the TableId before every grant of an existing head,
//!   single-flight, so a same-name restore is seen by a process that was running across it.
use super::{Cas, Created, Failure, MetaStore, Result, Versioned, ambiguous};
use async_trait::async_trait;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use bytes::Bytes;
use glidefs_kernels::ddb_meta::{
    self as km, Backend, Fresh, Gate, Live, Pair, PairVerdict, Rec, Resp, Table, TableVerdict, Ttl,
};
use glidefs_kernels::metastore_reply::{self, Call, Verdict};
use serde_json::{Value, json};
use std::sync::Arc;
use tokio::sync::{Mutex, Notify};

/// The DynamoDB JSON API: `target` is the operation (`GetItem`), the answer is `(http status, body)`, or `Err` for a failure to get one.
#[async_trait]
pub trait DdbApi: Send + Sync {
    async fn call(&self, target: &str, body: Value) -> std::result::Result<(u16, Value), String>;
}

/// The production transport: SigV4 over reqwest, one attempt per call, with the credentials the S3 builder resolves from the same options.
pub struct HttpApi {
    http: reqwest::Client,
    creds: object_store::aws::AmazonS3,
    region: String,
}

impl HttpApi {
    pub fn new(
        options: Vec<(String, String)>,
        region: Option<String>,
        connect_timeout: Option<std::time::Duration>,
        request_timeout: Option<std::time::Duration>,
    ) -> anyhow::Result<Self> {
        let mut b = options.into_iter().fold(
            object_store::aws::AmazonS3Builder::from_env().with_bucket_name("unused"),
            |b, (k, v)| match k.parse() {
                Ok(k) => b.with_config(k, v),
                Err(_) => b,
            },
        );
        let region = region
            .or_else(|| std::env::var("AWS_REGION").ok())
            .unwrap_or_else(|| "us-west-2".into());
        b = b.with_region(&region);
        let http = reqwest::Client::builder()
            .connect_timeout(connect_timeout.unwrap_or(std::time::Duration::from_secs(10)))
            .timeout(request_timeout.unwrap_or(std::time::Duration::from_secs(10)))
            .build()?;
        Ok(Self {
            http,
            creds: b.build()?,
            region,
        })
    }
}

#[async_trait]
impl DdbApi for HttpApi {
    async fn call(&self, target: &str, body: Value) -> std::result::Result<(u16, Value), String> {
        use object_store::aws::AwsAuthorizer;
        let cred = self
            .creds
            .credentials()
            .get_credential()
            .await
            .map_err(|e| e.to_string())?;
        let url = format!("https://dynamodb.{}.amazonaws.com/", self.region);
        let bytes = Bytes::from(serde_json::to_vec(&body).map_err(|e| e.to_string())?);
        let mut req = object_store::client::HttpRequest::new(
            object_store::client::HttpRequestBody::from(bytes.clone()),
        );
        *req.method_mut() = http::Method::POST;
        *req.uri_mut() = url.parse::<http::Uri>().map_err(|e| e.to_string())?;
        req.headers_mut().insert(
            "content-type",
            "application/x-amz-json-1.0".parse().map_err(|_| "header")?,
        );
        req.headers_mut().insert(
            "x-amz-target",
            format!("DynamoDB_20120810.{target}")
                .parse()
                .map_err(|_| "header")?,
        );
        AwsAuthorizer::new(&cred, "dynamodb", &self.region).authorize(&mut req, None);
        let (parts, _) = req.into_parts();
        let resp = self
            .http
            .post(url)
            .headers(parts.headers)
            .body(bytes)
            .send()
            .await
            .map_err(|e| e.to_string())?;
        let status = resp.status().as_u16();
        let v: Value = serde_json::from_slice(&resp.bytes().await.map_err(|e| e.to_string())?)
            .unwrap_or(Value::Null);
        Ok((status, v))
    }
}

fn s(v: &str) -> Value {
    json!({ "S": v })
}

/// `inc.ver` as the etag names it.
pub fn etag_of(inc: u128, ver: u64) -> String {
    format!("{inc:032x}.{ver}")
}

/// `(inc, ver)` of an etag; anything else names no version (`(0, 0)`: `ver` starts at 1, so it matches no item).
pub fn split_etag(e: &str) -> (u128, u64) {
    e.split_once('.')
        .and_then(|(i, n)| {
            Some((
                u128::from_str_radix(i, 16).ok().filter(|_| i.len() == 32)?,
                n.parse::<u64>().ok()?,
            ))
        })
        .unwrap_or((0, 0))
}

fn b16(x: u128) -> Value {
    json!({ "B": B64.encode(x.to_be_bytes()) })
}

fn failed_condition(v: &Value) -> bool {
    v["__type"]
        .as_str()
        .is_some_and(|t| t.ends_with("ConditionalCheckFailedException"))
}

fn table_missing(v: &Value) -> bool {
    v["__type"]
        .as_str()
        .is_some_and(|t| t.ends_with("ResourceNotFoundException"))
}

/// The reply of one request, as the kernel reads it.
fn resp_of(r: &std::result::Result<(u16, Value), String>) -> Resp {
    match r {
        Ok((200, _)) => Resp::Ok,
        Ok((_, v)) if failed_condition(v) => Resp::CondFailed {
            old_present: v["Item"].as_object().is_some_and(|i| !i.is_empty()),
        },
        Ok((_, v)) if table_missing(v) => Resp::TableMissing,
        _ => Resp::Other,
    }
}

fn why(r: &std::result::Result<(u16, Value), String>) -> String {
    match r {
        Ok((st, v)) => format!("{st} {v}"),
        Err(e) => e.clone(),
    }
}

/// A definite client error (an access or validation error): the call did not apply and no retry fixes it.
fn refused(r: &std::result::Result<(u16, Value), String>) -> Result<()> {
    if let Ok((st, v)) = r
        && matches!(st, 400 | 403)
        && !failed_condition(v)
        && !table_missing(v)
        && !v["__type"].as_str().is_some_and(|t| {
            t.ends_with("ThrottlingException")
                || t.ends_with("ProvisionedThroughputExceededException")
                || t.ends_with("RequestLimitExceeded")
                || t.ends_with("InternalServerError")
                || t.ends_with("ServiceUnavailable")
        })
    {
        return Err(Failure::Refused(format!("dynamodb: {st} {v}")));
    }
    Ok(())
}

const PAIR_KEY: &str = "__pair__";
/// The S3 copy of the sentinel, in the MetaStore the pool's S3 side uses (`P/store.pair`).
pub const PAIR_S3_KEY: &str = "P/store.pair";

/// A sentinel's bytes: `glidefs-pair/1 e=<32 hex> table=<32 hex> backend=ddb`.
fn encode_pair(p: &Pair) -> Bytes {
    let b = match p.backend {
        Backend::Ddb => "ddb",
        Backend::S3 => "s3",
    };
    Bytes::from(format!(
        "glidefs-pair/1 e={:032x} table={:032x} backend={b}",
        p.e, p.table_id
    ))
}

fn decode_pair(v: &[u8]) -> Option<Pair> {
    let t = std::str::from_utf8(v).ok()?;
    let mut it = t.split(' ');
    (it.next()? == "glidefs-pair/1").then_some(())?;
    let e = u128::from_str_radix(it.next()?.strip_prefix("e=")?, 16).ok()?;
    let table_id = u128::from_str_radix(it.next()?.strip_prefix("table=")?, 16).ok()?;
    let backend = match it.next()?.strip_prefix("backend=")? {
        "ddb" => Backend::Ddb,
        "s3" => Backend::S3,
        _ => return None,
    };
    it.next().is_none().then_some(Pair {
        e,
        table_id,
        backend,
    })
}

/// A TableId (a UUID) as 128 bits.
fn table_id_of(v: &Value) -> Option<u128> {
    let id = v["Table"]["TableId"].as_str()?;
    let hex: String = id.chars().filter(|c| *c != '-').collect();
    (hex.len() == 32)
        .then(|| u128::from_str_radix(&hex, 16).ok())
        .flatten()
}

struct GateState {
    gate: Gate,
    /// A validation is in flight (single flight: the others wait for it).
    running: bool,
    /// The TableId this process is paired with.
    table_id: u128,
}

/// The name `MetaStore::backend` answers: what a collector reads to start a pass on the DynamoDB path (`Obs::StartDdb`).
pub const BACKEND: &str = "dynamodb";

pub struct DdbMetaStore {
    api: Arc<dyn DdbApi>,
    table: String,
    /// The pool namespace: every key is stored as `{pool}/{key}`.
    pool: String,
    /// The S3 copy of the sentinel lives in the pool's S3 MetaStore.
    s3: Arc<dyn MetaStore>,
    gate: Mutex<GateState>,
    done: Notify,
}

#[derive(Debug, thiserror::Error)]
pub enum PairError {
    #[error("the pairing check could not be completed: {0}")]
    Unknown(String),
    #[error(
        "this table is not the one the pool is paired with (a restored table, another backend or no sentinel): {0}"
    )]
    Unpaired(String),
    #[error("{0}")]
    Refused(String),
}

static PAIR_REFUSED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub fn write_prometheus(out: &mut String) {
    use std::fmt::Write;
    let _ = writeln!(
        out,
        "# HELP glidefs_metastore_pair_refused_total Process starts the DynamoDB pairing or start check refused"
    );
    let _ = writeln!(out, "# TYPE glidefs_metastore_pair_refused_total counter");
    let _ = writeln!(
        out,
        "glidefs_metastore_pair_refused_total {}",
        PAIR_REFUSED.load(std::sync::atomic::Ordering::Relaxed)
    );
}

/// A sentinel write that did not create the key lost a race with another pairing (or a removal): nothing is assumed, the operator re-runs.
fn created(c: Created) -> std::result::Result<(), PairError> {
    match c {
        Created::Created(_) => Ok(()),
        other => Err(PairError::Unknown(format!(
            "a sentinel write did not apply ({other:?}): another pairing is running; re-run"
        ))),
    }
}

struct PairPlan {
    act: km::PairAct,
    s3: Rec,
    item: Rec,
    table_id: u128,
    h_empty: bool,
}

impl DdbMetaStore {
    pub fn with_api(api: Arc<dyn DdbApi>, table: &str, pool: &str, s3: Arc<dyn MetaStore>) -> Self {
        Self {
            api,
            table: table.into(),
            pool: pool.into(),
            s3,
            gate: Mutex::new(GateState {
                gate: km::gate_new(),
                running: false,
                table_id: 0,
            }),
            done: Notify::new(),
        }
    }

    /// The production store: SigV4 transport from the storage options.
    pub fn open(
        table: &str,
        pool: &str,
        s3: Arc<dyn MetaStore>,
        options: Vec<(String, String)>,
        region: Option<String>,
        connect_timeout: Option<std::time::Duration>,
        request_timeout: Option<std::time::Duration>,
    ) -> anyhow::Result<Self> {
        Ok(Self::with_api(
            Arc::new(HttpApi::new(
                options,
                region,
                connect_timeout,
                request_timeout,
            )?),
            table,
            pool,
            s3,
        ))
    }

    fn pk(&self, key: &str) -> String {
        format!("{}/{key}", self.pool)
    }

    fn pair_pk(&self) -> String {
        self.pk(PAIR_KEY)
    }

    fn user_key(&self, key: &str) -> Result<String> {
        super::parse_key(key)?;
        if key == PAIR_KEY {
            return Err(Failure::Refused(format!(
                "key {key:?} is reserved for the pairing sentinel"
            )));
        }
        Ok(self.pk(key))
    }

    fn check(&self, pk: &str, value: &Bytes) -> Result<()> {
        if km::fits(pk.len() as u64, value.len() as u64) {
            Ok(())
        } else {
            Err(Failure::Refused(format!(
                "value of {} bytes under {} is over the DynamoDB item limit",
                value.len(),
                pk
            )))
        }
    }

    // ---- request builders: pure, tested in CI ----

    fn condition(call: Call, ver: u64, inc: u128) -> (Option<String>, Value) {
        let w = km::cond(call);
        let mut parts = vec![];
        let mut vals = serde_json::Map::new();
        if w.absent {
            parts.push("attribute_not_exists(pk)".to_string());
        }
        if w.ver {
            parts.push("ver = :v".into());
            vals.insert(":v".into(), json!({ "N": ver.to_string() }));
        }
        if w.inc {
            parts.push("inc = :i".into());
            vals.insert(":i".into(), b16(inc));
        }
        (
            (!parts.is_empty()).then(|| parts.join(" AND ")),
            Value::Object(vals),
        )
    }

    fn item(&self, pk: &str, value: &Bytes, inc: u128, ver: u64) -> Value {
        json!({ "pk": s(pk), "v": { "B": B64.encode(value) }, "inc": b16(inc), "ver": { "N": ver.to_string() } })
    }

    pub fn put_request(
        &self,
        pk: &str,
        value: &Bytes,
        call: Call,
        at: Option<(u128, u64)>,
        new: (u128, u64),
    ) -> Value {
        let (inc_c, ver_c) = at.unwrap_or((0, 0));
        let (expr, vals) = Self::condition(call, ver_c, inc_c);
        let mut req = json!({ "TableName": self.table, "Item": self.item(pk, value, new.0, new.1), "ReturnValuesOnConditionCheckFailure": "ALL_OLD" });
        if let Some(e) = expr {
            req["ConditionExpression"] = json!(e);
        }
        if vals.as_object().is_some_and(|m| !m.is_empty()) {
            req["ExpressionAttributeValues"] = vals;
        }
        req
    }

    pub fn delete_request(&self, pk: &str, at: (u128, u64)) -> Value {
        let (expr, vals) = Self::condition(Call::DeleteIf, at.1, at.0);
        json!({ "TableName": self.table, "Key": { "pk": s(pk) }, "ConditionExpression": expr, "ExpressionAttributeValues": vals, "ReturnValuesOnConditionCheckFailure": "ALL_OLD" })
    }

    pub fn get_request(&self, pk: &str) -> Value {
        let consistent = !cfg!(feature = "mut_ddb_eventual_read");
        json!({ "TableName": self.table, "Key": { "pk": s(pk) }, "ConsistentRead": consistent })
    }

    pub fn scan_request(&self, prefix: &str, start: Option<&Value>) -> Value {
        let consistent = !cfg!(feature = "mut_ddb_eventual_read");
        let mut req = json!({ "TableName": self.table, "ConsistentRead": consistent, "ProjectionExpression": "pk", "FilterExpression": "begins_with(pk, :p)", "ExpressionAttributeValues": { ":p": s(&self.pk(prefix)) } });
        if let Some(k) = start {
            req["ExclusiveStartKey"] = k.clone();
        }
        req
    }

    // ---- calls ----

    async fn send(&self, target: &str, body: Value) -> std::result::Result<(u16, Value), String> {
        self.api.call(target, body).await
    }

    async fn create_pk(&self, pk: &str, value: Bytes) -> Result<Created> {
        self.check(pk, &value)?;
        let inc: u128 = rand::random();
        let r = self
            .send(
                "PutItem",
                self.put_request(pk, &value, Call::Create, None, (inc, 1)),
            )
            .await;
        refused(&r)?;
        match metastore_reply::verdict(Call::Create, km::answer(Call::Create, resp_of(&r))) {
            Verdict::Applied => Ok(Created::Created(etag_of(inc, 1))),
            Verdict::Rejected => Ok(Created::AlreadyExists),
            Verdict::DeletedConcurrently => Ok(Created::DeletedConcurrently),
            Verdict::Ambiguous => Err(ambiguous("dynamodb", "create", why(&r))),
        }
    }

    async fn put_if_pk(&self, pk: &str, etag: &str, value: Bytes) -> Result<Cas> {
        self.check(pk, &value)?;
        let (inc, ver) = split_etag(etag);
        let next = ver
            .checked_add(1)
            .ok_or_else(|| Failure::Refused("the version counter is exhausted".into()))?;
        let r = self
            .send(
                "PutItem",
                self.put_request(pk, &value, Call::PutIf, Some((inc, ver)), (inc, next)),
            )
            .await;
        refused(&r)?;
        match metastore_reply::verdict(Call::PutIf, km::answer(Call::PutIf, resp_of(&r))) {
            Verdict::Applied => Ok(Cas::Put(etag_of(inc, next))),
            Verdict::Rejected => Ok(Cas::Precondition),
            Verdict::DeletedConcurrently | Verdict::Ambiguous => {
                Err(ambiguous("dynamodb", "put_if", why(&r)))
            }
        }
    }

    async fn delete_if_pk(&self, pk: &str, etag: &str) -> Result<bool> {
        let r = self
            .send("DeleteItem", self.delete_request(pk, split_etag(etag)))
            .await;
        refused(&r)?;
        match metastore_reply::verdict(Call::DeleteIf, km::answer(Call::DeleteIf, resp_of(&r))) {
            Verdict::Applied => Ok(true),
            Verdict::Rejected => Ok(false),
            Verdict::DeletedConcurrently | Verdict::Ambiguous => {
                Err(ambiguous("dynamodb", "delete_if", why(&r)))
            }
        }
    }

    async fn get_pk(&self, pk: &str) -> Result<Option<Versioned>> {
        let r = self.send("GetItem", self.get_request(pk)).await;
        refused(&r)?;
        let (200, v) = r.as_ref().map_err(|e| ambiguous("dynamodb", "get", e))? else {
            return Err(ambiguous("dynamodb", "get", why(&r)));
        };
        let Some(item) = v
            .get("Item")
            .filter(|i| i.as_object().is_some_and(|m| !m.is_empty()))
        else {
            return Ok(None);
        };
        let bad = |w: &str| ambiguous("dynamodb", "get", format!("item {pk}: {w}"));
        let value = B64
            .decode(item["v"]["B"].as_str().ok_or_else(|| bad("no value"))?)
            .map_err(|_| bad("value is not base64"))?;
        let inc = B64
            .decode(
                item["inc"]["B"]
                    .as_str()
                    .ok_or_else(|| bad("no incarnation"))?,
            )
            .ok()
            .and_then(|b| <[u8; 16]>::try_from(b).ok())
            .map(u128::from_be_bytes)
            .ok_or_else(|| bad("bad incarnation"))?;
        let ver = item["ver"]["N"]
            .as_str()
            .and_then(|n| n.parse::<u64>().ok())
            .ok_or_else(|| bad("no version"))?;
        Ok(Some(Versioned {
            value: Bytes::from(value),
            etag: etag_of(inc, ver),
        }))
    }

    /// Every key of the table under `pk_prefix`, as stored (a consistent Scan to the end; an error on any page is no listing).
    async fn scan(&self, prefix: &str) -> Result<Vec<String>> {
        let mut out = Vec::new();
        let mut start: Option<Value> = None;
        loop {
            let r = self
                .send("Scan", self.scan_request(prefix, start.as_ref()))
                .await;
            refused(&r)?;
            let Ok((200, v)) = &r else {
                return Err(ambiguous("dynamodb", "list", why(&r)));
            };
            for it in v["Items"].as_array().into_iter().flatten() {
                let pk = it["pk"]["S"]
                    .as_str()
                    .ok_or_else(|| ambiguous("dynamodb", "list", "an item without a pk"))?;
                out.push(pk.to_string());
            }
            match v.get("LastEvaluatedKey").filter(|k| k.is_object()) {
                Some(k) if !cfg!(feature = "mut_ddb_list_stops_at_first_page") => {
                    start = Some(k.clone())
                }
                _ => return Ok(out),
            }
        }
    }

    // ---- the table: DescribeTable, TTL, pairing, the grant gate ----

    /// `DescribeTable`: the table's TableId, status and deletion protection.
    async fn describe(&self) -> (Live, Option<(bool, bool)>) {
        match self
            .send("DescribeTable", json!({ "TableName": self.table }))
            .await
        {
            Ok((200, v)) => match table_id_of(&v) {
                Some(id) => (
                    Live::Id(id),
                    Some((
                        v["Table"]["TableStatus"].as_str() == Some("ACTIVE"),
                        v["Table"]["DeletionProtectionEnabled"].as_bool() == Some(true),
                    )),
                ),
                None => (Live::Err, None),
            },
            Ok((_, v)) if table_missing(&v) => (Live::NotFound, None),
            _ => (Live::Err, None),
        }
    }

    async fn ttl(&self) -> Ttl {
        match self
            .send("DescribeTimeToLive", json!({ "TableName": self.table }))
            .await
        {
            Ok((200, v)) => match v["TimeToLiveDescription"]["TimeToLiveStatus"].as_str() {
                Some("DISABLED") => Ttl::Disabled,
                Some("ENABLED" | "ENABLING") => Ttl::Enabled,
                _ => Ttl::Unknown,
            },
            _ => Ttl::Unknown,
        }
    }

    async fn read_pair(&self) -> (Rec, Rec) {
        let item = match self.get_pk(&self.pair_pk()).await {
            Ok(None) => Rec::Absent,
            Ok(Some(v)) => decode_pair(&v.value).map_or(Rec::Unreadable, Rec::Is),
            Err(_) => Rec::Unreadable,
        };
        let s3 = match self.s3.get(PAIR_S3_KEY).await {
            Ok(None) => Rec::Absent,
            Ok(Some(v)) => decode_pair(&v.value).map_or(Rec::Unreadable, Rec::Is),
            Err(_) => Rec::Unreadable,
        };
        (s3, item)
    }

    /// The table clauses of the startup probe (K11): ACTIVE, TTL disabled, deletion protection on.
    pub async fn check_table(&self) -> std::result::Result<(), PairError> {
        let (_, t) = self.describe().await;
        let table = Table {
            active: t.is_some_and(|t| t.0),
            ttl: self.ttl().await,
            protected: t.is_some_and(|t| t.1),
        };
        match km::table_verdict(table) {
            TableVerdict::Pass => Ok(()),
            TableVerdict::Wait => Err(PairError::Unknown(format!(
                "table {} is not ACTIVE or its TTL cannot be read",
                self.table
            ))),
            TableVerdict::RefuseTtl => Err(PairError::Refused(format!(
                "table {} has TTL enabled: no TTL roots (D4)",
                self.table
            ))),
            TableVerdict::RefuseUnprotected => Err(PairError::Refused(format!(
                "table {} has no deletion protection: a same-name restore must be a deliberate act (CE-D1)",
                self.table
            ))),
        }
    }

    /// The pairing check: DescribeTable, both sentinel copies, the kernel's verdict. On `Paired` the gate takes the table's id.
    pub async fn check_pair(&self) -> std::result::Result<(), PairError> {
        let (live, _) = self.describe().await;
        let (s3, item) = self.read_pair().await;
        match km::pair_verdict(s3, item, live) {
            PairVerdict::Paired => {
                if let Live::Id(id) = live {
                    self.gate.lock().await.table_id = id;
                }
                Ok(())
            }
            PairVerdict::Unknown => Err(PairError::Unknown(format!(
                "live {live:?}, s3 sentinel {s3:?}, item sentinel {item:?}"
            ))),
            PairVerdict::Unpaired => Err(PairError::Unpaired(format!(
                "live {live:?}, s3 sentinel {s3:?}, item sentinel {item:?}"
            ))),
        }
    }

    /// Whether the pool has no head on either side (CE-I): no key of this pool's DynamoDB namespace but the sentinel, and no head of the S3 metastore
    /// (`P/h/{4 hex}/{vol}` at the root or under `exports/{pool}/`), which an S3-era pool's volumes live at and would be orphaned by a pairing. Both
    /// listings are complete (a scan to the end; an S3 LIST of the metastore), an error on either is no answer.
    async fn heads_empty(&self) -> std::result::Result<bool, PairError> {
        let w = |e: Failure| PairError::Unknown(e.to_string());
        let ddb = self
            .scan("")
            .await
            .map_err(w)?
            .iter()
            .all(|k| *k == self.pair_pk());
        let s3 = self.s3_heads_empty().await?;
        Ok(ddb && s3)
    }

    async fn s3_heads_empty(&self) -> std::result::Result<bool, PairError> {
        Ok(!self
            .s3
            .any_head()
            .await
            .map_err(|e| PairError::Unknown(e.to_string()))?)
    }

    /// The explicit first pairing (an operator act, DESIGN-v5.1 s10: "operator tool, once"), one write at a time: read both sentinels and the live
    /// table, ask the kernel's `pair_plan`, do its one write, and ask again. Neither sentinel: the S3 copy is created, then (next step) the item takes
    /// its bytes. A crash between the two leaves the S3 copy for the live table, and a re-run copies it into the item (same `E`). Both present: nothing
    /// is written and the check says whether they match this table (a different table or backend is refused). An item with no S3 copy is a table
    /// paired to ANOTHER store: refused (`repair` is the act). Nothing is ever overwritten.
    pub async fn pair(&self) -> std::result::Result<(), PairError> {
        let w = |e: Failure| PairError::Unknown(e.to_string());
        let mut plan = self.plan_pair().await?;
        if plan.act == km::PairAct::PutS3 {
            let bytes = encode_pair(&Pair {
                e: rand::random(),
                table_id: plan.table_id,
                backend: Backend::Ddb,
            });
            created(self.s3.create(PAIR_S3_KEY, bytes).await.map_err(w)?)?;
            // The item is the NEXT step, planned from what is now read: it follows only an S3 copy that exists (`pair_plan`).
            plan = self.plan_pair().await?;
        }
        match plan.act {
            km::PairAct::PutItem => {
                let Rec::Is(p) = plan.s3 else {
                    unreachable!("pair_plan: PutItem only over a readable S3 sentinel")
                };
                created(
                    self.create_pk(&self.pair_pk(), encode_pair(&p))
                        .await
                        .map_err(w)?,
                )?;
            }
            // Both present: the check says whether they are this table's (a re-run is then a no-op). Otherwise refused, with the reason.
            km::PairAct::Refuse if matches!((plan.s3, plan.item), (Rec::Is(_), Rec::Is(_))) => {}
            km::PairAct::Refuse | km::PairAct::PutS3 => {
                return Err(PairError::Refused(format!(
                    "first pairing refused: sentinels {:?} / {:?}, live table {:032x}, no head on either side: {}",
                    plan.s3, plan.item, plan.table_id, plan.h_empty
                )));
            }
        }
        self.check_pair().await
    }

    async fn plan_pair(&self) -> std::result::Result<PairPlan, PairError> {
        let (live, _) = self.describe().await;
        let Live::Id(table_id) = live else {
            return Err(PairError::Unknown(format!("DescribeTable: {live:?}")));
        };
        let (s3, item) = self.read_pair().await;
        let h_empty = self.heads_empty().await?;
        Ok(PairPlan {
            act: km::pair_plan(s3, item, table_id, h_empty),
            s3,
            item,
            table_id,
            h_empty,
        })
    }

    /// The operator's re-pair (FA-operator: "restored, I accept the loss", or the way out of "item with no S3 copy"): the kernel's `repair_plan`
    /// refuses an S3 side that holds heads, an unreadable or other-backend sentinel and a pool with no sentinel (that is `pair`); a pair that matches
    /// is a no-op. Otherwise both copies are rewritten with the live TableId and a new `E`, the item first (a crash between leaves two `E`s, which
    /// the check refuses and a re-run rewrites).
    pub async fn repair(&self) -> std::result::Result<(), PairError> {
        let (live, _) = self.describe().await;
        let Live::Id(table_id) = live else {
            return Err(PairError::Unknown(format!("DescribeTable: {live:?}")));
        };
        let (s3, item) = self.read_pair().await;
        let s3_h_empty = self.s3_heads_empty().await?;
        match km::repair_plan(s3, item, table_id, s3_h_empty) {
            km::RepairAct::Noop => return self.check_pair().await,
            km::RepairAct::Refuse => {
                return Err(PairError::Refused(format!(
                    "repair refused: sentinels {s3:?} / {item:?}, live table {table_id:032x}, no S3 head: {s3_h_empty}"
                )));
            }
            km::RepairAct::Rewrite => {}
        }
        let bytes = encode_pair(&Pair {
            e: rand::random(),
            table_id,
            backend: Backend::Ddb,
        });
        let w = |e: Failure| PairError::Unknown(e.to_string());
        match self.get_pk(&self.pair_pk()).await.map_err(w)? {
            Some(v) => drop(
                self.put_if_pk(&self.pair_pk(), &v.etag, bytes.clone())
                    .await
                    .map_err(w)?,
            ),
            None => drop(
                self.create_pk(&self.pair_pk(), bytes.clone())
                    .await
                    .map_err(w)?,
            ),
        }
        match self.s3.get(PAIR_S3_KEY).await.map_err(w)? {
            Some(v) => drop(
                self.s3
                    .put_if(PAIR_S3_KEY, &v.etag, bytes)
                    .await
                    .map_err(w)?,
            ),
            None => drop(self.s3.create(PAIR_S3_KEY, bytes).await.map_err(w)?),
        }
        self.gate.lock().await.gate = km::gate_new();
        self.check_pair().await
    }

    /// The start check (CE-I): the pairing check, and then no S3 head (`ddb_meta::start_verdict`). Costs one LIST page for `h/` plus one per pool of
    /// `exports/` (plus one delimiter LIST of the pools) per start, over the check_pair's DescribeTable and two sentinel reads; a failed LIST is waited out.
    async fn check_start(&self) -> std::result::Result<(), PairError> {
        self.check_pair().await?;
        let heads = self
            .s3
            .any_head()
            .await
            .map_err(|e| PairError::Unknown(e.to_string()))?;
        match km::start_verdict(PairVerdict::Paired, heads) {
            PairVerdict::Paired => Ok(()),
            _ => Err(PairError::Unpaired("the S3 metadata store holds volume heads: this pool is an S3 pool, not a DynamoDB one (CE-I)".into())),
        }
    }

    /// The process start: wait out an unanswered table or sentinel (backoff `initial` doubling to `max`), refuse a table that breaks a clause
    /// or is not the paired one.
    pub async fn connect(
        &self,
        initial: std::time::Duration,
        max: std::time::Duration,
    ) -> anyhow::Result<()> {
        let mut delay = initial;
        loop {
            let r = match self.check_table().await {
                Ok(()) => self.check_start().await,
                e => e,
            };
            match r {
                Ok(()) => return Ok(()),
                Err(PairError::Unknown(w)) => {
                    tracing::warn!(error = %w, retry_in = ?delay, "dynamodb metadata store not verifiable yet; waiting");
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(max);
                }
                Err(e) => {
                    PAIR_REFUSED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    tracing::error!(error = %e, "dynamodb metadata store refused (glidefs_metastore_pair_refused_total)");
                    return Err(e.into());
                }
            }
        }
    }

    /// CE-D1: a grant of an existing head waits for a DescribeTable that began after the grant was asked for and returned the paired TableId.
    async fn validate_grant(&self) -> Result<()> {
        let ticket = {
            let g = self.gate.lock().await;
            km::ask(&g.gate)
        };
        loop {
            let mut g = self.gate.lock().await;
            if km::may_grant(&g.gate, ticket) {
                return Ok(());
            }
            if g.gate.latched {
                return Err(Failure::Refused("the table is not the one this pool is paired with (a restore or another table): no grant (CE-D1)".into()));
            }
            if g.running {
                let wait = self.done.notified();
                tokio::pin!(wait);
                wait.as_mut().enable();
                drop(g);
                wait.await;
                continue;
            }
            g.running = true;
            let (gate, n) = km::begin(g.gate);
            g.gate = gate;
            let paired = g.table_id;
            drop(g);
            let (live, _) = self.describe().await;
            let fresh = match live {
                Live::Id(id) if id == paired => Fresh::Match,
                Live::Id(_) => Fresh::Mismatch,
                Live::NotFound | Live::Err => Fresh::Failed,
            };
            let mut g = self.gate.lock().await;
            g.gate = km::finish(g.gate, n, fresh);
            g.running = false;
            self.done.notify_waiters();
            if fresh == Fresh::Failed {
                return Err(ambiguous(
                    "dynamodb",
                    "before_grant",
                    format!("DescribeTable {live:?}"),
                ));
            }
        }
    }
}

#[async_trait]
impl MetaStore for DdbMetaStore {
    async fn create(&self, key: &str, value: Bytes) -> Result<Created> {
        let pk = self.user_key(key)?;
        self.create_pk(&pk, value).await
    }

    async fn put_if(&self, key: &str, etag: &str, value: Bytes) -> Result<Cas> {
        let pk = self.user_key(key)?;
        self.put_if_pk(&pk, etag, value).await
    }

    async fn delete_if(&self, key: &str, etag: &str) -> Result<bool> {
        let pk = self.user_key(key)?;
        self.delete_if_pk(&pk, etag).await
    }

    async fn get(&self, key: &str) -> Result<Option<Versioned>> {
        let pk = self.user_key(key)?;
        self.get_pk(&pk).await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<String>> {
        let under = if prefix.is_empty() {
            String::new()
        } else {
            format!("{}/", super::parse_prefix(prefix)?.as_ref())
        };
        let strip = format!("{}/", self.pool);
        let mut keys = Vec::new();
        for pk in self.scan(&under).await? {
            let Some(k) = pk.strip_prefix(&strip) else {
                return Err(ambiguous(
                    "dynamodb",
                    "list",
                    format!("{pk} is not under {strip}"),
                ));
            };
            if k != PAIR_KEY {
                keys.push(k.to_string());
            }
        }
        Ok(keys)
    }

    fn backend(&self) -> &'static str {
        BACKEND
    }

    fn max_value_bytes(&self) -> usize {
        km::MAX_VALUE as usize
    }

    async fn before_grant(&self) -> Result<()> {
        self.validate_grant().await
    }

    async fn pairing(&self) -> Option<PairVerdict> {
        Some(match self.check_pair().await {
            Ok(()) => PairVerdict::Paired,
            Err(PairError::Unpaired(_)) => PairVerdict::Unpaired,
            Err(PairError::Unknown(_) | PairError::Refused(_)) => PairVerdict::Unknown,
        })
    }
}
