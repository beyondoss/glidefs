//! DynamoDB, the durable fallback head store (DESIGN-v5.1 s10): the same [`MetaStore`] contract as S3 Standard, on one on-demand table whose only
//! key is `pk` (the table `scripts/ddb-table/up.sh` creates). An item is `pk` (the key under a pool namespace), `v` (the value, binary), `inc`
//! (the incarnation, 16 bytes, minted by the create: D19) and `ver` (the condition counter, 1 at the create, +1 on every write).
//!
//! * The version token (the etag) is `{inc:032x}.{ver}`. A conditional write and a conditional delete name BOTH (D18), so a stale holder of a
//!   purged incarnation is refused even when its `ver` equals the new item's. Every read is `ConsistentRead`; LIST is a consistent, paginated
//!   `Scan` to the end (an error on any page is no listing).
//! * Every decision is `glidefs_kernels::ddb_meta`'s (the condition, the reply's meaning, the value limit, the pairing verdict, the grant gate, the
//!   table clauses of the startup probe) or `metastore_reply`'s. This file builds requests and performs them.
//! * One attempt per call. A throttle, a 5xx, a timeout, a transport error and a missing table are [`Failure::Ambiguous`] (C10).
//! * Pairing (D21 DIS-1, D22 CE-H/CE-I) and the grant gate (CE-D1) are `paired.rs`'s: [`Paired::connect`] reads both sentinel copies and the table's TableId and
//!   refuses to serve unless the kernel says `Paired`; [`MetaStore::before_grant`] re-validates the TableId before every grant of an existing head,
//!   single-flight, so a same-name restore is seen by a process that was running across it.
use super::paired::{Paired, Table};
use super::{Cas, Created, Failure, MetaStore, Result, Versioned, ambiguous, head_write_timeout};
use async_trait::async_trait;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use bytes::Bytes;
use glidefs_kernels::ddb_meta::{self as km, Live, Resp, Ttl};
use glidefs_kernels::metastore_reply::{self, Call, Verdict};
use serde_json::{Value, json};
use std::sync::Arc;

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
    /// The region's endpoint; a test names a stub's.
    url: String,
}

impl HttpApi {
    pub fn new(options: Vec<(String, String)>, region: Option<String>, connect_timeout: Option<std::time::Duration>, request_timeout: Option<std::time::Duration>) -> anyhow::Result<Self> {
        let mut b = options.into_iter().fold(object_store::aws::AmazonS3Builder::from_env().with_bucket_name("unused"), |b, (k, v)| match k.parse() {
            Ok(k) => b.with_config(k, v),
            Err(_) => b,
        });
        let region = region.or_else(|| std::env::var("AWS_REGION").ok()).unwrap_or_else(|| "us-west-2".into());
        b = b.with_region(&region);
        let mut http = reqwest::Client::builder().connect_timeout(connect_timeout.unwrap_or(std::time::Duration::from_secs(10)));
        // Every request of this client is a head's or the table's, the reads too: there is one attempt per call, so a longer bound only holds
        // the caller (an attach, a flush, a drain) that much longer before the same `Ambiguous`.
        if let Some(t) = head_write_timeout(request_timeout) {
            http = http.timeout(t);
        }
        let http = http.build()?;
        let url = format!("https://dynamodb.{region}.amazonaws.com/");
        Ok(Self { http, creds: b.build()?, region, url })
    }

    #[cfg(test)]
    pub(crate) fn at(mut self, url: String) -> Self {
        self.url = url;
        self
    }
}

#[async_trait]
impl DdbApi for HttpApi {
    async fn call(&self, target: &str, body: Value) -> std::result::Result<(u16, Value), String> {
        use object_store::aws::AwsAuthorizer;
        let cred = self.creds.credentials().get_credential().await.map_err(|e| e.to_string())?;
        let bytes = Bytes::from(serde_json::to_vec(&body).map_err(|e| e.to_string())?);
        let mut req = object_store::client::HttpRequest::new(object_store::client::HttpRequestBody::from(bytes.clone()));
        *req.method_mut() = http::Method::POST;
        *req.uri_mut() = self.url.parse::<http::Uri>().map_err(|e| e.to_string())?;
        req.headers_mut().insert("content-type", "application/x-amz-json-1.0".parse().map_err(|_| "header")?);
        req.headers_mut().insert("x-amz-target", format!("DynamoDB_20120810.{target}").parse().map_err(|_| "header")?);
        AwsAuthorizer::new(&cred, "dynamodb", &self.region).authorize(&mut req, None);
        let (parts, _) = req.into_parts();
        let resp = self.http.post(&self.url).headers(parts.headers).body(bytes).send().await.map_err(|e| e.to_string())?;
        let status = resp.status().as_u16();
        let v: Value = serde_json::from_slice(&resp.bytes().await.map_err(|e| e.to_string())?).unwrap_or(Value::Null);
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
    e.split_once('.').and_then(|(i, n)| Some((u128::from_str_radix(i, 16).ok().filter(|_| i.len() == 32)?, n.parse::<u64>().ok()?))).unwrap_or((0, 0))
}

fn b16(x: u128) -> Value {
    json!({ "B": B64.encode(x.to_be_bytes()) })
}

fn failed_condition(v: &Value) -> bool {
    v["__type"].as_str().is_some_and(|t| t.ends_with("ConditionalCheckFailedException"))
}

fn table_missing(v: &Value) -> bool {
    v["__type"].as_str().is_some_and(|t| t.ends_with("ResourceNotFoundException"))
}

/// The reply of one request, as the kernel reads it.
fn resp_of(r: &std::result::Result<(u16, Value), String>) -> Resp {
    match r {
        Ok((200, _)) => Resp::Ok,
        Ok((_, v)) if failed_condition(v) => Resp::CondFailed { old_present: v["Item"].as_object().is_some_and(|i| !i.is_empty()) },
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
        && !v["__type"].as_str().is_some_and(|t| t.ends_with("ThrottlingException") || t.ends_with("ProvisionedThroughputExceededException") || t.ends_with("RequestLimitExceeded") || t.ends_with("InternalServerError") || t.ends_with("ServiceUnavailable"))
    {
        return Err(Failure::Refused(format!("dynamodb: {st} {v}")));
    }
    Ok(())
}

/// A UUID (a TableId, a Firestore database's `uid`) as 128 bits.
pub(super) fn uuid_bits(id: &str) -> Option<u128> {
    let hex: String = id.chars().filter(|c| *c != '-').collect();
    (hex.len() == 32).then(|| u128::from_str_radix(&hex, 16).ok()).flatten()
}

/// The name `MetaStore::backend` answers: what a collector reads to start a pass on the DynamoDB path (`Obs::StartDdb`).
pub const BACKEND: &str = "dynamodb";

/// The DynamoDB head store: the table, paired.
pub type DdbMetaStore = Paired<DdbTable>;

pub struct DdbTable {
    api: Arc<dyn DdbApi>,
    table: String,
    /// The pool namespace: every key is stored as `{pool}/{key}`.
    pool: String,
}

impl DdbMetaStore {
    pub fn with_api(api: Arc<dyn DdbApi>, table: &str, pool: &str, s3: Arc<dyn MetaStore>) -> Self {
        Paired::new(DdbTable { api, table: table.into(), pool: pool.into() }, s3)
    }

    /// The production store: SigV4 transport from the storage options.
    pub fn open(table: &str, pool: &str, s3: Arc<dyn MetaStore>, options: Vec<(String, String)>, region: Option<String>, connect_timeout: Option<std::time::Duration>, request_timeout: Option<std::time::Duration>) -> anyhow::Result<Self> {
        Ok(Self::with_api(Arc::new(HttpApi::new(options, region, connect_timeout, request_timeout)?), table, pool, s3))
    }
}

impl DdbTable {
    fn pk(&self, key: &str) -> String {
        format!("{}/{key}", self.pool)
    }

    fn check_item(&self, pk: &str, value: &Bytes) -> Result<()> {
        if km::fits(pk.len() as u64, value.len() as u64) {
            Ok(())
        } else {
            Err(Failure::Refused(format!("value of {} bytes under {} is over the DynamoDB item limit", value.len(), pk)))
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
        ((!parts.is_empty()).then(|| parts.join(" AND ")), Value::Object(vals))
    }

    fn item(&self, pk: &str, value: &Bytes, inc: u128, ver: u64) -> Value {
        json!({ "pk": s(pk), "v": { "B": B64.encode(value) }, "inc": b16(inc), "ver": { "N": ver.to_string() } })
    }

    pub fn put_request(&self, pk: &str, value: &Bytes, call: Call, at: Option<(u128, u64)>, new: (u128, u64)) -> Value {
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
        self.check_item(pk, &value)?;
        let inc: u128 = rand::random();
        let r = self.send("PutItem", self.put_request(pk, &value, Call::Create, None, (inc, 1))).await;
        refused(&r)?;
        match metastore_reply::verdict(Call::Create, km::answer(Call::Create, resp_of(&r))) {
            Verdict::Applied => Ok(Created::Created(etag_of(inc, 1))),
            Verdict::Rejected => Ok(Created::AlreadyExists),
            Verdict::DeletedConcurrently => Ok(Created::DeletedConcurrently),
            Verdict::Ambiguous => Err(ambiguous("dynamodb", "create", why(&r))),
        }
    }

    async fn put_if_pk(&self, pk: &str, etag: &str, value: Bytes) -> Result<Cas> {
        self.check_item(pk, &value)?;
        let (inc, ver) = split_etag(etag);
        let next = ver.checked_add(1).ok_or_else(|| Failure::Refused("the version counter is exhausted".into()))?;
        let r = self.send("PutItem", self.put_request(pk, &value, Call::PutIf, Some((inc, ver)), (inc, next))).await;
        refused(&r)?;
        match metastore_reply::verdict(Call::PutIf, km::answer(Call::PutIf, resp_of(&r))) {
            Verdict::Applied => Ok(Cas::Put(etag_of(inc, next))),
            Verdict::Rejected => Ok(Cas::Precondition),
            Verdict::DeletedConcurrently | Verdict::Ambiguous => Err(ambiguous("dynamodb", "put_if", why(&r))),
        }
    }

    async fn delete_if_pk(&self, pk: &str, etag: &str) -> Result<bool> {
        let r = self.send("DeleteItem", self.delete_request(pk, split_etag(etag))).await;
        refused(&r)?;
        match metastore_reply::verdict(Call::DeleteIf, km::answer(Call::DeleteIf, resp_of(&r))) {
            Verdict::Applied => Ok(true),
            Verdict::Rejected => Ok(false),
            Verdict::DeletedConcurrently | Verdict::Ambiguous => Err(ambiguous("dynamodb", "delete_if", why(&r))),
        }
    }

    async fn get_pk(&self, pk: &str) -> Result<Option<Versioned>> {
        let r = self.send("GetItem", self.get_request(pk)).await;
        refused(&r)?;
        let (200, v) = r.as_ref().map_err(|e| ambiguous("dynamodb", "get", e))? else { return Err(ambiguous("dynamodb", "get", why(&r))) };
        let Some(item) = v.get("Item").filter(|i| i.as_object().is_some_and(|m| !m.is_empty())) else { return Ok(None) };
        let bad = |w: &str| ambiguous("dynamodb", "get", format!("item {pk}: {w}"));
        let value = B64.decode(item["v"]["B"].as_str().ok_or_else(|| bad("no value"))?).map_err(|_| bad("value is not base64"))?;
        let inc = B64.decode(item["inc"]["B"].as_str().ok_or_else(|| bad("no incarnation"))?).ok().and_then(|b| <[u8; 16]>::try_from(b).ok()).map(u128::from_be_bytes).ok_or_else(|| bad("bad incarnation"))?;
        let ver = item["ver"]["N"].as_str().and_then(|n| n.parse::<u64>().ok()).ok_or_else(|| bad("no version"))?;
        Ok(Some(Versioned { value: Bytes::from(value), etag: etag_of(inc, ver) }))
    }

    /// Every key of the table under `pk_prefix`, as stored (a consistent Scan to the end; an error on any page is no listing).
    async fn scan(&self, prefix: &str) -> Result<Vec<String>> {
        let mut out = Vec::new();
        let mut start: Option<Value> = None;
        loop {
            let r = self.send("Scan", self.scan_request(prefix, start.as_ref())).await;
            refused(&r)?;
            let Ok((200, v)) = &r else { return Err(ambiguous("dynamodb", "list", why(&r))) };
            for it in v["Items"].as_array().into_iter().flatten() {
                let pk = it["pk"]["S"].as_str().ok_or_else(|| ambiguous("dynamodb", "list", "an item without a pk"))?;
                out.push(pk.to_string());
            }
            match v.get("LastEvaluatedKey").filter(|k| k.is_object()) {
                Some(k) if !cfg!(feature = "mut_ddb_list_stops_at_first_page") => start = Some(k.clone()),
                _ => return Ok(out),
            }
        }
    }
}

#[async_trait]
impl Table for DdbTable {
    const BACKEND: &'static str = BACKEND;
    const PAIR_NAME: &'static str = "ddb";

    async fn create(&self, key: &str, value: Bytes) -> Result<Created> {
        self.create_pk(&self.pk(key), value).await
    }

    async fn put_if(&self, key: &str, etag: &str, value: Bytes) -> Result<Cas> {
        self.put_if_pk(&self.pk(key), etag, value).await
    }

    async fn delete_if(&self, key: &str, etag: &str) -> Result<bool> {
        self.delete_if_pk(&self.pk(key), etag).await
    }

    async fn get(&self, key: &str) -> Result<Option<Versioned>> {
        self.get_pk(&self.pk(key)).await
    }

    async fn keys(&self, under: &str) -> Result<Vec<String>> {
        let strip = format!("{}/", self.pool);
        let strip_one = |pk: String| pk.strip_prefix(&strip).map(str::to_string).ok_or_else(|| ambiguous(BACKEND, "list", format!("{pk} is not under {strip}")));
        self.scan(under).await?.into_iter().map(strip_one).collect()
    }

    /// `DescribeTable`: the table's TableId, status and deletion protection.
    async fn describe(&self) -> (Live, Option<(bool, bool)>) {
        match self.send("DescribeTable", json!({ "TableName": self.table })).await {
            Ok((200, v)) => match v["Table"]["TableId"].as_str().and_then(uuid_bits) {
                Some(id) => (Live::Id(id), Some((v["Table"]["TableStatus"].as_str() == Some("ACTIVE"), v["Table"]["DeletionProtectionEnabled"].as_bool() == Some(true)))),
                None => (Live::Err, None),
            },
            Ok((_, v)) if table_missing(&v) => (Live::NotFound, None),
            _ => (Live::Err, None),
        }
    }

    async fn ttl(&self) -> Ttl {
        match self.send("DescribeTimeToLive", json!({ "TableName": self.table })).await {
            Ok((200, v)) => match v["TimeToLiveDescription"]["TimeToLiveStatus"].as_str() {
                Some("DISABLED") => Ttl::Disabled,
                Some("ENABLED" | "ENABLING") => Ttl::Enabled,
                _ => Ttl::Unknown,
            },
            _ => Ttl::Unknown,
        }
    }
}
