//! The live adapters: S3 Standard through the production store builders (`parse_url_opts`, `s3_conditional_delete`) plus a raw
//! multipart create-only adapter, and DynamoDB. Only the `live_*` tests (`-- --ignored`) reach AWS; the DynamoDB request builders and
//! page loop are pure and are tested (with mutants) in CI. The live DynamoDB legs are not on main (#285 on layout-v51 brings them); the adapter stays so the pure test and the merge keep one text.
use super::backend::{ConditionalDelete, ContractStore, MultipartCreate};
use super::spec::*;
use async_trait::async_trait;
use glidefs::parse_object_store::{S3Delete, s3_conditional_delete};
use object_store::ObjectStore;
use object_store::aws::{AmazonS3, AmazonS3Builder, AwsAuthorizer};
use object_store::path::Path;
use serde_json::{Value, json};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

fn region() -> String {
    std::env::var("AWS_REGION").unwrap_or_else(|_| "us-west-2".into())
}

/// A fresh random id for a run's namespace: never the pid, which a later run can share.
pub fn run_id() -> String {
    format!("{:016x}", rand::random::<u64>())
}

/// The hard request budget of one live leg (about 1,000 nominal): past it the leg PANICS, so no change to the suite or the adapters can
/// quietly turn a low-volume leg into load (rule: never load S3 or DynamoDB). Every request an adapter sends is spent here.
pub const BUDGET: u64 = 1200;

#[derive(Default)]
pub struct Budget(AtomicU64);

impl Budget {
    pub fn spend(&self) {
        let n = self.0.fetch_add(1, Relaxed) + 1;
        assert!(n <= BUDGET, "a live leg is over its request budget of {BUDGET}: it is low-volume by rule");
    }
    pub fn used(&self) -> u64 {
        self.0.load(Relaxed)
    }
}

/// An S3 leg's store: every call but a multipart create (whose raw requests the multipart adapter spends) costs one request.
pub struct Counted {
    pub inner: Arc<dyn ContractStore>,
    pub budget: Arc<Budget>,
}

#[async_trait]
impl ContractStore for Counted {
    async fn call(&self, op: &Op) -> Outcome {
        if !matches!(op, Op::Put { cond: Cond::CreateMultipart, .. }) {
            self.budget.spend();
        }
        self.inner.call(op).await
    }
}

struct S3Cd(S3Delete);
#[async_trait]
impl ConditionalDelete for S3Cd {
    async fn delete_if_match(&self, key: &Path, etag: &str) -> Result<bool, String> {
        self.0.delete_if_match(key, etag).await
    }
}

/// The options the production server is given: its region, and (a hosted runner exports them, the production builder reads no
/// environment) the credentials of the environment.
fn s3_options() -> Vec<(String, String)> {
    let mut o = vec![("aws_region".to_string(), region())];
    for (env, key) in [("AWS_ACCESS_KEY_ID", "aws_access_key_id"), ("AWS_SECRET_ACCESS_KEY", "aws_secret_access_key"), ("AWS_SESSION_TOKEN", "aws_session_token")] {
        if let Ok(v) = std::env::var(env) {
            o.push((key.to_string(), v));
        }
    }
    o
}

/// The store and conditional delete for a bucket, under a random prefix `run`. The conditional delete is the production one; the store is
/// built with the production options and ONE difference: `max_retries` 0 (production keeps the default 10), because `object_store` retries
/// inside one call, where nothing can count the requests: with none, one call is one request and [`Budget`] counts requests, not calls. A 5xx or
/// a timeout is then an ambiguous answer (C10) at once, which the spec already allows (the leg's spec has `lost_retry_rejects` off: no retry exists to reject a write's own landing).
pub fn s3(bucket: &str, run: &str) -> (Arc<dyn ObjectStore>, Arc<dyn ConditionalDelete>, Path) {
    let url: url::Url = format!("s3://{bucket}/glidefs-store-contract/{run}").parse().unwrap();
    let mut b = AmazonS3Builder::new().with_url(url.to_string()).with_retry(object_store::RetryConfig { max_retries: 0, ..Default::default() });
    for (k, v) in s3_options() {
        if let Ok(k) = k.parse::<object_store::aws::AmazonS3ConfigKey>() {
            b = b.with_config(k, v);
        }
    }
    let store = b.build().expect("the S3 store");
    let cd = s3_conditional_delete(&url, s3_options(), None, None).expect("the production conditional delete").expect("an S3 url");
    (Arc::new(store), Arc::new(S3Cd(cd)), Path::from(format!("glidefs-store-contract/{run}")))
}

/// Raw signed S3 requests: what `object_store` cannot send (`If-None-Match` on `CompleteMultipartUpload`).
pub struct S3Mp {
    store: AmazonS3,
    http: reqwest::Client,
    bucket: String,
    region: String,
    calls: Arc<Budget>,
}

impl S3Mp {
    pub fn new(bucket: &str, calls: Arc<Budget>) -> Self {
        let region = region();
        let store = AmazonS3Builder::from_env().with_bucket_name(bucket).with_region(&region).build().expect("AWS credentials");
        S3Mp { store, http: reqwest::Client::new(), bucket: bucket.into(), region, calls }
    }

    async fn raw(&self, method: http::Method, path: &Path, query: &str, body: Vec<u8>, extra: &[(&'static str, &str)]) -> Result<(u16, Option<String>, String), String> {
        self.calls.spend();
        let cred = self.store.credentials().get_credential().await.map_err(|e| e.to_string())?;
        let url = format!("https://s3.{}.amazonaws.com/{}/{}{}", self.region, self.bucket, path, query);
        let bytes = bytes::Bytes::from(body);
        let mut req = object_store::client::HttpRequest::new(object_store::client::HttpRequestBody::from(bytes.clone()));
        *req.method_mut() = method.clone();
        *req.uri_mut() = url.parse::<http::Uri>().map_err(|e| e.to_string())?;
        for (k, v) in extra {
            req.headers_mut().insert(*k, v.parse().unwrap());
        }
        AwsAuthorizer::new(&cred, "s3", &self.region).authorize(&mut req, None);
        let (parts, _) = req.into_parts();
        let r = self.http.request(method, url).headers(parts.headers).body(bytes).timeout(std::time::Duration::from_secs(20)).send().await.map_err(|e| e.to_string())?;
        let (st, etag) = (r.status().as_u16(), r.headers().get("etag").and_then(|v| v.to_str().ok()).map(str::to_string));
        Ok((st, etag, r.text().await.unwrap_or_default()))
    }

    /// Initiate and upload the one part; `Ok((upload id, part ETag))`.
    pub async fn initiate(&self, path: &Path, bytes: Vec<u8>) -> Result<(String, String), String> {
        let (_, _, xml) = self.raw(http::Method::POST, path, "?uploads", vec![], &[]).await?;
        let id = xml.split("<UploadId>").nth(1).and_then(|x| x.split("</UploadId>").next()).ok_or(format!("no UploadId in {xml}"))?.to_string();
        match self.raw(http::Method::PUT, path, &format!("?partNumber=1&uploadId={id}"), bytes, &[]).await {
            Ok((200, Some(etag), _)) => Ok((id, etag)),
            other => {
                self.abort(path, &id).await;
                Err(format!("UploadPart: {other:?}"))
            }
        }
    }

    pub async fn abort(&self, path: &Path, id: &str) {
        let _ = self.raw(http::Method::DELETE, path, &format!("?uploadId={id}"), vec![], &[]).await;
    }

    /// Complete with `If-None-Match: *`. A 200 can carry an `<Error>` body (S3 documents it): that is not a completion.
    pub async fn complete(&self, path: &Path, id: &str, part_etag: &str) -> Outcome {
        let done = format!("<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{part_etag}</ETag></Part></CompleteMultipartUpload>");
        match self.raw(http::Method::POST, path, &format!("?uploadId={id}"), done.into_bytes(), &[("if-none-match", "*")]).await {
            Ok((200, _, xml)) if !xml.contains("<Error>") => {
                let etag = xml.split("<ETag>").nth(1).and_then(|x| x.split("</ETag>").next()).map(|e| e.replace("&quot;", "\""));
                match etag {
                    Some(etag) => Outcome::Reply(Reply::PutOk { etag }),
                    None => Outcome::Ambiguous,
                }
            }
            Ok((412 | 409, _, _)) => {
                self.abort(path, id).await;
                Outcome::Reply(Reply::AlreadyExists)
            }
            Ok((200, _, xml)) if xml.contains("<Code>PreconditionFailed</Code>") => {
                self.abort(path, id).await;
                Outcome::Reply(Reply::AlreadyExists)
            }
            _ => Outcome::Ambiguous,
        }
    }
}

#[async_trait]
impl MultipartCreate for S3Mp {
    async fn create(&self, key: &Path, bytes: Vec<u8>) -> Outcome {
        match self.initiate(key, bytes).await {
            Ok((id, part)) => self.complete(key, &id, &part).await,
            Err(_) => Outcome::Ambiguous,
        }
    }
}

#[derive(Debug)]
pub struct MultipartProbe {
    /// The key exists before the upload starts: Complete with `If-None-Match: *` must answer 412.
    pub complete_over_existing: u16,
    /// The key is created BETWEEN initiate and Complete: Complete must be refused (the condition is tested at Complete).
    pub race_refused: bool,
    /// Neither refusal replaced the existing bytes.
    pub existing_intact: bool,
    /// The same on a key that does not exist (the control: must complete).
    pub control_completes: bool,
}

/// Does `CompleteMultipartUpload` with `If-None-Match: *` refuse an existing key, and a key created between initiate and Complete?
/// (`object_store`'s `put_multipart_opts` carries no condition, so GlideFS's large-pack PUT does not use it.) Any failure aborts its upload.
pub async fn multipart_create_only(bucket: &str, run: &str) -> Result<MultipartProbe, String> {
    let mp = S3Mp::new(bucket, Arc::new(Budget::default()));
    let k = |n: &str| Path::from(format!("glidefs-store-contract/{run}/mp-{n}"));
    // 1. the key exists before initiate
    let existing = k("existing");
    mp.store.put(&existing, "existing".into()).await.map_err(|e| e.to_string())?;
    let (id, part) = mp.initiate(&existing, b"multipart".to_vec()).await?;
    let (st, ..) = mp.raw(http::Method::POST, &existing, &format!("?uploadId={id}"), format!("<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{part}</ETag></Part></CompleteMultipartUpload>").into_bytes(), &[("if-none-match", "*")]).await?;
    if st != 200 {
        mp.abort(&existing, &id).await;
    }
    // 2. the key is created between initiate and Complete
    let raced = k("raced");
    let (id, part) = mp.initiate(&raced, b"multipart".to_vec()).await?;
    mp.store.put(&raced, "winner".into()).await.map_err(|e| e.to_string())?;
    let race = mp.complete(&raced, &id, &part).await;
    let intact = mp.store.get(&existing).await.map_err(|e| e.to_string())?.bytes().await.map_err(|e| e.to_string())?.as_ref() == b"existing"
        && mp.store.get(&raced).await.map_err(|e| e.to_string())?.bytes().await.map_err(|e| e.to_string())?.as_ref() == b"winner";
    // 3. the control
    let control = k("absent");
    let c = mp.create(&control, b"multipart".to_vec()).await;
    for p in [&existing, &raced, &control] {
        let _ = mp.store.delete(p).await;
    }
    Ok(MultipartProbe { complete_over_existing: st, race_refused: race == Outcome::Reply(Reply::AlreadyExists), existing_intact: intact, control_completes: matches!(c, Outcome::Reply(Reply::PutOk { .. })) })
}

/// A DynamoDB adapter mutant (the adapter's own code is what these break; they are caught by pure tests in CI).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DdbMutant {
    /// D18: the CAS condition drops the incarnation (`n = :n` only).
    DropsInc,
    /// A read without `ConsistentRead`.
    EventualRead,
    /// A LIST that stops after its first page.
    StopsAtFirstPage,
}

/// DynamoDB through its JSON API, signed with SigV4 by the same signer the S3 conditional delete uses. One attempt per call. The
/// design's rules (metastore DESIGN s2, s4.3, s7, s10): `ConsistentRead` on every read, a version for the ETag (`inc.n`: by default
/// `inc` is a fresh random id on every write, so the ETag is unique for ever; in counter mode `n` counts within an incarnation `inc`,
/// D18), items of at most 400 KB. LIST is a `Query` of one partition, or (scan mode) a consistent, paginated `Scan` (axiom
/// E-ddb-scan-current: a Scan with ConsistentRead, paginated to the end with no error, returns every item present throughout; it is
/// unordered by contract, so the adapter sorts and C8b is not claimed for it).
pub struct Dynamo {
    counter: bool,
    scan: bool,
    pub mutant: Option<DdbMutant>,
    http: reqwest::Client,
    creds: Arc<AmazonS3>,
    region: String,
    table: String,
    /// Scan/Query page size: small, so a LIST really paginates.
    limit: Option<u32>,
    pub calls: Budget,
}

impl Dynamo {
    pub async fn new(table: &str) -> Self {
        let region = region();
        let creds = AmazonS3Builder::from_env().with_bucket_name("unused").with_region(&region).build().expect("AWS credentials");
        Dynamo {
            counter: false,
            scan: false,
            mutant: None,
            http: reqwest::Client::builder().timeout(std::time::Duration::from_secs(10)).build().unwrap(),
            creds: Arc::new(creds),
            region,
            table: table.into(),
            limit: None,
            calls: Budget::default(),
        }
    }

    /// Counter versions guarded by an incarnation (D18), listed by a consistent paginated Scan with a page size of 2.
    pub async fn counter_scan(table: &str) -> Self {
        Dynamo { counter: true, scan: true, limit: Some(2), ..Dynamo::new(table).await }
    }

    pub fn with_mutant(mut self, m: DdbMutant) -> Self {
        self.mutant = Some(m);
        self
    }

    /// A namespace of this table: partition `run`, sort keys under `ns/`.
    pub fn namespace(self: &Arc<Self>, run: &str, ns: &str) -> DynNs {
        DynNs { d: self.clone(), pk: run.to_string(), ns: ns.to_string() }
    }

    /// One API call: `Ok((status, body))`, or `Err` for a transport failure.
    async fn api(&self, target: &str, body: Value) -> Result<(u16, Value), String> {
        self.calls.spend();
        let cred = self.creds.credentials().get_credential().await.map_err(|e| e.to_string())?;
        let url = format!("https://dynamodb.{}.amazonaws.com/", self.region);
        let bytes = bytes::Bytes::from(serde_json::to_vec(&body).unwrap());
        let mut req = object_store::client::HttpRequest::new(object_store::client::HttpRequestBody::from(bytes.clone()));
        *req.method_mut() = http::Method::POST;
        *req.uri_mut() = url.parse::<http::Uri>().unwrap();
        req.headers_mut().insert("content-type", "application/x-amz-json-1.0".parse().unwrap());
        req.headers_mut().insert("x-amz-target", format!("DynamoDB_20120810.{target}").parse().unwrap());
        AwsAuthorizer::new(&cred, "dynamodb", &self.region).authorize(&mut req, None);
        let (parts, _) = req.into_parts();
        let resp = self.http.post(url).headers(parts.headers).body(bytes).send().await.map_err(|e| e.to_string())?;
        let status = resp.status().as_u16();
        let v: Value = serde_json::from_slice(&resp.bytes().await.map_err(|e| e.to_string())?).unwrap_or(Value::Null);
        Ok((status, v))
    }

    /// The table is dedicated to this suite: one consistent Scan page must find it EMPTY, else a Scan's cost (it reads the whole table)
    /// would grow with whatever is left in it, so the leg refuses to start.
    pub async fn assert_empty(&self) -> Result<(), String> {
        let (st, v) = self.api("Scan", json!({ "TableName": self.table, "Limit": 1, "ConsistentRead": true })).await?;
        match (st, v["Items"].as_array().map(|a| a.len())) {
            (200, Some(0)) if v.get("LastEvaluatedKey").is_none() => Ok(()),
            (200, _) => Err(format!("table {} is not empty: the live legs need a dedicated, empty table", self.table)),
            _ => Err(format!("precheck Scan {st} {v}")),
        }
    }

    /// Delete every item of partition `run` (a consistent Query to the end, then DeleteItem each). Errors are returned, not swallowed.
    pub async fn clean_run(&self, run: &str) -> Result<usize, String> {
        let mut gone = 0;
        let mut start: Option<Value> = None;
        loop {
            let mut req = json!({ "TableName": self.table, "KeyConditionExpression": "pk = :p", "ConsistentRead": true, "ExpressionAttributeValues": { ":p": s(run) } });
            if let Some(k) = &start {
                req["ExclusiveStartKey"] = k.clone();
            }
            let (st, v) = self.api("Query", req).await?;
            if st != 200 {
                return Err(format!("clean Query {st} {v}"));
            }
            for it in v["Items"].as_array().into_iter().flatten() {
                let (st, v) = self.api("DeleteItem", json!({ "TableName": self.table, "Key": { "pk": it["pk"], "sk": it["sk"] } })).await?;
                if st != 200 {
                    return Err(format!("clean DeleteItem {st} {v}"));
                }
                gone += 1;
            }
            match v.get("LastEvaluatedKey").filter(|k| k.is_object()) {
                Some(k) => start = Some(k.clone()),
                None => return Ok(gone),
            }
        }
    }
}

pub struct DynNs {
    d: Arc<Dynamo>,
    pk: String,
    ns: String,
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}
fn unhex(s: &str) -> Option<Vec<u8>> {
    (0..s.len()).step_by(2).map(|i| u8::from_str_radix(s.get(i..i + 2)?, 16).ok()).collect()
}
fn s(v: &str) -> Value {
    json!({ "S": v })
}
fn failed_condition(v: &Value) -> bool {
    v["__type"].as_str().is_some_and(|t| t.ends_with("ConditionalCheckFailedException"))
}
/// `inc.n`; anything else names no version (`("etag", 0)` matches nothing).
fn split_etag(e: &str) -> (String, u64) {
    match e.rsplit_once('.').and_then(|(i, n)| Some((i, n.parse::<u64>().ok()?))) {
        Some((i, n)) => (i.to_string(), n),
        None => (e.to_string(), 0),
    }
}

/// The pages of a LIST, to the end: `fetch(start)` answers one page and the key to start the next from. A LIST that errors on any page
/// yields no listing. The `StopsAtFirstPage` mutant stops early.
pub async fn all_pages<F, Fut>(mutant: Option<DdbMutant>, mut fetch: F) -> Result<Vec<Value>, ()>
where
    F: FnMut(Option<Value>) -> Fut,
    Fut: std::future::Future<Output = Result<(Vec<Value>, Option<Value>), ()>>,
{
    let mut out = Vec::new();
    let mut start = None;
    loop {
        let (items, next) = fetch(start).await?;
        out.extend(items);
        match next {
            Some(k) if mutant != Some(DdbMutant::StopsAtFirstPage) => start = Some(k),
            _ => return Ok(out),
        }
    }
}

impl DynNs {
    fn sk(&self, k: Key) -> String {
        format!("{}/g{}/k{}", self.ns, group_of(k), k % 10)
    }
    fn key_of_sk(&self, sk: &str) -> Option<Key> {
        let (g, k) = sk.strip_prefix(&format!("{}/g", self.ns))?.split_once("/k")?;
        Some(g.parse::<u8>().ok()? * 10 + k.parse::<u8>().ok()?)
    }
    fn item(&self, k: Key, inc: &str, n: u64, data: &str) -> Value {
        json!({ "pk": s(&self.pk), "sk": s(&self.sk(k)), "inc": s(inc), "n": { "N": n.to_string() }, "data": s(data) })
    }
    fn key(&self, k: Key) -> Value {
        json!({ "pk": s(&self.pk), "sk": s(&self.sk(k)) })
    }
    fn t(&self, mut v: Value) -> Value {
        v["TableName"] = json!(self.d.table);
        v
    }
    fn consistent(&self, req: &mut Value) {
        if self.d.mutant != Some(DdbMutant::EventualRead) {
            req["ConsistentRead"] = json!(true);
        }
    }

    // ---- the request builders: pure, and tested in CI ----

    /// The CAS condition of an `If-Match` at `etag`: the version AND the incarnation (D18).
    pub fn cas_condition(&self, etag: &str) -> (String, Value) {
        let (ci, cn) = split_etag(etag);
        if self.d.mutant == Some(DdbMutant::DropsInc) {
            ("n = :n".into(), json!({ ":n": { "N": cn.to_string() } }))
        } else {
            ("inc = :i AND n = :n".into(), json!({ ":i": s(&ci), ":n": { "N": cn.to_string() } }))
        }
    }

    pub fn put_request(&self, key: Key, val: Val, cond: &Cond) -> (Value, String) {
        let (mut inc, mut n) = (format!("{:016x}", rand::random::<u64>()), 1u64);
        let mut req = json!({});
        match cond {
            Cond::Overwrite => {}
            Cond::Create | Cond::CreateMultipart => req["ConditionExpression"] = json!("attribute_not_exists(pk)"),
            Cond::IfMatch(e) => {
                if self.d.counter {
                    // the same incarnation, the next version
                    let (ci, cn) = split_etag(e);
                    (inc, n) = (ci, cn + 1);
                }
                let (expr, vals) = self.cas_condition(e);
                req["ConditionExpression"] = json!(expr);
                req["ExpressionAttributeValues"] = vals;
            }
        }
        req["Item"] = self.item(key, &inc, n, &hex(&body(val)));
        (self.t(req), format!("{inc}.{n}"))
    }

    pub fn get_request(&self, key: Key) -> Value {
        let mut req = self.t(json!({ "Key": self.key(key) }));
        self.consistent(&mut req);
        req
    }

    pub fn delete_if_request(&self, key: Key, etag: &str) -> Value {
        let (expr, vals) = self.cas_condition(etag);
        self.t(json!({ "Key": self.key(key), "ConditionExpression": expr, "ExpressionAttributeValues": vals, "ReturnValuesOnConditionCheckFailure": "ALL_OLD" }))
    }

    /// One page of a LIST of the keys under `prefix` (`{ns}/g..`): a `Query` of the partition, or a `Scan` filtered to it.
    pub fn list_request(&self, prefix: &str, start: Option<&Value>) -> (&'static str, Value) {
        let vals = json!({ ":p": s(&self.pk), ":s": s(&format!("{}/{}", self.ns, prefix)) });
        let (target, mut req) = if self.d.scan {
            ("Scan", json!({ "FilterExpression": "pk = :p AND begins_with(sk, :s)", "ExpressionAttributeValues": vals }))
        } else {
            ("Query", json!({ "KeyConditionExpression": "pk = :p AND begins_with(sk, :s)", "ExpressionAttributeValues": vals }))
        };
        self.consistent(&mut req);
        if let Some(l) = self.d.limit {
            req["Limit"] = json!(l);
        }
        if let Some(k) = start {
            req["ExclusiveStartKey"] = k.clone();
        }
        (target, self.t(req))
    }

    async fn call_api(&self, target: &str, body: Value) -> Result<(u16, Value), ()> {
        match self.d.api(target, body).await {
            // throttling and server errors: the call may or may not have applied
            Ok((st, v)) if st == 200 || failed_condition(&v) => Ok((st, v)),
            _ => Err(()),
        }
    }

    /// C13: a 401 KB item. `Err` when the store refuses it (the contract), `Ok` when it took it.
    pub async fn put_oversized(&self) -> Result<(), String> {
        let big = "a".repeat(401 * 1024);
        let (st, v) = self.d.api("PutItem", self.t(json!({ "Item": self.item(99, "i", 1, &big) }))).await?;
        if st == 200 { Ok(()) } else { Err(v.to_string()) }
    }
}

#[async_trait]
impl ContractStore for DynNs {
    async fn call(&self, op: &Op) -> Outcome {
        let amb = Outcome::Ambiguous;
        match op {
            Op::Put { key, val, cond } => {
                let (req, etag) = self.put_request(*key, *val, cond);
                match self.call_api("PutItem", req).await {
                    Ok((200, _)) => Outcome::Reply(Reply::PutOk { etag }),
                    Ok(_) if matches!(cond, Cond::Create | Cond::CreateMultipart) => Outcome::Reply(Reply::AlreadyExists),
                    Ok(_) => Outcome::Reply(Reply::Precondition),
                    Err(()) => amb,
                }
            }
            Op::Get { key } | Op::Head { key } | Op::GetRange { key, .. } => {
                let (st, v) = match self.call_api("GetItem", self.get_request(*key)).await {
                    Ok(r) => r,
                    Err(()) => return amb,
                };
                if st != 200 {
                    return amb;
                }
                let Some(item) = v.get("Item").filter(|i| i.is_object()) else { return Outcome::Reply(Reply::NotFound) };
                let etag = format!("{}.{}", item["inc"]["S"].as_str().unwrap_or_default(), item["n"]["N"].as_str().unwrap_or_default());
                let bytes = item["data"]["S"].as_str().and_then(unhex);
                match (op, bytes) {
                    (Op::Head { .. }, _) => Outcome::Reply(Reply::Head { etag }),
                    (Op::GetRange { start, end, .. }, Some(b)) => Outcome::Reply(Reply::Range(b[*start..*end].to_vec())),
                    (_, Some(b)) => match val_of_body(&b) {
                        Some(val) => Outcome::Reply(Reply::Got { val, etag }),
                        None => Outcome::Reply(Reply::Corrupt),
                    },
                    (_, None) => Outcome::Reply(Reply::Corrupt),
                }
            }
            Op::Delete { key } => match self.call_api("DeleteItem", self.t(json!({ "Key": self.key(*key) }))).await {
                Ok(_) => Outcome::Reply(Reply::Deleted),
                Err(()) => amb,
            },
            Op::DeleteIfMatch { key, etag } => match self.call_api("DeleteItem", self.delete_if_request(*key, etag)).await {
                Ok((200, _)) => Outcome::Reply(Reply::CondDeleted(true)),
                // the condition failed: another version stands (412), or none does (gone)
                Ok((_, v)) => Outcome::Reply(Reply::CondDeleted(v.get("Item").is_none_or(|i| !i.is_object()))),
                Err(()) => amb,
            },
            Op::List { group } => {
                let prefix = group.map_or("g".to_string(), |g| format!("g{g}/"));
                let items = all_pages(self.d.mutant, |start| {
                    let (target, req) = self.list_request(&prefix, start.as_ref());
                    async move {
                        match self.call_api(target, req).await {
                            Ok((200, v)) => Ok((v["Items"].as_array().cloned().unwrap_or_default(), v.get("LastEvaluatedKey").filter(|k| k.is_object()).cloned())),
                            _ => Err(()),
                        }
                    }
                })
                .await;
                let Ok(items) = items else { return amb };
                let mut keys = Vec::new();
                for it in items {
                    match it["sk"]["S"].as_str().and_then(|x| self.key_of_sk(x)) {
                        Some(k) => keys.push(k),
                        None => return Outcome::Reply(Reply::Listed(vec![255])),
                    }
                }
                keys.sort_unstable(); // a Scan is unordered by contract
                Outcome::Reply(Reply::Listed(keys))
            }
            Op::Probe { .. } => unreachable!("a probe is made by the checker"),
        }
    }
}
