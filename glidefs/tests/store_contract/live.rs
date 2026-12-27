//! The live adapters: S3 Standard through the production store builders (`parse_url_opts`, `s3_conditional_delete`) plus a raw
//! multipart create-only adapter, and DynamoDB. Only the `live_*` tests (`-- --ignored`) reach AWS; the DynamoDB request builders and
//! page loop are pure and are tested (with mutants) in CI.
use super::backend::{ConditionalDelete, ContractStore, MultipartCreate};
use super::spec::*;
use async_trait::async_trait;
use glidefs::parse_object_store::open_store;
use glidefs::store_ops::StoreOps;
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

struct S3Cd(Arc<StoreOps>);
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
    let cd = open_store(&url, s3_options(), None, None, None).expect("the production store").required_ops().expect("an S3 url");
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

/// A DynamoDB transport that spends the leg's request budget on every request (cleanup included): past it the leg PANICS.
pub struct CountedApi {
    pub inner: glidefs::metastore::dynamo::HttpApi,
    pub budget: Arc<Budget>,
}

#[async_trait]
impl glidefs::metastore::dynamo::DdbApi for CountedApi {
    async fn call(&self, target: &str, body: serde_json::Value) -> Result<(u16, serde_json::Value), String> {
        self.budget.spend();
        self.inner.call(target, body).await
    }
}

/// Where the any-provider legs run: `GLIDEFS_STORE_TEST_URL` (`az://container`, `gs://bucket`, `s3://bucket`) under `under`, with the options of
/// `GLIDEFS_STORE_TEST_OPTIONS` (a JSON object, the keys `[azure]`, `[gcp]` and `[aws]` give with their prefix).
pub fn cloud_target(under: &str) -> (url::Url, Vec<(String, String)>) {
    let env = |k: &str| std::env::var(k).unwrap_or_else(|_| panic!("{k} is not set: the live leg needs it"));
    let url = format!("{}/glidefs-store-contract/{under}", env("GLIDEFS_STORE_TEST_URL").trim_end_matches('/')).parse().expect("a store URL");
    let options: std::collections::BTreeMap<String, String> = serde_json::from_str(&env("GLIDEFS_STORE_TEST_OPTIONS")).expect("a JSON object of strings");
    (url, options.into_iter().collect())
}

/// The production create-only upload as the suite's multipart create.
pub struct OpsMp(pub Arc<StoreOps>);

#[async_trait]
impl MultipartCreate for OpsMp {
    async fn create(&self, key: &Path, bytes: Vec<u8>) -> Outcome {
        let mut upload = match self.0.begin_create_only(key).await {
            Ok(u) => u,
            Err(object_store::Error::AlreadyExists { .. }) => return Outcome::Reply(Reply::AlreadyExists),
            Err(_) => return Outcome::Ambiguous,
        };
        if upload.put_part(bytes.into()).await.is_err() {
            let _ = upload.abort().await;
            return Outcome::Ambiguous;
        }
        match upload.complete().await {
            Ok(object_store::PutResult { e_tag: Some(etag), .. }) => Outcome::Reply(Reply::PutOk { etag }),
            Err(object_store::Error::AlreadyExists { .. }) => {
                let _ = upload.abort().await;
                Outcome::Reply(Reply::AlreadyExists)
            }
            _ => Outcome::Ambiguous,
        }
    }
}

/// The production store and operations of the any-provider leg, one attempt per call as [`s3`]'s.
pub fn cloud(run: &str) -> (Arc<dyn ObjectStore>, Arc<StoreOps>, Path) {
    let (url, options) = cloud_target(run);
    let retry = object_store::RetryConfig { max_retries: 0, ..Default::default() };
    let opened = open_store(&url, options, None, None, Some(retry)).expect("the production store");
    let ops = opened.required_ops().expect("a provider with conditional operations");
    (opened.store, ops, opened.path)
}

pub fn cond_delete(ops: Arc<StoreOps>) -> Arc<dyn ConditionalDelete> {
    Arc::new(S3Cd(ops))
}
