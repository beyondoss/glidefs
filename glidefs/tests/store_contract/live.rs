//! The live adapters: S3 Standard through the production store builders (`parse_url_opts`, `s3_conditional_delete`), and
//! DynamoDB. Only the `live_*` tests (`-- --ignored`) use them.
use super::backend::{ConditionalDelete, ContractStore};
use super::spec::*;
use async_trait::async_trait;
use glidefs::parse_object_store::{S3Delete, parse_url_opts, s3_conditional_delete};
use object_store::ObjectStore;
use object_store::aws::{AmazonS3Builder, AwsAuthorizer};
use object_store::path::Path;
use serde_json::{Value, json};
use std::sync::Arc;

struct S3Cd(S3Delete);
#[async_trait]
impl ConditionalDelete for S3Cd {
    async fn delete_if_match(&self, key: &Path, etag: &str) -> Result<bool, String> {
        self.0.delete_if_match(key, etag).await
    }
}

/// The production store and conditional delete for a bucket.
pub fn s3(bucket: &str) -> (Arc<dyn ObjectStore>, Arc<dyn ConditionalDelete>, Path) {
    let url: url::Url = format!("s3://{bucket}/glidefs-store-contract/{}", std::process::id()).parse().unwrap();
    // the production builder reads no environment: the server is given its region in its config
    let region = std::env::var("AWS_REGION").unwrap_or_else(|_| "us-west-2".into());
    let opts = move || vec![("aws_region".to_string(), region.clone())];
    let (store, base) = parse_url_opts(&url, opts(), None, None).expect("the production store builder");
    let cd = s3_conditional_delete(&url, opts(), None, None).expect("the production conditional delete").expect("an S3 url");
    (Arc::from(store), Arc::new(S3Cd(cd)), base)
}

#[derive(Debug)]
pub struct MultipartProbe {
    /// HTTP status of CompleteMultipartUpload with `If-None-Match: *` on a key that EXISTS.
    pub complete_over_existing: u16,
    /// The existing object's bytes are unchanged afterwards.
    pub existing_intact: bool,
    /// The same on a key that does not exist (the control: must be 200).
    pub control_on_absent_key: u16,
}

/// Does `CompleteMultipartUpload` with `If-None-Match: *` refuse an existing key? A raw signed request sequence, because `object_store`'s
/// `put_multipart_opts` carries no condition at all (`upload_pack`'s large-pack branch is therefore NOT create-only).
pub async fn multipart_create_only(bucket: &str) -> Result<MultipartProbe, String> {
    let region = std::env::var("AWS_REGION").unwrap_or_else(|_| "us-west-2".into());
    let store = AmazonS3Builder::from_env().with_bucket_name(bucket).with_region(&region).build().map_err(|e| e.to_string())?;
    let http = reqwest::Client::new();
    let run = std::process::id();
    let call = |method: http::Method, url: String, body: Vec<u8>, extra: Vec<(&'static str, String)>| {
        let (http, store, region) = (http.clone(), &store, region.clone());
        async move {
            let cred = store.credentials().get_credential().await.map_err(|e| e.to_string())?;
            let bytes = bytes::Bytes::from(body);
            let mut req = object_store::client::HttpRequest::new(object_store::client::HttpRequestBody::from(bytes.clone()));
            *req.method_mut() = method.clone();
            *req.uri_mut() = url.parse::<http::Uri>().map_err(|e| e.to_string())?;
            for (k, v) in extra {
                req.headers_mut().insert(k, v.parse().unwrap());
            }
            AwsAuthorizer::new(&cred, "s3", &region).authorize(&mut req, None);
            let (parts, _) = req.into_parts();
            let r = http.request(method, url).headers(parts.headers).body(bytes).send().await.map_err(|e| e.to_string())?;
            let (st, etag) = (r.status().as_u16(), r.headers().get("etag").and_then(|v| v.to_str().ok()).map(str::to_string));
            Ok::<_, String>((st, etag, r.text().await.unwrap_or_default()))
        }
    };
    let base = format!("https://s3.{region}.amazonaws.com/{bucket}/glidefs-store-contract/mp{run}");
    // one multipart upload of one (last, so any size) part, completed with If-None-Match: *
    let complete = |key: String| {
        let call = &call;
        let base = base.clone();
        async move {
            let url = format!("{base}-{key}");
            let (_, _, xml) = call(http::Method::POST, format!("{url}?uploads"), vec![], vec![]).await?;
            let id = xml.split("<UploadId>").nth(1).and_then(|x| x.split("</UploadId>").next()).ok_or(format!("no UploadId in {xml}"))?.to_string();
            let (st, etag, b) = call(http::Method::PUT, format!("{url}?partNumber=1&uploadId={id}"), b"multipart".to_vec(), vec![]).await?;
            let etag = etag.ok_or(format!("UploadPart {st}: {b}"))?;
            let done = format!("<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag}</ETag></Part></CompleteMultipartUpload>");
            let (st, _, b) = call(http::Method::POST, format!("{url}?uploadId={id}"), done.into_bytes(), vec![("if-none-match", "*".into())]).await?;
            if st != 200 {
                let _ = call(http::Method::DELETE, format!("{url}?uploadId={id}"), vec![], vec![]).await;
            }
            eprintln!("complete {key}: {st} {}", b.chars().take(160).collect::<String>());
            Ok::<_, String>(st)
        }
    };
    let existing = Path::from(format!("glidefs-store-contract/mp{run}-existing"));
    store.put(&existing, "existing".into()).await.map_err(|e| e.to_string())?;
    let over = complete("existing".into()).await?;
    let intact = store.get(&existing).await.map_err(|e| e.to_string())?.bytes().await.map_err(|e| e.to_string())?.as_ref() == b"existing";
    let control = complete("absent".into()).await?;
    for k in ["existing", "absent"] {
        let _ = store.delete(&Path::from(format!("glidefs-store-contract/mp{run}-{k}"))).await;
    }
    Ok(MultipartProbe { complete_over_existing: over, existing_intact: intact, control_on_absent_key: control })
}

/// DynamoDB through its JSON API, signed with SigV4 by the same signer the S3 conditional delete uses. One attempt per call. The
/// design's rules (metastore DESIGN.txt 2, 4.3, 7): `ConsistentRead` on every read, a version for the ETag (`inc.n`: by default `inc` is a
/// fresh random id on every write, so the ETag is unique for ever; in counter mode `n` counts within an incarnation `inc`, D18), items of at most 400 KB.
pub struct Dynamo {
    /// D18: `ver` is a counter and `inc` the incarnation (a random id per create); the ETag is `inc.ver`. Else `ver` is a unique random id.
    counter: bool,
    http: reqwest::Client,
    creds: Arc<object_store::aws::AmazonS3>,
    region: String,
    table: String,
}

impl Dynamo {
    pub async fn new(table: &str) -> Self {
        let region = std::env::var("AWS_REGION").unwrap_or_else(|_| "us-west-2".into());
        let creds = AmazonS3Builder::from_env().with_bucket_name("unused").with_region(&region).build().expect("AWS credentials");
        Dynamo { counter: false, http: reqwest::Client::builder().timeout(std::time::Duration::from_secs(10)).build().unwrap(), creds: Arc::new(creds), region, table: table.into() }
    }

    pub async fn counter(table: &str) -> Self {
        Dynamo { counter: true, ..Dynamo::new(table).await }
    }

    pub fn namespace(self: &Arc<Self>, pk: &str) -> DynNs {
        DynNs { d: self.clone(), pk: pk.to_string() }
    }

    /// One API call: `Ok((status, body))`, or `Err` for a transport failure.
    async fn api(&self, target: &str, body: Value) -> Result<(u16, Value), String> {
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
}

pub struct DynNs {
    d: Arc<Dynamo>,
    pk: String,
}

fn sk(k: Key) -> String {
    format!("g{}/k{}", group_of(k), k % 10)
}
fn key_of_sk(s: &str) -> Option<Key> {
    let (g, k) = s.strip_prefix('g')?.split_once("/k")?;
    Some(g.parse::<u8>().ok()? * 10 + k.parse::<u8>().ok()?)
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
/// `inc.n`; anything else names no version (`("etag", 0)` matches nothing).
fn split_etag(e: &str) -> (String, u64) {
    match e.rsplit_once('.').and_then(|(i, n)| Some((i, n.parse::<u64>().ok()?))) {
        Some((i, n)) => (i.to_string(), n),
        None => (e.to_string(), 0),
    }
}
fn failed_condition(v: &Value) -> bool {
    v["__type"].as_str().is_some_and(|t| t.ends_with("ConditionalCheckFailedException"))
}

impl DynNs {
    fn item(&self, k: Key, inc: &str, n: u64, data: &str) -> Value {
        json!({ "pk": s(&self.pk), "sk": s(&sk(k)), "inc": s(inc), "n": { "N": n.to_string() }, "data": s(data) })
    }
    fn key(&self, k: Key) -> Value {
        json!({ "pk": s(&self.pk), "sk": s(&sk(k)) })
    }
    async fn call_api(&self, target: &str, body: Value) -> Result<(u16, Value), ()> {
        match self.d.api(target, body).await {
            // throttling and server errors: the call may or may not have applied
            Ok((st, v)) if st == 200 || failed_condition(&v) => Ok((st, v)),
            _ => Err(()),
        }
    }
    fn t(&self, mut v: Value) -> Value {
        v["TableName"] = json!(self.d.table);
        v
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
                let (mut inc, mut n) = (format!("{:016x}", rand::random::<u64>()), 1u64);
                let mut req = json!({});
                match cond {
                    Cond::Overwrite => {}
                    Cond::Create => req["ConditionExpression"] = json!("attribute_not_exists(pk)"),
                    Cond::IfMatch(e) => {
                        let (ci, cn) = split_etag(e);
                        if self.d.counter {
                            // the same incarnation, the next version
                            (inc, n) = (ci.clone(), cn + 1);
                        }
                        req["ConditionExpression"] = json!("inc = :i AND n = :n");
                        req["ExpressionAttributeValues"] = json!({ ":i": s(&ci), ":n": { "N": cn.to_string() } });
                    }
                }
                req["Item"] = self.item(*key, &inc, n, &hex(&body(*val)));
                match self.call_api("PutItem", self.t(req)).await {
                    Ok((200, _)) => Outcome::Reply(Reply::PutOk { etag: format!("{inc}.{n}") }),
                    Ok(_) if *cond == Cond::Create => Outcome::Reply(Reply::AlreadyExists),
                    Ok(_) => Outcome::Reply(Reply::Precondition),
                    Err(()) => amb,
                }
            }
            Op::Get { key } | Op::Head { key } | Op::GetRange { key, .. } => {
                let (st, v) = match self.call_api("GetItem", self.t(json!({ "Key": self.key(*key), "ConsistentRead": true }))).await {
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
            Op::DeleteIfMatch { key, etag } => {
                let (ci, cn) = split_etag(etag);
                let req = json!({ "Key": self.key(*key), "ConditionExpression": "inc = :i AND n = :n", "ExpressionAttributeValues": { ":i": s(&ci), ":n": { "N": cn.to_string() } },
                                  "ReturnValuesOnConditionCheckFailure": "ALL_OLD" });
                match self.call_api("DeleteItem", self.t(req)).await {
                    Ok((200, _)) => Outcome::Reply(Reply::CondDeleted(true)),
                    // the condition failed: another version stands (412), or none does (gone)
                    Ok((_, v)) => Outcome::Reply(Reply::CondDeleted(v.get("Item").is_none_or(|i| !i.is_object()))),
                    Err(()) => amb,
                }
            }
            Op::List { group } => {
                let prefix = group.map_or("g".to_string(), |g| format!("g{g}/"));
                let mut keys = Vec::new();
                let mut start: Option<Value> = None;
                loop {
                    let mut req = json!({ "KeyConditionExpression": "pk = :p AND begins_with(sk, :s)", "ConsistentRead": true,
                        "ExpressionAttributeValues": { ":p": s(&self.pk), ":s": s(&prefix) } });
                    if let Some(k) = &start {
                        req["ExclusiveStartKey"] = k.clone();
                    }
                    let Ok((200, v)) = self.call_api("Query", self.t(req)).await else { return amb };
                    for it in v["Items"].as_array().into_iter().flatten() {
                        match it["sk"]["S"].as_str().and_then(key_of_sk) {
                            Some(k) => keys.push(k),
                            None => return Outcome::Reply(Reply::Listed(vec![255])),
                        }
                    }
                    match v.get("LastEvaluatedKey").filter(|k| k.is_object()) {
                        Some(k) => start = Some(k.clone()),
                        None => break,
                    }
                }
                Outcome::Reply(Reply::Listed(keys))
            }
        }
    }
}

