//! The live adapters: S3 Standard and S3 Express through the production store builders (`parse_url_opts`, `s3_conditional_delete`), and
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

/// The production store and conditional delete for a bucket. `express`: a directory bucket (`aws_s3_express`).
pub fn s3(bucket: &str, express: bool) -> (Arc<dyn ObjectStore>, Arc<dyn ConditionalDelete>, Path) {
    let url: url::Url = format!("s3://{bucket}/glidefs-store-contract/{}", std::process::id()).parse().unwrap();
    let opts = || if express { vec![("aws_s3_express".to_string(), "true".to_string())] } else { vec![] };
    let (store, base) = parse_url_opts(&url, opts(), None, None).expect("the production store builder");
    let cd = s3_conditional_delete(&url, opts(), None, None).expect("the production conditional delete").expect("an S3 url");
    (Arc::from(store), Arc::new(S3Cd(cd)), base)
}

/// DynamoDB through its JSON API, signed with SigV4 by the same signer the S3 conditional delete uses. One attempt per call. The
/// design's rules (metastore DESIGN.txt 2, 4.3, 7): `ConsistentRead` on every read, a version attribute (`ver`, unique for ever, never
/// a counter that a delete and create would restart) for the ETag, items of at most 400 KB.
pub struct Dynamo {
    http: reqwest::Client,
    creds: Arc<object_store::aws::AmazonS3>,
    region: String,
    table: String,
}

impl Dynamo {
    pub async fn new(table: &str) -> Self {
        let region = std::env::var("AWS_REGION").unwrap_or_else(|_| "us-west-2".into());
        let creds = AmazonS3Builder::from_env().with_bucket_name("unused").with_region(&region).build().expect("AWS credentials");
        Dynamo { http: reqwest::Client::builder().timeout(std::time::Duration::from_secs(10)).build().unwrap(), creds: Arc::new(creds), region, table: table.into() }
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
fn failed_condition(v: &Value) -> bool {
    v["__type"].as_str().is_some_and(|t| t.ends_with("ConditionalCheckFailedException"))
}

impl DynNs {
    fn item(&self, k: Key, ver: &str, data: &str) -> Value {
        json!({ "pk": s(&self.pk), "sk": s(&sk(k)), "ver": s(ver), "data": s(data) })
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
        let (st, v) = self.d.api("PutItem", self.t(json!({ "Item": self.item(99, "v", &big) }))).await?;
        if st == 200 { Ok(()) } else { Err(v.to_string()) }
    }
}

#[async_trait]
impl ContractStore for DynNs {
    async fn call(&self, op: &Op) -> Outcome {
        let amb = Outcome::Ambiguous;
        match op {
            Op::Put { key, val, cond } => {
                let ver = format!("{:016x}", rand::random::<u64>());
                let mut req = json!({ "Item": self.item(*key, &ver, &hex(&body(*val))) });
                match cond {
                    Cond::Overwrite => {}
                    Cond::Create => req["ConditionExpression"] = json!("attribute_not_exists(pk)"),
                    Cond::IfMatch(e) => {
                        req["ConditionExpression"] = json!("ver = :e");
                        req["ExpressionAttributeValues"] = json!({ ":e": s(e) });
                    }
                }
                match self.call_api("PutItem", self.t(req)).await {
                    Ok((200, _)) => Outcome::Reply(Reply::PutOk { etag: ver }),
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
                let etag = item["ver"]["S"].as_str().unwrap_or_default().to_string();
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
                let req = json!({ "Key": self.key(*key), "ConditionExpression": "ver = :e", "ExpressionAttributeValues": { ":e": s(etag) },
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

