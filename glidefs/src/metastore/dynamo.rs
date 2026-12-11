//! DynamoDB, through its JSON API signed with SigV4 by the signer the S3 conditional DELETE uses (`object_store`'s `AwsAuthorizer`): one
//! attempt per call, no SDK retry, so an answer that does not say whether the call applied is [`Failure::Ambiguous`] and nothing else.
//!
//! The design (metastore DESIGN.txt 2, 4.3, 7):
//!
//! * One table, hash key `pk` (the namespace), range key `sk` (the key). Items hold `inc` (S), `ver` (N) and `body` (B).
//! * `inc` is the incarnation: a random 128-bit nonce minted by the create itself (never taken from the caller, so a redelivered create
//!   cannot revive a dead incarnation) and kept by every write of that incarnation. `ver` counts the writes of an incarnation from 1. The ETag
//!   is `{inc}.{ver}`: unique per version for ever (C5), because a purge and re-create restarts `ver` but mints a new `inc` (D18).
//! * Every read is `ConsistentRead` (C4, C8). A key is read with `GetItem`, listed with a paginated `Query`.
//! * Create is `attribute_not_exists(pk)`; put-if and delete-if are `ver = :v AND inc = :inc` (see [`cas_condition`]), so a stale
//!   incarnation's write is refused even when the counters collide; a failed condition is `ConditionalCheckFailedException`,
//!   the one error that says "not applied" (a replay of a landed create reads as `AlreadyExists`, C10, exactly as on S3). Throttling (400
//!   `ThrottlingException`, `ProvisionedThroughputExceededException`), 5xx and transport errors are ambiguous.
use super::{Cas, Created, MetaStore, Result, Versioned, ambiguous, check_value, parse_key, parse_prefix};
use async_trait::async_trait;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use bytes::Bytes;
use object_store::aws::{AmazonS3Builder, AwsAuthorizer};
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Duration;

pub struct DynamoMetaStore {
    http: reqwest::Client,
    creds: Arc<object_store::aws::AmazonS3>,
    region: String,
    endpoint: String,
    table: String,
    namespace: String,
}

fn s(v: &str) -> Value {
    json!({ "S": v })
}

/// `ConditionalCheckFailedException` in an error body.
/// The ETag `{inc}.{ver}` as its parts. Anything else (a stale or foreign etag) is parts no item holds: `ver` 0 is never written.
fn etag_parts(etag: &str) -> (&str, u64) {
    match etag.rsplit_once('.').and_then(|(i, v)| Some((i, v.parse::<u64>().ok()?))) {
        Some((inc, ver)) if ver > 0 => (inc, ver),
        _ => (etag, 0),
    }
}

/// The condition of a conditional write or delete at `etag`: the version AND the incarnation (D18).
pub fn cas_condition(etag: &str) -> (&'static str, Value) {
    let (inc, ver) = etag_parts(etag);
    ("ver = :v AND inc = :inc", json!({ ":v": { "N": ver.to_string() }, ":inc": s(inc) }))
}

fn failed_condition(v: &Value) -> bool {
    v["__type"].as_str().is_some_and(|t| t.ends_with("ConditionalCheckFailedException"))
}

impl DynamoMetaStore {
    /// `options` are the storage section's (`aws_access_key_id` ...): credentials come from them or the ambient chain.
    pub fn new(
        table: &str,
        region: &str,
        namespace: &str,
        endpoint: Option<&str>,
        options: Vec<(String, String)>,
        request_timeout: Option<Duration>,
    ) -> anyhow::Result<Self> {
        let builder = options.into_iter().fold(
            AmazonS3Builder::from_env().with_bucket_name("unused").with_region(region),
            |b, (k, v)| match k.parse() {
                Ok(k) => b.with_config(k, v),
                Err(_) => b,
            },
        );
        let http = reqwest::Client::builder().timeout(request_timeout.unwrap_or(Duration::from_secs(10))).build()?;
        Ok(Self {
            http,
            creds: Arc::new(builder.build()?),
            region: region.to_string(),
            endpoint: endpoint.map_or_else(|| format!("https://dynamodb.{region}.amazonaws.com/"), str::to_string),
            table: table.to_string(),
            namespace: namespace.to_string(),
        })
    }

    /// The same table and credentials under another namespace (one partition key each).
    pub fn namespaced(&self, namespace: &str) -> Self {
        Self {
            http: self.http.clone(),
            creds: self.creds.clone(),
            region: self.region.clone(),
            endpoint: self.endpoint.clone(),
            table: self.table.clone(),
            namespace: namespace.to_string(),
        }
    }

    /// One API call: `Ok((status, body))`, or `Err` for a transport failure.
    pub async fn api(&self, target: &str, body: Value) -> std::result::Result<(u16, Value), String> {
        let cred = self.creds.credentials().get_credential().await.map_err(|e| e.to_string())?;
        let bytes = Bytes::from(serde_json::to_vec(&body).map_err(|e| e.to_string())?);
        let mut req = object_store::client::HttpRequest::new(object_store::client::HttpRequestBody::from(bytes.clone()));
        *req.method_mut() = http::Method::POST;
        *req.uri_mut() = self.endpoint.parse::<http::Uri>().map_err(|e| e.to_string())?;
        req.headers_mut().insert("content-type", http::HeaderValue::from_static("application/x-amz-json-1.0"));
        req.headers_mut().insert("x-amz-target", format!("DynamoDB_20120810.{target}").parse().map_err(|e: http::header::InvalidHeaderValue| e.to_string())?);
        AwsAuthorizer::new(&cred, "dynamodb", &self.region).authorize(&mut req, None);
        let (parts, _) = req.into_parts();
        let resp = self.http.post(&self.endpoint).headers(parts.headers).body(bytes).send().await.map_err(|e| e.to_string())?;
        let status = resp.status().as_u16();
        let v: Value = serde_json::from_slice(&resp.bytes().await.map_err(|e| e.to_string())?).unwrap_or(Value::Null);
        Ok((status, v))
    }

    /// Create the table (on-demand, hash key `pk`, range key `sk`) with `tags`, and wait until it is active. Idempotent: an existing table
    /// is left. For tests and first deploys; nothing in the store's own path calls it.
    pub async fn ensure_table(&self, tags: &[(&str, &str)]) -> anyhow::Result<()> {
        let tags: Vec<Value> = tags.iter().map(|(k, v)| json!({ "Key": k, "Value": v })).collect();
        let (st, v) = self
            .api(
                "CreateTable",
                json!({ "TableName": self.table, "BillingMode": "PAY_PER_REQUEST",
                    "AttributeDefinitions": [{ "AttributeName": "pk", "AttributeType": "S" }, { "AttributeName": "sk", "AttributeType": "S" }],
                    "KeySchema": [{ "AttributeName": "pk", "KeyType": "HASH" }, { "AttributeName": "sk", "KeyType": "RANGE" }], "Tags": tags }),
            )
            .await
            .map_err(anyhow::Error::msg)?;
        let exists = v["__type"].as_str().is_some_and(|t| t.ends_with("ResourceInUseException"));
        if st != 200 && !exists {
            anyhow::bail!("CreateTable: {st} {v}");
        }
        let started = std::time::Instant::now();
        while started.elapsed() < Duration::from_secs(120) {
            let (st, v) = self.api("DescribeTable", json!({ "TableName": self.table })).await.map_err(anyhow::Error::msg)?;
            if st == 200 && v["Table"]["TableStatus"] == "ACTIVE" {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        anyhow::bail!("table {} did not become active", self.table)
    }

    /// Delete the table (idempotent: a missing table is gone).
    pub async fn drop_table(&self) -> anyhow::Result<()> {
        let (st, v) = self.api("DeleteTable", json!({ "TableName": self.table })).await.map_err(anyhow::Error::msg)?;
        let gone = v["__type"].as_str().is_some_and(|t| t.ends_with("ResourceNotFoundException"));
        if st != 200 && !gone {
            anyhow::bail!("DeleteTable: {st} {v}");
        }
        Ok(())
    }

    fn key(&self, key: &str) -> Value {
        json!({ "pk": s(&self.namespace), "sk": s(key) })
    }

    fn item(&self, key: &str, inc: &str, ver: u64, value: &Bytes) -> Value {
        json!({ "pk": s(&self.namespace), "sk": s(key), "inc": s(inc), "ver": { "N": ver.to_string() }, "body": { "B": B64.encode(value) } })
    }

    /// One call: `Ok(Some(body))` on 200, `Ok(None)` on a failed condition (with the error body in `Err`'s place: see `cond_failed`),
    /// ambiguous on anything else.
    async fn call(&self, op: &str, target: &str, mut req: Value) -> Result<std::result::Result<Value, Value>> {
        req["TableName"] = json!(self.table);
        match self.api(target, req).await {
            Ok((200, v)) => Ok(Ok(v)),
            Ok((_, v)) if failed_condition(&v) => Ok(Err(v)),
            Ok((st, v)) => Err(ambiguous("dynamo", op, format!("{st} {}", v["__type"].as_str().unwrap_or("?")))),
            Err(e) => Err(ambiguous("dynamo", op, e)),
        }
    }

    /// A new incarnation, minted here by the create and nowhere else.
    fn new_incarnation() -> String {
        format!("{:032x}", rand::random::<u128>())
    }
}

#[async_trait]
impl MetaStore for DynamoMetaStore {
    async fn create(&self, key: &str, value: Bytes) -> Result<Created> {
        check_value(&value)?;
        parse_key(key)?;
        let inc = Self::new_incarnation();
        let req = json!({ "Item": self.item(key, &inc, 1, &value), "ConditionExpression": "attribute_not_exists(pk)" });
        Ok(match self.call("create", "PutItem", req).await? {
            Ok(_) => Created::Created(format!("{inc}.1")),
            Err(_) => Created::AlreadyExists,
        })
    }

    async fn put_if(&self, key: &str, etag: &str, value: Bytes) -> Result<Cas> {
        check_value(&value)?;
        parse_key(key)?;
        let (inc, ver) = etag_parts(etag);
        let (cond, vals) = cas_condition(etag);
        let req = json!({ "Item": self.item(key, inc, ver + 1, &value), "ConditionExpression": cond, "ExpressionAttributeValues": vals });
        Ok(match self.call("put_if", "PutItem", req).await? {
            Ok(_) => Cas::Put(format!("{inc}.{}", ver + 1)),
            Err(_) => Cas::Precondition,
        })
    }

    async fn delete_if(&self, key: &str, etag: &str) -> Result<bool> {
        parse_key(key)?;
        let (cond, vals) = cas_condition(etag);
        let req = json!({ "Key": self.key(key), "ConditionExpression": cond, "ExpressionAttributeValues": vals,
                          "ReturnValuesOnConditionCheckFailure": "ALL_OLD" });
        Ok(match self.call("delete_if", "DeleteItem", req).await? {
            Ok(_) => true,
            // the condition failed: another version stands (false, the 412), or none does (true, gone, the 404)
            Err(v) => !v.get("Item").is_some_and(Value::is_object),
        })
    }

    async fn get(&self, key: &str) -> Result<Option<Versioned>> {
        parse_key(key)?;
        let Ok(v) = self.call("get", "GetItem", json!({ "Key": self.key(key), "ConsistentRead": true })).await? else {
            return Err(ambiguous("dynamo", "get", "a condition failed on a read"));
        };
        let Some(item) = v.get("Item").filter(|i| i.is_object()) else { return Ok(None) };
        let etag = match (item["inc"]["S"].as_str(), item["ver"]["N"].as_str()) {
            (Some(inc), Some(ver)) => Some(format!("{inc}.{ver}")),
            _ => None,
        };
        let value = item["body"]["B"].as_str().and_then(|b| B64.decode(b).ok());
        match (etag, value) {
            (Some(etag), Some(value)) => Ok(Some(Versioned { value: value.into(), etag })),
            _ => Err(ambiguous("dynamo", "get", "an item without a version or a body")),
        }
    }

    async fn list(&self, prefix: &str) -> Result<Vec<String>> {
        let under = parse_prefix(prefix)?;
        let mut req = json!({ "KeyConditionExpression": "pk = :p", "ConsistentRead": true, "ProjectionExpression": "sk",
                              "ExpressionAttributeValues": { ":p": s(&self.namespace) } });
        if !prefix.is_empty() {
            req["KeyConditionExpression"] = json!("pk = :p AND begins_with(sk, :s)");
            req["ExpressionAttributeValues"][":s"] = s(&format!("{under}/"));
        }
        let mut keys = Vec::new();
        loop {
            let Ok(v) = self.call("list", "Query", req.clone()).await? else {
                return Err(ambiguous("dynamo", "list", "a condition failed on a read"));
            };
            for it in v["Items"].as_array().into_iter().flatten() {
                let Some(k) = it["sk"]["S"].as_str() else { return Err(ambiguous("dynamo", "list", "an item without a key")) };
                keys.push(k.to_string());
            }
            match v.get("LastEvaluatedKey").filter(|k| k.is_object()) {
                Some(k) => req["ExclusiveStartKey"] = k.clone(),
                None => return Ok(keys),
            }
        }
    }

    fn backend(&self) -> &'static str {
        "dynamo"
    }
}


#[cfg(test)]
mod tests {
    use super::*;

    /// D18: the condition of a conditional write names the incarnation as well as the version, and a foreign etag names an item nobody holds.
    #[test]
    fn the_condition_names_the_version_and_the_incarnation() {
        let (cond, vals) = cas_condition("abc.7");
        assert_eq!(cond, "ver = :v AND inc = :inc");
        assert_eq!(vals[":v"]["N"], "7");
        assert_eq!(vals[":inc"]["S"], "abc");
        assert_eq!(cas_condition("glidefs-probe-stale-etag").1[":v"]["N"], "0");
        assert_eq!(cas_condition("\"stale-etag\"").1[":v"]["N"], "0");
        // the same version of another incarnation is another etag
        assert_ne!(cas_condition("abc.1").1[":inc"], cas_condition("def.1").1[":inc"]);
    }
}
