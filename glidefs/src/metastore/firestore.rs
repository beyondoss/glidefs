//! Google Firestore as the head store: the [`MetaStore`] contract on one Native-mode database, for pools whose data is in Google Cloud Storage (which
//! takes about one write a second of one object, so a head there is slow to move). Pairing and the grant gate are `paired.rs`'s, as for DynamoDB.
//!
//! * A pool is a collection, a key is a document ([`doc_id`]): `v` (the value) and `w` (16 random bytes, new on every write). The etag is the
//!   document's `updateTime`, which every write and delete names as its precondition. It is a commit time, so a re-created document never shows an
//!   old one again (D18). Firestore leaves `updateTime` as it was when a write changes nothing, so `w` makes every write a change.
//! * Reads (`batchGet`, `list`) are strongly consistent. `batchGet` says "missing" of a document and 404 of a database, which `get` does not tell apart.
//! * One attempt per call. A throttle, a 5xx, a timeout, a lost contention (`ABORTED`) and a missing database are [`Failure::Ambiguous`] (C10).
//! * The value limit and the inline limit of a manifest are DynamoDB's (`ddb_meta`): a document holds 1 MiB, and a head that fits an item fits it.
//! * **The grant gate costs a document read, not a describe.** Google allows a project 60 database operations a minute, describes included, and a fleet
//!   makes more grants than that. A read AT a past time is refused by a database created after it ("The requested 'read_time' cannot be before database
//!   creation time"), and one name holds one database at a time. So once a describe showed the paired `uid`, created before the time `R` of a read,
//!   every later read at `R` that is answered says the database under the name is still that one ([`FsTable::revalidate`]). `R` moves forward with the
//!   reads and is good for an hour; a node that granted nothing for that long describes again. No clock of ours is an input.
use super::paired::{Paired, Table, fresh};
use super::{Cas, Created, Failure, HEAD_WRITE_TIMEOUT, MetaStore, Result, Versioned, ambiguous, head_write_timeout};
use async_trait::async_trait;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use glidefs_kernels::ddb_meta::{self as km, Fresh, Live, Resp, Ttl};
use glidefs_kernels::metastore_reply::{self, Call, Verdict};
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Duration;

/// The name `MetaStore::backend` answers.
pub const BACKEND: &str = "firestore";

type Reply = std::result::Result<(u16, Value), String>;

/// The Firestore REST API: `path` under `/v1/`, a POST of `body` or a GET without one. `Err`: no answer was got.
#[async_trait]
pub trait FsApi: Send + Sync {
    async fn call(&self, path: &str, query: &[(&str, &str)], body: Option<Value>) -> Reply;
}

/// The production transport: one attempt per call, with the credentials the Google storage builder resolves from the same options (a service account's
/// key, or the machine's own identity).
pub struct HttpApi {
    http: reqwest::Client,
    creds: object_store::gcp::GoogleCloudStorage,
    /// `https://firestore.googleapis.com/v1/`; a test names a stub's.
    url: String,
    timeout: Duration,
}

impl HttpApi {
    pub fn new(options: Vec<(String, String)>, connect_timeout: Option<Duration>, request_timeout: Option<Duration>) -> anyhow::Result<Self> {
        let b = options.into_iter().fold(object_store::gcp::GoogleCloudStorageBuilder::from_env().with_bucket_name("unused"), |b, (k, v)| match k.parse() {
            Ok(k) => b.with_config(k, v),
            Err(_) => b,
        });
        let http = reqwest::Client::builder().connect_timeout(connect_timeout.unwrap_or(HEAD_WRITE_TIMEOUT)).build()?;
        Ok(Self { http, creds: b.build()?, url: "https://firestore.googleapis.com/v1/".into(), timeout: head_write_timeout(request_timeout).unwrap_or(HEAD_WRITE_TIMEOUT) })
    }

    #[cfg(test)]
    pub(crate) fn at(mut self, url: String) -> Self {
        self.url = url;
        self
    }

    async fn send(&self, path: &str, query: &[(&str, &str)], body: Option<Value>) -> Reply {
        let e = |e: reqwest::Error| e.without_url().to_string();
        let cred = self.creds.credentials().get_credential().await.map_err(|e| e.to_string())?;
        let url = reqwest::Url::parse_with_params(&format!("{}{path}", self.url), query).map_err(|e| e.to_string())?;
        let req = match body {
            Some(b) => self.http.post(url).header("content-type", "application/json").body(serde_json::to_vec(&b).map_err(|e| e.to_string())?),
            None => self.http.get(url),
        };
        let resp = req.bearer_auth(&cred.bearer).send().await.map_err(e)?;
        let status = resp.status().as_u16();
        Ok((status, serde_json::from_slice(&resp.bytes().await.map_err(e)?).unwrap_or(Value::Null)))
    }
}

#[async_trait]
impl FsApi for HttpApi {
    async fn call(&self, path: &str, query: &[(&str, &str)], body: Option<Value>) -> Reply {
        // The credential's own fetch is inside the bound: it is part of what a head's caller waits for.
        tokio::time::timeout(self.timeout, self.send(path, query, body)).await.unwrap_or_else(|_| Err(format!("no answer in {:?}", self.timeout)))
    }
}

/// A key as a document id, which holds no `/` and is no `__name__`: `%` is `%25`, `/` is `%2F`, and the first `_` of a leading `__` is `%5F`.
fn doc_id(key: &str) -> String {
    let id = key.replace('%', "%25").replace('/', "%2F");
    if id.starts_with("__") { format!("%5F{}", &id[1..]) } else { id }
}

/// The key of a document id ([`doc_id`]'s inverse).
fn key_of(id: &str) -> String {
    id.replace("%5F", "_").replace("%2F", "/").replace("%25", "%")
}

/// The time an etag names, as Firestore wrote it; anything else names no version and is sent as a time no document has.
fn version(etag: &str) -> &str {
    if etag.parse::<DateTime<Utc>>().is_ok() { etag } else { "2000-01-01T00:00:00Z" }
}

/// The error status of a reply (`NOT_FOUND`), which a streamed answer wraps in an array.
fn status(v: &Value) -> &str {
    v["error"]["status"].as_str().or_else(|| v[0]["error"]["status"].as_str()).unwrap_or("")
}

/// The reply of one commit, as the kernel reads it. `old_present`: Firestore refuses a write at a version with the same words whether the document
/// holds another or none, so a refused DELETE reads the document ([`FsTable::delete_if`]).
fn resp_of(r: &Reply) -> Resp {
    match r {
        Ok((200, v)) if v["writeResults"].as_array().is_some_and(|w| w.len() == 1) => Resp::Ok,
        Ok((400 | 409, v)) if matches!(status(v), "ALREADY_EXISTS" | "FAILED_PRECONDITION") => Resp::CondFailed { old_present: true },
        Ok((404, _)) => Resp::TableMissing,
        _ => Resp::Other,
    }
}

fn why(r: &Reply) -> String {
    match r {
        Ok((st, v)) => format!("{st} {v}"),
        Err(e) => e.clone(),
    }
}

/// A definite client error (an access or validation error): the call did not apply and no retry fixes it.
fn refused(r: &Reply) -> Result<()> {
    match r {
        Ok((400 | 403, v)) if matches!(status(v), "INVALID_ARGUMENT" | "PERMISSION_DENIED") => Err(Failure::Refused(format!("firestore: {}", why(r)))),
        _ => Ok(()),
    }
}

/// The Firestore head store: the database, paired.
pub type FsMetaStore = Paired<FsTable>;

pub struct FsTable {
    api: Arc<dyn FsApi>,
    /// `projects/{project}/databases/{database}`.
    db: String,
    /// The pool's collection.
    pool: String,
    /// A time at which the paired database answered to this name, and when it was read ([`FsTable::revalidate`]).
    seen: std::sync::Mutex<Option<(String, std::time::Instant)>>,
}

/// How old the time a grant is checked at may grow before a check moves it forward: well inside the hour Firestore answers reads in the past for.
const SEEN_REFRESH: Duration = Duration::from_secs(600);

impl FsMetaStore {
    pub fn with_api(api: Arc<dyn FsApi>, project: &str, database: &str, pool: &str, s3: Arc<dyn MetaStore>) -> anyhow::Result<Self> {
        for (what, v) in [("project", project), ("database", database), ("pool", pool)] {
            let plain = !v.is_empty() && v.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':'));
            anyhow::ensure!((plain || (what == "database" && v == "(default)")) && !v.starts_with("__") && !v.starts_with('.'), "[metastore] {what} = {v:?}: letters, digits, '-', '_', '.' and ':' only");
        }
        Ok(Paired::new(FsTable { api, db: format!("projects/{project}/databases/{database}"), pool: pool.into(), seen: Default::default() }, s3))
    }

    /// The production store, with the storage options' Google credentials.
    pub fn open(project: &str, database: &str, pool: &str, s3: Arc<dyn MetaStore>, options: Vec<(String, String)>, connect_timeout: Option<Duration>, request_timeout: Option<Duration>) -> anyhow::Result<Self> {
        Self::with_api(Arc::new(HttpApi::new(options, connect_timeout, request_timeout)?), project, database, pool, s3)
    }
}

impl FsTable {
    fn name(&self, key: &str) -> Result<String> {
        let id = doc_id(key);
        if id.len() > 1500 {
            return Err(Failure::Refused(format!("key {key:?} is over Firestore's 1,500 bytes")));
        }
        Ok(format!("{}/documents/{}/{id}", self.db, self.pool))
    }

    async fn docs(&self, method: &str, body: Value) -> Reply {
        self.api.call(&format!("{}/documents:{method}", self.db), &[], Some(body)).await
    }

    async fn write(&self, key: &str, value: Bytes, precondition: Value) -> Result<Reply> {
        let name = self.name(key)?;
        if !km::fits(name.len() as u64, value.len() as u64) {
            return Err(Failure::Refused(format!("value of {} bytes under {key} is over the head limit", value.len())));
        }
        let mut fields = json!({ "v": { "bytesValue": B64.encode(&value) } });
        if !cfg!(feature = "mut_firestore_same_bytes_same_version") {
            fields["w"] = json!({ "bytesValue": B64.encode(rand::random::<[u8; 16]>()) });
        }
        let r = self.docs("commit", json!({ "writes": [{ "update": { "name": name, "fields": fields }, "currentDocument": precondition }] })).await;
        refused(&r)?;
        Ok(r)
    }

    /// The version an applied write made. An answer without one leaves the caller to read it back.
    fn written(op: &str, r: &Reply) -> Result<String> {
        let at = r.as_ref().ok().and_then(|(_, v)| v["writeResults"][0]["updateTime"].as_str());
        at.map(str::to_string).ok_or_else(|| ambiguous(BACKEND, op, format!("no updateTime: {}", why(r))))
    }

    /// One document as of now, or as of `at`: `(readTime, the document if it is there)`, or the reply that is neither.
    async fn read(&self, name: &str, at: Option<&str>) -> std::result::Result<(String, Option<Value>), Reply> {
        let mut body = json!({ "documents": [name] });
        if let Some(t) = at {
            body["readTime"] = json!(t);
        }
        let r = self.docs("batchGet", body).await;
        if let Ok((200, v)) = &r
            && let Some(time) = v[0]["readTime"].as_str()
        {
            if v[0]["missing"].as_str() == Some(name) {
                return Ok((time.into(), None));
            }
            if v[0]["found"]["name"].as_str() == Some(name) {
                return Ok((time.into(), Some(v[0]["found"].clone())));
            }
        }
        Err(r)
    }

    /// The database's identity, its creation time, and whether it serves this API and is protected from deletion.
    async fn database(&self) -> (Live, Option<(DateTime<Utc>, bool, bool)>) {
        match self.api.call(&self.db, &[], None).await {
            Ok((200, v)) => match (v["uid"].as_str().and_then(super::dynamo::uuid_bits), v["createTime"].as_str().map(str::parse::<DateTime<Utc>>)) {
                (Some(id), Some(Ok(created))) => (Live::Id(id), Some((created, v["type"].as_str() == Some("FIRESTORE_NATIVE"), v["deleteProtectionState"].as_str() == Some("DELETE_PROTECTION_ENABLED")))),
                _ => (Live::Err, None),
            },
            Ok((404, _)) => (Live::NotFound, None),
            _ => (Live::Err, None),
        }
    }
}

#[async_trait]
impl Table for FsTable {
    const BACKEND: &'static str = BACKEND;
    const PAIR_NAME: &'static str = "firestore";

    async fn create(&self, key: &str, value: Bytes) -> Result<Created> {
        let r = self.write(key, value, json!({ "exists": false })).await?;
        match metastore_reply::verdict(Call::Create, km::answer(Call::Create, resp_of(&r))) {
            Verdict::Applied => Ok(Created::Created(Self::written("create", &r)?)),
            Verdict::Rejected => Ok(Created::AlreadyExists),
            Verdict::DeletedConcurrently => Ok(Created::DeletedConcurrently),
            Verdict::Ambiguous => Err(ambiguous(BACKEND, "create", why(&r))),
        }
    }

    async fn put_if(&self, key: &str, etag: &str, value: Bytes) -> Result<Cas> {
        let r = self.write(key, value, json!({ "updateTime": version(etag) })).await?;
        match metastore_reply::verdict(Call::PutIf, km::answer(Call::PutIf, resp_of(&r))) {
            Verdict::Applied => Ok(Cas::Put(Self::written("put_if", &r)?)),
            Verdict::Rejected => Ok(Cas::Precondition),
            Verdict::DeletedConcurrently | Verdict::Ambiguous => Err(ambiguous(BACKEND, "put_if", why(&r))),
        }
    }

    async fn delete_if(&self, key: &str, etag: &str) -> Result<bool> {
        let name = self.name(key)?;
        let r = self.docs("commit", json!({ "writes": [{ "delete": name, "currentDocument": { "updateTime": version(etag) } }] })).await;
        refused(&r)?;
        let mut resp = resp_of(&r);
        if matches!(resp, Resp::CondFailed { .. }) {
            let (_, doc) = self.read(&name, None).await.map_err(|r| ambiguous(BACKEND, "delete_if", format!("refused, then unread: {}", why(&r))))?;
            resp = Resp::CondFailed { old_present: doc.is_some() };
        }
        match metastore_reply::verdict(Call::DeleteIf, km::answer(Call::DeleteIf, resp)) {
            Verdict::Applied => Ok(true),
            Verdict::Rejected => Ok(false),
            Verdict::DeletedConcurrently | Verdict::Ambiguous => Err(ambiguous(BACKEND, "delete_if", why(&r))),
        }
    }

    async fn get(&self, key: &str) -> Result<Option<Versioned>> {
        let doc = match self.read(&self.name(key)?, None).await {
            Ok((_, doc)) => doc,
            Err(r) => {
                refused(&r)?;
                return Err(ambiguous(BACKEND, "get", why(&r)));
            }
        };
        let Some(doc) = doc else { return Ok(None) };
        let bad = |w: &str| ambiguous(BACKEND, "get", format!("document {key}: {w}"));
        let value = B64.decode(doc["fields"]["v"]["bytesValue"].as_str().ok_or_else(|| bad("no value"))?).map_err(|_| bad("value is not base64"))?;
        let etag = doc["updateTime"].as_str().ok_or_else(|| bad("no updateTime"))?.to_string();
        Ok(Some(Versioned { value: Bytes::from(value), etag }))
    }

    /// The whole collection, page by page (an error on any page is no listing), as a DynamoDB listing is a scan of the table: one document read each.
    async fn keys(&self, under: &str) -> Result<Vec<String>> {
        let path = format!("{}/documents/{}", self.db, self.pool);
        let (mut out, mut token) = (Vec::new(), String::new());
        loop {
            let mut query = vec![("pageSize", "300"), ("mask.fieldPaths", "w")];
            if !token.is_empty() {
                query.push(("pageToken", &token));
            }
            let r = self.api.call(&path, &query, None).await;
            refused(&r)?;
            let Ok((200, v @ Value::Object(_))) = &r else { return Err(ambiguous(BACKEND, "list", why(&r))) };
            for d in v["documents"].as_array().into_iter().flatten() {
                let id = d["name"].as_str().and_then(|n| n.rsplit_once('/')).ok_or_else(|| ambiguous(BACKEND, "list", "a document without a name"))?.1;
                out.push(key_of(id));
            }
            match v["nextPageToken"].as_str().filter(|t| !t.is_empty()) {
                Some(t) if !cfg!(feature = "mut_firestore_list_stops_at_first_page") => token = t.to_string(),
                _ => {
                    out.retain(|k| k.starts_with(under));
                    return Ok(out);
                }
            }
        }
    }

    async fn describe(&self) -> (Live, Option<(bool, bool)>) {
        let (live, db) = self.database().await;
        (live, db.map(|(_, native, protected)| (native, protected)))
    }

    /// The pool's collection has a TTL policy: Firestore would delete heads by itself.
    async fn ttl(&self) -> Ttl {
        match self.api.call(&format!("{}/collectionGroups/{}/fields", self.db, self.pool), &[("filter", "ttlConfig:*")], None).await {
            Ok((200, Value::Object(v))) if v.get("fields").is_none_or(|f| f.as_array().is_some_and(|a| a.is_empty())) => Ttl::Disabled,
            Ok((200, Value::Object(_))) => Ttl::Enabled,
            _ => Ttl::Unknown,
        }
    }

    /// One read at the time last seen, or a describe when there is none, it is too old, or the database refuses it (a new one under the name does).
    async fn revalidate(&self, paired: u128) -> (Fresh, String) {
        let any = format!("{}/documents/{}/identity", self.db, self.pool);
        let seen = self.seen.lock().unwrap().clone();
        // A current read first, then the proof: what is proven to stand now stood at the read too, so its time is the next one to check at.
        let stale = seen.as_ref().is_none_or(|(_, at)| at.elapsed() > SEEN_REFRESH);
        let now = if stale {
            let at = std::time::Instant::now();
            match self.read(&any, None).await {
                Ok((t, _)) => Some((t, at)),
                Err(r) => return (Fresh::Failed, why(&r)),
            }
        } else {
            None
        };
        if let Some((t, _)) = &seen {
            if cfg!(feature = "mut_firestore_grant_unproven") {
                return (Fresh::Match, String::new());
            }
            match self.read(&any, Some(t)).await {
                Ok(_) => {
                    if now.is_some() {
                        *self.seen.lock().unwrap() = now;
                    }
                    return (Fresh::Match, String::new());
                }
                // Answered and refused: too old to be read at, or no database that old. The describe says which.
                Err(Ok((400 | 404, _))) => *self.seen.lock().unwrap() = None,
                Err(r) => return (Fresh::Failed, why(&r)),
            }
        }
        let (live, db) = self.database().await;
        let verdict = fresh(live, paired);
        // The database just described was there before the current read, so it is the one that answered it.
        if verdict == Fresh::Match
            && let (Some((created, ..)), Some((t, at))) = (db, now)
            && t.parse::<DateTime<Utc>>().is_ok_and(|t| created < t)
        {
            *self.seen.lock().unwrap() = Some((t, at));
        }
        (verdict, format!("{live:?}"))
    }
}
