//! S3 and DynamoDB: one bucket, one table, and between them and each node a network that takes its time.
//!
//! A request has three moments, each its own virtual time: it is sent, it lands (its condition is checked and its effect applied in one step) and
//! it is answered. So two nodes' requests land in any order. A landing runs on the cloud's own thread, never the sender's, so what a sender gave up
//! on, or was killed after sending, still lands: the production metadata store's contract, clause C10 (`glidefs/tests/store_contract/spec.rs`).
//!
//! Everything above the wire is production code: `object_store`'s S3 client with its retries, GlideFS's `S3CreateOnly` and `S3Delete`, and the
//! `DdbMetaStore` with its pairing and startup probe. Each bound on an answer is the one `cli/server.rs` gives that client.
mod s3;
#[cfg(test)]
mod tests;

/// DynamoDB's table: the in-memory one the store contract's tests run the production backend on.
#[path = "../../../../glidefs/tests/store_contract/mem_ddb.rs"]
#[allow(dead_code)]
mod mem_ddb;

use crate::plan::LinkFault;
use async_trait::async_trait;
use glidefs::config::StorageConfig;
use glidefs::metastore::dynamo::{DdbApi, DdbMetaStore};
use glidefs::metastore::objects::ObjectMetaStore;
use glidefs::metastore::{CondDelete, HEAD_WRITE_TIMEOUT, MetaStore, probe};
use glidefs::parse_object_store::{S3CreateOnly, S3Delete};
use http_body_util::BodyExt;
use mem_ddb::MemDdb;
use object_store::aws::{AmazonS3, AmazonS3Builder};
use object_store::client::{HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpResponse, HttpResponseBody, HttpService};
use object_store::path::Path;
use object_store::{ClientOptions, ObjectStore, RetryConfig};
use serde_json::{Value, json};
use simos::{Proc, Rng};
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard, mpsc};
use std::time::{Duration, SystemTime};

/// Whose network it is: a node's, or the collector's.
pub type LinkId = u8;

/// The bucket, and what the daemon's storage URL puts in front of every key in it: the node's `db_path`.
const BUCKET: &str = "sim";
const DB_PATH: &str = "sim";
const REGION: &str = "us-west-2";
/// The table and the pool namespace of `[metastore] backend = "dynamodb"`.
const TABLE: &str = "glidefs-meta";
const POOL: &str = "sim";

pub struct Cloud {
    runtime: tokio::runtime::Handle,
    bucket: Mutex<s3::Bucket>,
    table: MemDdb,
    net: Mutex<Net>,
}

/// Locked only around code that makes no hooked call, so no node can die holding it.
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().expect("no thread dies holding the cloud's state")
}

struct Net {
    rng: Rng,
    lines: BTreeMap<LinkId, Line>,
}

#[derive(Clone, Copy, Default)]
struct Line {
    fault: Option<LinkFault>,
    /// How often the process at this end has died.
    deaths: u32,
}

/// What becomes of a request once it has crossed the network.
enum Fate {
    Lost,
    Refused,
    Lands,
    /// It lands and takes effect, and the sender is not told so.
    ReplyLost,
}

impl Net {
    fn one_in(&mut self, n: usize) -> bool {
        self.rng.below(n.max(1)) == 0
    }

    /// One direction of the trip: mostly milliseconds, one in a hundred up to seconds, so that rare orders happen without a named fault.
    fn delay(&mut self) -> Duration {
        let us = if self.one_in(100) { 25_000 + self.rng.below(2_475_000) } else { 2_500 + self.rng.below(22_500) };
        Duration::from_micros(us as u64)
    }
}

/// One end of the network. `who` is `None` for the simulator's own look at what is stored: no time passes and nothing fails.
#[derive(Clone)]
pub struct Link {
    cloud: Arc<Cloud>,
    who: Option<LinkId>,
}

impl Cloud {
    /// An empty bucket and a paired table. Call inside a simulation, from the world.
    pub fn new(seed: u64) -> Arc<Cloud> {
        let (up, ready) = mpsc::channel();
        simos::spawn_in(Proc::WORLD, move || {
            let rt = tokio::runtime::Builder::new_current_thread().enable_time().build().expect("a runtime");
            up.send(rt.handle().clone()).expect("the world waits for the cloud");
            rt.block_on(std::future::pending::<()>());
        });
        let cloud = Arc::new(Cloud {
            runtime: ready.recv().expect("the cloud came up"),
            bucket: Mutex::default(),
            table: MemDdb::clean(seed),
            net: Mutex::new(Net { rng: Rng::new(seed ^ 0x636c_6f75_64), lines: BTreeMap::new() }),
        });
        // `glidefs metastore pair`, the operator's one act before any daemon starts.
        let store = Link { cloud: Arc::clone(&cloud), who: None }.ddb();
        let (up, paired) = mpsc::channel();
        cloud.runtime.spawn(async move { up.send(store.pair().await).expect("the world waits for the pairing") });
        paired.recv().expect("the pairing ran").expect("an empty table pairs with an empty bucket");
        cloud
    }

    pub fn link(self: &Arc<Self>, who: LinkId) -> Link {
        Link { cloud: Arc::clone(self), who: Some(who) }
    }

    /// Every link works again.
    pub fn heal(&self) {
        lock(&self.net).lines.values_mut().for_each(|l| l.fault = None);
    }

    /// How many uploads the bucket has put together from parts.
    pub fn multipart_uploads(&self) -> u64 {
        lock(&self.bucket).multipart
    }

    /// What is stored, with no latency and no faults: for fsck and settle only.
    pub fn truth(self: &Arc<Self>) -> (Arc<dyn ObjectStore>, Arc<dyn MetaStore>) {
        let link = Link { cloud: Arc::clone(self), who: None };
        (link.objects(), Arc::new(link.ddb()))
    }

    fn line(&self, who: LinkId) -> Line {
        lock(&self.net).lines.get(&who).copied().unwrap_or_default()
    }

    /// Carry one request: `land` runs on the cloud's thread when the request gets there, told what the bucket had seen when it was sent.
    /// `None`: no answer within `bound`, which says nothing about whether it landed, or still will.
    async fn carry<T, F>(
        self: &Arc<Self>,
        who: Option<LinkId>,
        bound: Duration,
        failed: impl FnOnce(bool) -> T + Send + 'static,
        land: impl FnOnce(Arc<Cloud>, u64) -> F + Send + 'static,
    ) -> Option<T>
    where
        T: Send + 'static,
        F: Future<Output = T> + Send + 'static,
    {
        let cloud = Arc::clone(self);
        let Some(who) = who else {
            let sent = lock(&cloud.bucket).seq();
            return Some(land(cloud, sent).await);
        };
        let (reply, answered) = tokio::sync::oneshot::channel();
        self.runtime.spawn(async move {
            let sent = lock(&cloud.bucket).seq();
            let from = cloud.line(who);
            let slow = match from.fault {
                Some(LinkFault::Slow { ms }) => Duration::from_millis(ms.into()),
                _ => Duration::ZERO,
            };
            let out = slow + lock(&cloud.net).delay();
            tokio::time::sleep(out).await;
            let at = cloud.line(who);
            // Which of the two ways a failure reads (`kind`), and whether a lost reply is silence or an error.
            let (fate, kind, silent) = {
                let mut net = lock(&cloud.net);
                let fate = match at.fault {
                    // A process that died may not have got the request out of its buffers.
                    _ if at.deaths != from.deaths && net.one_in(2) => Fate::Lost,
                    Some(LinkFault::Down) => Fate::Lost,
                    Some(LinkFault::Errors { one_in }) if net.one_in(one_in.into()) => Fate::Refused,
                    Some(LinkFault::LostReplies { one_in }) if net.one_in(one_in.into()) => Fate::ReplyLost,
                    _ => Fate::Lands,
                };
                (fate, net.one_in(2), net.one_in(2))
            };
            let answer = match fate {
                Fate::Lost => return,
                Fate::Refused => failed(kind),
                Fate::Lands => land(Arc::clone(&cloud), sent).await,
                Fate::ReplyLost => {
                    land(Arc::clone(&cloud), sent).await;
                    if silent {
                        return;
                    }
                    failed(kind)
                }
            };
            let back = lock(&cloud.net).delay();
            tokio::time::sleep(back).await;
            // The sender may have given up, or died.
            let _ = reply.send(answer);
        });
        let answer = async {
            match answered.await {
                Ok(a) => a,
                // The request or its reply was lost: only the bound ends the wait.
                Err(_) => std::future::pending().await,
            }
        };
        tokio::time::timeout(bound, answer).await.ok()
    }
}

/// The daemon's `[storage] request_timeout`, unconfigured.
fn request_timeout() -> Duration {
    Duration::from_secs(StorageConfig::DEFAULT_REQUEST_TIMEOUT_SECS)
}

impl Link {
    pub fn set(&self, fault: Option<LinkFault>) {
        let who = self.who.expect("the truth has no faults");
        lock(&self.cloud.net).lines.entry(who).or_default().fault = fault;
    }

    /// The process at this end was killed: each request it has in flight may or may not have left, and one that has may land later.
    pub fn proc_died(&self) {
        let who = self.who.expect("the truth does not die");
        lock(&self.cloud.net).lines.entry(who).or_default().deaths += 1;
    }

    /// An S3 client of the production kind whose HTTP requests cross this link, each waiting `bound` for its answer.
    fn s3(&self, bound: Duration, retry: RetryConfig) -> (Arc<AmazonS3>, HttpClient) {
        let http = HttpClient::new(Wire { link: self.clone(), bound });
        let store = AmazonS3Builder::new()
            .with_bucket_name(BUCKET)
            .with_region(REGION)
            .with_access_key_id("sim")
            .with_secret_access_key("sim")
            .with_retry(retry)
            .with_http_connector(Connector(http.clone()))
            .build()
            .expect("an S3 client");
        (Arc::new(store), http)
    }

    fn store(&self, bound: Duration, retry: RetryConfig) -> Arc<dyn ObjectStore> {
        let (store, http) = self.s3(bound, retry);
        Arc::new(S3CreateOnly::new(store, Some(REGION.into()), http))
    }

    fn delete(&self, bound: Duration) -> Arc<S3Delete> {
        let (store, http) = self.s3(bound, RetryConfig::default());
        Arc::new(S3Delete::new(store, Some(REGION.into()), http))
    }

    /// The data store, as `parse_url_opts` builds it for the daemon.
    pub fn objects(&self) -> Arc<dyn ObjectStore> {
        self.store(request_timeout(), RetryConfig::default())
    }

    pub fn cond_delete(&self) -> Arc<dyn CondDelete> {
        self.delete(request_timeout())
    }

    /// The DynamoDB backend as `metastore::open` builds it, with the S3 side of its pairing as `ObjectMetaStore::s3` builds that.
    fn ddb(&self) -> DdbMetaStore {
        let once = RetryConfig { max_retries: 0, ..RetryConfig::default() };
        let base = Path::from(format!("{DB_PATH}/metastore"));
        let sentinel = ObjectMetaStore::new(self.store(HEAD_WRITE_TIMEOUT, once), self.delete(HEAD_WRITE_TIMEOUT), base)
            .with_reader(self.store(request_timeout(), RetryConfig::default()));
        // `HttpApi::new` bounds every DynamoDB request as a head write, reads too.
        let api = Arc::new(Table { link: self.clone(), bound: HEAD_WRITE_TIMEOUT });
        DdbMetaStore::with_api(api, TABLE, POOL, Arc::new(sentinel))
    }

    /// The metadata store as the daemon opens it: connected, paired and probed, waiting out a store that does not answer.
    pub async fn metastore(&self) -> Arc<dyn MetaStore> {
        let store = self.ddb();
        let (first, max) = (Duration::from_secs(1), Duration::from_secs(30));
        store.connect(first, max).await.expect("the daemon accepts the table");
        probe::startup(&store, ".glidefs_probe", first, max).await.expect("the daemon accepts the store");
        Arc::new(store)
    }
}

#[derive(Debug)]
struct Connector(HttpClient);

impl HttpConnector for Connector {
    fn connect(&self, _: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(self.0.clone())
    }
}

struct Wire {
    link: Link,
    bound: Duration,
}

impl std::fmt::Debug for Wire {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Wire({:?})", self.link.who)
    }
}

/// `%XX`, and in a query `+` for a space.
fn decode(s: &str, query: bool) -> String {
    let mut out = Vec::with_capacity(s.len());
    let mut b = s.bytes();
    while let Some(c) = b.next() {
        match c {
            b'%' => {
                let hex = [b.next().unwrap_or(0), b.next().unwrap_or(0)];
                out.push(std::str::from_utf8(&hex).ok().and_then(|h| u8::from_str_radix(h, 16).ok()).expect("a percent escape"));
            }
            b'+' if query => out.push(b' '),
            c => out.push(c),
        }
    }
    String::from_utf8(out).expect("keys are UTF-8")
}

#[async_trait]
impl HttpService for Wire {
    async fn call(&self, req: HttpRequest) -> Result<HttpResponse, HttpError> {
        let (parts, body) = req.into_parts();
        let path = parts.uri.path().trim_start_matches('/');
        let key = path.strip_prefix(BUCKET).expect("a request for the bucket").trim_start_matches('/');
        let query = parts.uri.query().unwrap_or("").split('&').filter(|p| !p.is_empty());
        let request = s3::Request {
            method: parts.method,
            key: decode(key, false),
            query: query.map(|p| p.split_once('=').unwrap_or((p, ""))).map(|(k, v)| (decode(k, true), decode(v, true))).collect(),
            headers: parts.headers,
            body: body.collect().await?.to_bytes().to_vec(),
        };
        // S3 answers a failure it did not apply with 500 InternalError or 503 SlowDown.
        let failed = |kind| if kind { s3::error(500, "InternalError") } else { s3::error(503, "SlowDown") };
        let land = |cloud: Arc<Cloud>, sent| async move {
            // The cloud's clock: `last_modified` is S3's, never a node's, and to the second as the HTTP date carries it.
            let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).expect("after 1970").as_secs();
            let now = chrono::DateTime::from_timestamp(now as i64, 0).expect("a date");
            let conflict = lock(&cloud.net).one_in(2);
            lock(&cloud.bucket).apply(&request, sent, now, conflict)
        };
        let Some(r) = self.link.cloud.carry(self.link.who, self.bound, failed, land).await else {
            return Err(HttpError::new(HttpErrorKind::Timeout, std::io::Error::from(std::io::ErrorKind::TimedOut)));
        };
        let mut response = hyper::http::Response::builder().status(r.status);
        for (name, value) in r.headers {
            response = response.header(name, value);
        }
        Ok(response.body(HttpResponseBody::from(r.body)).expect("a response"))
    }
}

/// DynamoDB's transport: the table, across a link.
struct Table {
    link: Link,
    bound: Duration,
}

#[async_trait]
impl DdbApi for Table {
    async fn call(&self, target: &str, body: Value) -> Result<(u16, Value), String> {
        // A failure that did not apply: a throttle is a 400, a server error a 500.
        let failed = |kind| {
            let (status, kind) = if kind { (500, "InternalServerError") } else { (400, "ThrottlingException") };
            Ok((status, json!({ "__type": kind })))
        };
        let target = target.to_string();
        let land = |cloud: Arc<Cloud>, _| async move { cloud.table.call(&target, body).await };
        self.link.cloud.carry(self.link.who, self.bound, failed, land).await.unwrap_or_else(|| Err("no answer within the request timeout".into()))
    }
}
