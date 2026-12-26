//! S3 and DynamoDB: one bucket, one table, and between them and each node a network that takes its time. The heads are in the table or, as S3
//! Standard keeps them, under the bucket's `metastore/` prefix.
//!
//! A request has three moments, each its own virtual time: it is sent, it lands (its condition is checked and its effect applied in one step) and
//! it is answered. So two nodes' requests land in any order. A landing runs on the cloud's own thread, never the sender's, so what a sender gave up
//! on, or was killed after sending, still lands: the production metadata store's contract, clause C10 (`glidefs/tests/store_contract/spec.rs`).
//!
//! Everything above the wire is production code: `object_store`'s S3 client with its retries, GlideFS's `S3CreateOnly` and `S3Delete`, and the
//! `DdbMetaStore` with its pairing or the `ObjectMetaStore` of S3 heads, each with the startup probe. Each bound on an answer is the one `cli/server.rs` gives that client.
mod s3;
#[cfg(test)]
mod tests;

/// DynamoDB's table: the in-memory one the store contract's tests run the production backend on.
#[path = "../../../../glidefs/tests/store_contract/mem_ddb.rs"]
#[allow(dead_code)]
mod mem_ddb;

use crate::plan::{Heads, LinkFault, Store};
use async_trait::async_trait;
use glidefs::config::StorageConfig;
use glidefs::metastore::dynamo::{DdbApi, DdbMetaStore};
use glidefs::metastore::objects::ObjectMetaStore;
use glidefs::metastore::{CondDelete, HEAD_WRITE_TIMEOUT, MetaStore, probe};
use glidefs::parse_object_store::{S3CreateOnly, S3Delete};
use mem_ddb::MemDdb;
use object_store::aws::{AmazonS3, AmazonS3Builder};
use http_body_util::{BodyExt, StreamBody};
use hyper::body::{Bytes, Frame};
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

/// What a fault can hit apart from the rest: the heads, and everything else. With DynamoDB heads these are two services; with S3 heads, two sets
/// of keys on one.
#[derive(Clone, Copy)]
enum Side {
    Objects,
    Heads,
}

pub struct Cloud {
    heads: Heads,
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
    /// By [`Side`].
    faults: [Option<LinkFault>; 2],
    /// By [`Side`]: an error fault that is the credentials having stopped being good, so every request is refused until it ends.
    denied: [bool; 2],
    /// How many requests this end has sent.
    asked: u32,
    /// How often the process at this end has died.
    deaths: u32,
    /// When what is already on the wire has crossed, up and down, while a [`LinkFault::Narrow`] says how fast it does.
    clear_at: [Option<tokio::time::Instant>; 2],
}

/// A narrow link carries this much of one body before the next in line: so those in flight share it evenly.
const TURN: u64 = 64 * 1024;

#[derive(Clone, Copy)]
enum Way {
    Up,
    Down,
}

/// What becomes of a request once it has crossed the network.
enum Fate {
    Lost,
    Refused,
    Lands,
    /// It lands and takes effect, and the sender is not told so.
    ReplyLost,
    /// It lands, and the reply's body does not arrive as it left.
    Damaged,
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
    /// An empty bucket and, for DynamoDB heads, a paired table. Call inside a simulation, from the world.
    pub fn new(seed: u64, heads: Heads) -> Arc<Cloud> {
        let (up, ready) = mpsc::channel();
        simos::spawn_in(Proc::WORLD, move || {
            let rt = tokio::runtime::Builder::new_current_thread().enable_time().build().expect("a runtime");
            up.send(rt.handle().clone()).expect("the world waits for the cloud");
            rt.block_on(std::future::pending::<()>());
        });
        let cloud = Arc::new(Cloud {
            heads,
            runtime: ready.recv().expect("the cloud came up"),
            bucket: Mutex::default(),
            table: MemDdb::clean(seed),
            net: Mutex::new(Net { rng: Rng::new(seed ^ 0x63_6c6f_7564), lines: BTreeMap::new() }),
        });
        if heads == Heads::S3 {
            return cloud;
        }
        // `glidefs metastore pair`, the operator's one act before any daemon starts.
        let store = Link { cloud: Arc::clone(&cloud), who: None }.ddb();
        let (up, paired) = mpsc::channel();
        cloud.runtime.spawn(async move { up.send(store.pair().await).expect("the world waits for the pairing") });
        paired.recv().expect("the pairing ran").expect("an empty table pairs with an empty bucket");
        cloud
    }

    pub fn heads(&self) -> Heads {
        self.heads
    }

    pub fn link(self: &Arc<Self>, who: LinkId) -> Link {
        Link { cloud: Arc::clone(self), who: Some(who) }
    }

    /// Every link works again.
    pub fn heal(&self) {
        lock(&self.net).lines.values_mut().for_each(|l| (l.faults, l.denied) = ([None; 2], [false; 2]));
    }

    /// How many requests `who` has sent.
    pub fn asked(&self, who: LinkId) -> u32 {
        self.line(who).asked
    }

    /// How many uploads the bucket has put together from parts.
    pub fn multipart_uploads(&self) -> u64 {
        lock(&self.bucket).multipart
    }

    /// What is stored, with no latency and no faults: for fsck and settle only.
    pub fn truth(self: &Arc<Self>) -> (Arc<dyn ObjectStore>, Arc<dyn MetaStore>) {
        let link = Link { cloud: Arc::clone(self), who: None };
        let heads: Arc<dyn MetaStore> = match self.heads {
            Heads::S3 => Arc::new(link.s3_meta()),
            Heads::Dynamo => Arc::new(link.ddb()),
        };
        (link.objects(), heads)
    }

    fn line(&self, who: LinkId) -> Line {
        lock(&self.net).lines.get(&who).copied().unwrap_or_default()
    }

    /// Wait until `bytes` have crossed the link. `false`: its sender gave up on it or died first, so the rest was never sent.
    async fn cross(&self, (who, side): (LinkId, Side), way: Way, bytes: u64, given_up: impl Fn() -> bool) -> bool {
        let deaths = self.line(who).deaths;
        let mut left = bytes;
        while left > 0 {
            let until = {
                let mut net = lock(&self.net);
                let line = net.lines.entry(who).or_default();
                let Some(LinkFault::Narrow { kib_s }) = line.faults[side as usize] else { return true };
                if given_up() || line.deaths != deaths {
                    return false;
                }
                let turn = left.min(TURN);
                left -= turn;
                let from = line.clear_at[way as usize].map_or_else(tokio::time::Instant::now, |at| at.max(tokio::time::Instant::now()));
                let until = from + Duration::from_micros(turn * 1_000_000 / (u64::from(kib_s.max(1)) * 1024));
                line.clear_at[way as usize] = Some(until);
                until
            };
            tokio::time::sleep_until(until).await;
        }
        true
    }

    /// Carry one request of `up` bytes, whose answer has `down`: `land` runs on the cloud's thread when the request gets there, told what the bucket had seen when it was sent. `failed`
    /// is the store's error answer (`true`: its refusal of the sender's credentials), `damaged` what a reply becomes on a bad path.
    /// `None`: no answer within `bound`, which says nothing about whether it landed, or still will.
    async fn carry<T, F>(
        self: &Arc<Self>,
        (who, side): (Option<LinkId>, Side),
        bound: Duration,
        up: u64,
        down: impl FnOnce(&T) -> u64 + Send + 'static,
        failed: impl FnOnce(&mut Rng, bool) -> T + Send + 'static,
        damaged: impl FnOnce(&mut Rng, T) -> T + Send + 'static,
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
        lock(&self.net).lines.entry(who).or_default().asked += 1;
        let (reply, answered) = tokio::sync::oneshot::channel();
        self.runtime.spawn(async move {
            let sent = lock(&cloud.bucket).seq();
            let from = cloud.line(who);
            let slow = match from.faults[side as usize] {
                Some(LinkFault::Slow { ms }) => Duration::from_millis(ms.into()),
                _ => Duration::ZERO,
            };
            if !cloud.cross((who, side), Way::Up, up, || reply.is_closed()).await {
                return;
            }
            let out = slow + lock(&cloud.net).delay();
            tokio::time::sleep(out).await;
            let at = cloud.line(who);
            // Whether a lost reply is silence or an error.
            let denied = at.denied[side as usize];
            let (fate, silent) = {
                let mut net = lock(&cloud.net);
                let fate = match at.faults[side as usize] {
                    // A process that died may not have got the request out of its buffers.
                    _ if at.deaths != from.deaths && net.one_in(2) => Fate::Lost,
                    Some(LinkFault::Down) => Fate::Lost,
                    Some(LinkFault::Errors { one_in }) if denied || net.one_in(one_in.into()) => Fate::Refused,
                    Some(LinkFault::LostReplies { one_in }) if net.one_in(one_in.into()) => Fate::ReplyLost,
                    Some(LinkFault::Damaged { one_in }) if net.one_in(one_in.into()) => Fate::Damaged,
                    _ => Fate::Lands,
                };
                (fate, net.one_in(2))
            };
            let answer = match fate {
                Fate::Lost => return,
                Fate::Refused => failed(&mut lock(&cloud.net).rng, denied),
                Fate::Lands => land(Arc::clone(&cloud), sent).await,
                Fate::Damaged => {
                    let answer = land(Arc::clone(&cloud), sent).await;
                    damaged(&mut lock(&cloud.net).rng, answer)
                }
                Fate::ReplyLost => {
                    land(Arc::clone(&cloud), sent).await;
                    if silent {
                        return;
                    }
                    failed(&mut lock(&cloud.net).rng, false)
                }
            };
            if !cloud.cross((who, side), Way::Down, down(&answer), || reply.is_closed()).await {
                return;
            }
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
    pub fn set(&self, store: Store, fault: Option<LinkFault>) {
        let who = self.who.expect("the truth has no faults");
        let mut net = lock(&self.cloud.net);
        // Of the error faults, one in three is credentials: an expiry outlasts every retry, a server's 500s do not.
        let denied = matches!(fault, Some(LinkFault::Errors { .. })) && net.one_in(3);
        let line = net.lines.entry(who).or_default();
        for (side, apart) in [(Side::Objects, Store::Heads), (Side::Heads, Store::Objects)] {
            if store != apart {
                (line.faults[side as usize], line.denied[side as usize]) = (fault, denied);
            }
        }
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
        self.s3_delete()
    }

    /// The same as the collector's index deletes take it.
    pub fn s3_delete(&self) -> Arc<S3Delete> {
        self.delete(request_timeout())
    }

    /// S3 Standard's metadata store as `ObjectMetaStore::s3` builds it (the daemon's default, and the S3 side of a DynamoDB table's pairing): head
    /// writes are one bounded attempt, reads keep the client's retries.
    fn s3_meta(&self) -> ObjectMetaStore {
        let once = RetryConfig { max_retries: 0, ..RetryConfig::default() };
        let base = Path::from(format!("{DB_PATH}/metastore"));
        ObjectMetaStore::new(self.store(HEAD_WRITE_TIMEOUT, once), self.delete(HEAD_WRITE_TIMEOUT), base)
            .with_reader(self.store(request_timeout(), RetryConfig::default()))
    }

    /// The DynamoDB backend as `metastore::open` builds it.
    fn ddb(&self) -> DdbMetaStore {
        // `HttpApi::new` bounds every DynamoDB request as a head write, reads too.
        let api = Arc::new(Table { link: self.clone(), bound: HEAD_WRITE_TIMEOUT });
        DdbMetaStore::with_api(api, TABLE, POOL, Arc::new(self.s3_meta()))
    }

    /// The metadata store as the daemon opens it: connected, paired and probed, waiting out a store that does not answer. A daemon whose store
    /// refuses it (credentials that expired) exits, and systemd starts it again.
    pub async fn metastore(&self) -> Arc<dyn MetaStore> {
        let (first, max) = (Duration::from_secs(1), Duration::from_secs(30));
        loop {
            let opened: Result<Arc<dyn MetaStore>, Box<dyn std::error::Error + Send + Sync>> = async {
                let store: Arc<dyn MetaStore> = match self.cloud.heads {
                    Heads::S3 => Arc::new(self.s3_meta()),
                    Heads::Dynamo => {
                        let store = self.ddb();
                        store.connect(first, max).await?;
                        Arc::new(store)
                    }
                };
                probe::startup(store.as_ref(), ".glidefs_probe", first, max).await?;
                Ok(store)
            }
            .await;
            if let Ok(store) = opened {
                return store;
            }
            tokio::time::sleep(first).await;
        }
    }

    /// Which side of this link a request for the bucket is on.
    fn side(&self, r: &s3::Request) -> Side {
        // A LIST names its keys by prefix.
        let key = if r.key.is_empty() { r.query.get("prefix").map_or("", String::as_str) } else { &r.key };
        let head = key.strip_prefix(DB_PATH).is_some_and(|k| k.starts_with("/metastore/"));
        if self.cloud.heads == Heads::S3 && head { Side::Heads } else { Side::Objects }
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
        // S3 answers a failure it did not apply with 500 InternalError or 503 SlowDown, which `object_store` retries, and credentials that stopped
        // being good with 403 AccessDenied, which it reports as `PermissionDenied` and GlideFS reads as a refusal no retry fixes. A lost reply is
        // never a 403. A bucket that answers 404 `NoSuchBucket` for a while and comes back is not a thing S3 does, and `object_store` could not
        // tell it from an absent key.
        let failed = |rng: &mut Rng, denied| {
            let (status, code) = if denied { (403, "AccessDenied") } else { [(500, "InternalError"), (503, "SlowDown")][rng.below(2)] };
            (s3::error(status, code), None)
        };
        // A body ends early when the connection closes before `Content-Length`, which hyper reports and `object_store` answers by asking for the
        // rest. A flipped bit reaches GlideFS as sent: TLS would refuse one made on the wire, but `object_store` checks no checksum, so one made
        // by an `http://` endpoint's path, or before the bytes were encrypted, is handed over. Only an object's own bytes are flipped.
        let object = request.method == hyper::http::Method::GET && !request.key.is_empty();
        let damaged = move |rng: &mut Rng, (mut r, _): (s3::Response, Option<usize>)| {
            if r.body.is_empty() {
                return (r, None);
            }
            if object && r.status < 300 && rng.below(2) == 0 {
                let bit = rng.below(r.body.len() * 8);
                r.body[bit / 8] ^= 1 << (bit % 8);
                return (r, None);
            }
            let cut = rng.below(r.body.len());
            (r, Some(cut))
        };
        crate::world::guest::asked_by_a_trim(|| format!("{} {}", request.method, request.key));
        let to = (self.link.who, self.link.side(&request));
        let up = request.body.len() as u64;
        let land = |cloud: Arc<Cloud>, sent| async move {
            // The cloud's clock: `last_modified` is S3's, never a node's, and to the second as the HTTP date carries it.
            let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).expect("after 1970").as_secs();
            let now = chrono::DateTime::from_timestamp(now as i64, 0).expect("a date");
            let conflict = lock(&cloud.net).one_in(2);
            (lock(&cloud.bucket).apply(&request, sent, now, conflict), None)
        };
        let down = |(r, _): &(s3::Response, Option<usize>)| r.body.len() as u64;
        let Some((r, cut)) = self.link.cloud.carry(to, self.bound, up, down, failed, damaged, land).await else {
            return Err(HttpError::new(HttpErrorKind::Timeout, std::io::Error::from(std::io::ErrorKind::TimedOut)));
        };
        let mut response = hyper::http::Response::builder().status(r.status);
        for (name, value) in r.headers {
            response = response.header(name, value);
        }
        let body = match cut {
            None => HttpResponseBody::from(r.body),
            Some(at) => {
                let closed = HttpError::new(HttpErrorKind::Interrupted, std::io::Error::from(std::io::ErrorKind::UnexpectedEof));
                let frames = [Ok(Frame::data(Bytes::from(r.body).slice(..at))), Err(closed)];
                HttpResponseBody::new(StreamBody::new(futures::stream::iter(frames)))
            }
        };
        Ok(response.body(body).expect("a response"))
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
        // A throttle is a 400, a server error a 500, and credentials that stopped being good a 400 `AccessDeniedException`, which GlideFS refuses
        // without a retry (`dynamo.rs`, `refused`).
        let failed = |rng: &mut Rng, denied| {
            let errors = [(500, "InternalServerError"), (400, "ThrottlingException")];
            let (status, kind) = if denied { (400, "AccessDeniedException") } else { errors[rng.below(2)] };
            Ok((status, json!({ "__type": kind })))
        };
        // DynamoDB is only reached over TLS (`HttpApi::new`), so a damaged reply never parses: the read of the body fails.
        let damaged = |_: &mut Rng, _| Err("connection closed before message completed".to_string());
        let target = target.to_string();
        crate::world::guest::asked_by_a_trim(|| target.clone());
        let to = (self.link.who, Side::Heads);
        let up = body.to_string().len() as u64;
        let land = |cloud: Arc<Cloud>, _| async move { cloud.table.call(&target, body).await };
        // A head is small: what its answer weighs is left out.
        self.link.cloud.carry(to, self.bound, up, |_| 0, failed, damaged, land).await.unwrap_or_else(|| Err("no answer within the request timeout".into()))
    }
}
