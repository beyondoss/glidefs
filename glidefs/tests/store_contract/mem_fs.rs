//! Firestore's REST API in memory, answering as the service does (each reply here was read off a live database, 2026-12-27): commits with
//! preconditions, `batchGet` now and at a past time, a paged listing, the database's description and its 60-a-minute quota, plus seeded faults and a
//! same-name replacement. The backend under test is the production `FsMetaStore`; only the transport is this.
use super::FsApi; // the parent names the trait: the crate's own tests and the contract tests are two crates
use async_trait::async_trait;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Mutex;

pub const DB: &str = "projects/p/databases/d";

struct Doc {
    fields: Value,
    updated: u64,
}

pub struct St {
    docs: BTreeMap<String, Doc>,
    pub uid: String,
    /// Microseconds of the service's clock: every request moves it.
    pub now: u64,
    pub created: u64,
    pub exists: bool,
    pub native: bool,
    pub protected: bool,
    pub ttl: bool,
    /// Every data request fails (an outage).
    pub down: bool,
    /// Describes left before the quota refuses them.
    pub describes_left: u64,
    pub describes: u64,
    pub calls: u64,
    rng: u64,
}

pub struct MemFs {
    pub st: Mutex<St>,
    p_before: f64,
    p_after: f64,
    page: usize,
}

/// `now` as the service writes it: microseconds, trailing zero triples dropped.
fn stamp(us: u64) -> String {
    let (s, f) = (us / 1_000_000, us % 1_000_000);
    let at = chrono::DateTime::from_timestamp(s as i64, 0).unwrap().format("%Y-%m-%dT%H:%M:%S");
    if f == 0 {
        format!("{at}Z")
    } else if f % 1000 == 0 {
        format!("{at}.{:03}Z", f / 1000)
    } else {
        format!("{at}.{f:06}Z")
    }
}

fn unstamp(t: &str) -> Option<u64> {
    t.parse::<chrono::DateTime<chrono::Utc>>().ok().map(|t| t.timestamp_micros() as u64)
}

fn error(code: u16, status: &str, message: &str) -> (u16, Value) {
    (code, json!({ "error": { "code": code, "status": status, "message": message } }))
}

fn roll(rng: &mut u64) -> f64 {
    *rng ^= *rng << 13;
    *rng ^= *rng >> 7;
    *rng ^= *rng << 17;
    (*rng >> 11) as f64 / (1u64 << 53) as f64
}

impl MemFs {
    pub fn new(seed: u64, p_before: f64, p_after: f64) -> Self {
        let now = 1_800_000_000_000_000;
        let st = St { docs: BTreeMap::new(), uid: "11111111-1111-4111-8111-111111111111".into(), now, created: now - 60_000_000, exists: true, native: true, protected: true, ttl: false, down: false, describes_left: 60, describes: 0, calls: 0, rng: seed | 1 };
        MemFs { st: Mutex::new(st), p_before, p_after, page: 3 }
    }
    pub fn clean(seed: u64) -> Self {
        Self::new(seed, 0.0, 0.0)
    }
    /// The database is deleted and another made under the same name, five minutes later, with the documents of the old one (a restore).
    pub fn replace_same_name(&self, uid: &str) {
        let mut s = self.st.lock().unwrap();
        s.now += 300_000_000;
        s.created = s.now;
        s.uid = uid.into();
    }

    fn answer(s: &mut St, page: usize, path: &str, query: &[(&str, &str)], body: Option<&Value>) -> (u16, Value) {
        s.now += 1;
        if path == DB {
            s.describes += 1;
            if s.describes_left == 0 {
                return error(429, "RESOURCE_EXHAUSTED", "Quota exceeded for quota metric 'Database operation requests'");
            }
            s.describes_left -= 1;
            if !s.exists {
                return error(404, "NOT_FOUND", "Project 'p' or database 'd' does not exist.");
            }
            return (200, json!({ "name": DB, "uid": s.uid, "createTime": stamp(s.created), "type": if s.native { "FIRESTORE_NATIVE" } else { "DATASTORE_MODE" }, "deleteProtectionState": if s.protected { "DELETE_PROTECTION_ENABLED" } else { "DELETE_PROTECTION_DISABLED" } }));
        }
        if path.starts_with(&format!("{DB}/collectionGroups/")) {
            return (200, if s.ttl { json!({ "fields": [{ "ttlConfig": { "state": "ACTIVE" } }] }) } else { json!({}) });
        }
        if s.down {
            return error(503, "UNAVAILABLE", "down");
        }
        let docs = format!("{DB}/documents");
        let gone = "The database d does not exist for project p";
        if path == format!("{docs}:batchGet") {
            if !s.exists {
                let (c, v) = error(404, "NOT_FOUND", gone);
                return (c, json!([v]));
            }
            let (body, mut at) = (body.unwrap(), s.now);
            if let Some(t) = body["readTime"].as_str() {
                at = unstamp(t).unwrap();
                let old = if at < s.created { "The requested 'read_time' cannot be before database creation time." } else { "read_time is too old" };
                if at < s.created || at + 3_600_000_000 < s.now {
                    let (c, v) = error(400, "INVALID_ARGUMENT", old);
                    return (c, json!([v]));
                }
            }
            let name = body["documents"][0].as_str().unwrap();
            return (200, match s.docs.get(name) {
                Some(d) => json!([{ "found": { "name": name, "fields": d.fields, "updateTime": stamp(d.updated) }, "readTime": stamp(at) }]),
                None => json!([{ "missing": name, "readTime": stamp(at) }]),
            });
        }
        if !s.exists {
            return error(404, "NOT_FOUND", gone);
        }
        if path == format!("{docs}:commit") {
            let w = &body.unwrap()["writes"][0];
            let name = w["update"]["name"].as_str().or_else(|| w["delete"].as_str()).unwrap().to_string();
            let id = name.strip_prefix(&docs).and_then(|n| n[1..].split_once('/')).unwrap().1;
            assert!(!id.contains('/') && !(id.starts_with("__") && id.ends_with("__")) && id != "." && id != "..", "no document id: {id}");
            let cur = s.docs.get(&name).map(|d| d.updated);
            let pre = &w["currentDocument"];
            if pre["exists"] == json!(false) {
                if cur.is_some() {
                    return error(409, "ALREADY_EXISTS", "Document already exists");
                }
            } else {
                let at = unstamp(pre["updateTime"].as_str().expect("every write names a version")).unwrap();
                if cur.is_some_and(|c| at > c) {
                    return error(400, "INVALID_ARGUMENT", "Invalid base version, it is greater than the stored version");
                }
                if cur != Some(at) {
                    return error(400, "FAILED_PRECONDITION", "the stored version does not match the required base version");
                }
            }
            let at = s.now;
            if w["delete"].is_string() {
                s.docs.remove(&name);
                return (200, json!({ "writeResults": [{}], "commitTime": stamp(at) }));
            }
            let fields = w["update"]["fields"].clone();
            assert!(fields["v"]["bytesValue"].as_str().unwrap().len() / 4 * 3 <= 1_048_487, "the value is over the service's limit");
            // a write that changes nothing keeps the version
            let updated = match s.docs.get(&name) {
                Some(d) if d.fields == fields => d.updated,
                _ => at,
            };
            s.docs.insert(name, Doc { fields, updated });
            return (200, json!({ "writeResults": [{ "updateTime": stamp(updated) }], "commitTime": stamp(at) }));
        }
        // the listing of a collection
        let from = query.iter().find(|(k, _)| *k == "pageToken").map(|(_, v)| v.to_string()).unwrap_or_default();
        let under = format!("{path}/");
        let found: Vec<&String> = s.docs.keys().filter(|k| k.starts_with(&under) && k.as_str() > from.as_str()).take(page + 1).collect();
        let mut v = json!({});
        if !found.is_empty() {
            v["documents"] = found.iter().take(page).map(|n| json!({ "name": n })).collect();
        }
        if found.len() > page {
            v["nextPageToken"] = json!(found[page - 1]);
        }
        (200, v)
    }
}

#[async_trait]
impl FsApi for MemFs {
    async fn call(&self, path: &str, query: &[(&str, &str)], body: Option<Value>) -> Result<(u16, Value), String> {
        tokio::task::yield_now().await;
        let mut guard = self.st.lock().unwrap();
        let s = &mut *guard;
        s.calls += 1;
        if path != DB && roll(&mut s.rng) < self.p_before {
            return if roll(&mut s.rng) < 0.5 { Err("timeout".into()) } else { Ok(error(409, "ABORTED", "Too much contention on these documents")) };
        }
        let lose_answer = path != DB && roll(&mut s.rng) < self.p_after;
        let r = Self::answer(s, self.page, path, query, body.as_ref());
        if lose_answer { Err("timeout after apply".into()) } else { Ok(r) }
    }
}
