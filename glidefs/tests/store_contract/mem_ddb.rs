//! DynamoDB's JSON API in memory: the semantics the backend relies on (conditional PutItem/DeleteItem with `ALL_OLD` on a failed condition,
//! `ConsistentRead`, a paginated Scan with a filter, DescribeTable, DescribeTimeToLive), plus seeded faults and the table-level events a
//! restore causes. The backend under test is the production `DdbMetaStore`; only the transport is this.
use super::DdbApi; // the parent names the trait: the crate's own tests and the contract tests are two crates
use async_trait::async_trait;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

#[derive(Clone)]
struct Item {
    v: String,
    inc: String,
    ver: u64,
    /// The item before its last write: what an EVENTUALLY consistent read may return.
    prev: Option<Box<Item>>,
}

struct St {
    items: BTreeMap<String, Item>,
    table_id: String,
    exists: bool,
    status: &'static str,
    protected: bool,
    ttl: &'static str,
    describe_fails: bool,
    rng: u64,
}

pub struct MemDdb {
    st: Mutex<St>,
    p_before: f64,
    p_after: f64,
    page: usize,
    pub calls: AtomicU64,
    pub describes: AtomicU64,
    pub log: Mutex<Vec<(String, Value)>>,
}

const CCF: &str = "com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException";
const NOT_FOUND: &str = "com.amazonaws.dynamodb.v20120810#ResourceNotFoundException";

fn attrs(it: &Item, pk: &str) -> Value {
    json!({ "pk": { "S": pk }, "v": { "B": it.v }, "inc": { "B": it.inc }, "ver": { "N": it.ver.to_string() } })
}

impl MemDdb {
    pub fn new(seed: u64, p_before: f64, p_after: f64, page: usize) -> Self {
        MemDdb {
            st: Mutex::new(St {
                items: BTreeMap::new(),
                table_id: "11111111-1111-4111-8111-111111111111".into(),
                exists: true,
                status: "ACTIVE",
                protected: true,
                ttl: "DISABLED",
                describe_fails: false,
                rng: seed | 1,
            }),
            p_before,
            p_after,
            page,
            calls: AtomicU64::new(0),
            describes: AtomicU64::new(0),
            log: Mutex::new(Vec::new()),
        }
    }
    pub fn clean(seed: u64) -> Self {
        Self::new(seed, 0.0, 0.0, 3)
    }
    /// A same-name restore: the table is deleted and made again with the older items under a NEW TableId.
    pub fn restore_same_name(&self, new_id: &str) {
        self.st.lock().unwrap().table_id = new_id.into();
    }
    pub fn set_table(
        &self,
        f: impl FnOnce(&mut bool, &mut &'static str, &mut bool, &mut &'static str, &mut bool),
    ) {
        let mut s = self.st.lock().unwrap();
        let s = &mut *s;
        f(
            &mut s.exists,
            &mut s.status,
            &mut s.protected,
            &mut s.ttl,
            &mut s.describe_fails,
        );
    }
    pub fn len(&self) -> usize {
        self.st.lock().unwrap().items.len()
    }
}

fn roll(rng: &mut u64) -> f64 {
    *rng ^= *rng << 13;
    *rng ^= *rng >> 7;
    *rng ^= *rng << 17;
    (*rng >> 11) as f64 / (1u64 << 53) as f64
}

fn cond_ok(expr: Option<&str>, vals: &Value, cur: Option<&Item>) -> bool {
    let Some(expr) = expr else { return true };
    expr.split(" AND ").all(|c| match c.trim() {
        "attribute_not_exists(pk)" => cur.is_none(),
        "ver = :v" => cur.is_some_and(|i| vals[":v"]["N"].as_str() == Some(&i.ver.to_string())),
        "inc = :i" => cur.is_some_and(|i| vals[":i"]["B"].as_str() == Some(&i.inc)),
        other => panic!("the fake does not know the condition {other:?}"),
    })
}

#[async_trait]
impl DdbApi for MemDdb {
    async fn call(&self, target: &str, body: Value) -> Result<(u16, Value), String> {
        self.calls.fetch_add(1, Relaxed);
        self.log
            .lock()
            .unwrap()
            .push((target.to_string(), body.clone()));
        tokio::task::yield_now().await;
        let mut guard = self.st.lock().unwrap();
        let s = &mut *guard;
        match target {
            "DescribeTable" => {
                self.describes.fetch_add(1, Relaxed);
                if s.describe_fails {
                    return Ok((500, json!({ "__type": "InternalServerError" })));
                }
                if !s.exists {
                    return Ok((400, json!({ "__type": NOT_FOUND })));
                }
                return Ok((
                    200,
                    json!({ "Table": { "TableId": s.table_id, "TableStatus": s.status, "DeletionProtectionEnabled": s.protected, "TableArn": "arn:aws:dynamodb:us-west-2:0:table/t" } }),
                ));
            }
            "DescribeTimeToLive" => {
                return Ok((
                    200,
                    json!({ "TimeToLiveDescription": { "TimeToLiveStatus": s.ttl } }),
                ));
            }
            _ => {}
        }
        if !s.exists {
            return Ok((400, json!({ "__type": NOT_FOUND })));
        }
        if roll(&mut s.rng) < self.p_before {
            return if roll(&mut s.rng) < 0.5 {
                Err("timeout".into())
            } else {
                Ok((500, json!({ "__type": "ThrottlingException" })))
            };
        }
        let lose_answer = roll(&mut s.rng) < self.p_after;
        let consistent = body["ConsistentRead"].as_bool() == Some(true);
        let r: (u16, Value) = match target {
            "PutItem" => {
                let pk = body["Item"]["pk"]["S"].as_str().unwrap().to_string();
                let cur = s.items.get(&pk);
                if !cond_ok(
                    body["ConditionExpression"].as_str(),
                    &body["ExpressionAttributeValues"],
                    cur,
                ) {
                    let mut v = json!({ "__type": CCF });
                    if let (Some(c), Some("ALL_OLD")) =
                        (cur, body["ReturnValuesOnConditionCheckFailure"].as_str())
                    {
                        v["Item"] = attrs(c, &pk);
                    }
                    (400, v)
                } else {
                    let it = &body["Item"];
                    // DynamoDB sizes the item by its attribute names and decoded values, not by the JSON
                    let size = pk.len() + it["v"]["B"].as_str().unwrap().len() / 4 * 3 + 40;
                    assert!(
                        size <= 409_600,
                        "the request is over the item limit: {size}"
                    );
                    let prev = cur.cloned().map(Box::new);
                    s.items.insert(
                        pk,
                        Item {
                            v: it["v"]["B"].as_str().unwrap().into(),
                            inc: it["inc"]["B"].as_str().unwrap().into(),
                            ver: it["ver"]["N"].as_str().unwrap().parse().unwrap(),
                            prev,
                        },
                    );
                    (200, json!({}))
                }
            }
            "DeleteItem" => {
                let pk = body["Key"]["pk"]["S"].as_str().unwrap().to_string();
                let cur = s.items.get(&pk);
                if !cond_ok(
                    body["ConditionExpression"].as_str(),
                    &body["ExpressionAttributeValues"],
                    cur,
                ) {
                    let mut v = json!({ "__type": CCF });
                    if let (Some(c), Some("ALL_OLD")) =
                        (cur, body["ReturnValuesOnConditionCheckFailure"].as_str())
                    {
                        v["Item"] = attrs(c, &pk);
                    }
                    (400, v)
                } else {
                    s.items.remove(&pk);
                    (200, json!({}))
                }
            }
            "GetItem" => {
                let pk = body["Key"]["pk"]["S"].as_str().unwrap();
                match s.items.get(pk) {
                    None => (200, json!({})),
                    // an eventually consistent read may answer the version before the last write
                    Some(it) => match (&it.prev, consistent) {
                        (Some(p), false) => (200, json!({ "Item": attrs(p, pk) })),
                        _ => (200, json!({ "Item": attrs(it, pk) })),
                    },
                }
            }
            "Scan" => {
                let prefix = body["ExpressionAttributeValues"][":p"]["S"]
                    .as_str()
                    .unwrap_or("");
                let start = body["ExclusiveStartKey"]["pk"]["S"].as_str();
                let page: Vec<(&String, &Item)> = s
                    .items
                    .iter()
                    .filter(|(k, _)| start.is_none_or(|st| k.as_str() > st))
                    .take(self.page)
                    .collect();
                let last = page.last().map(|(k, _)| (*k).clone());
                let more = last.as_ref().is_some_and(|l| s.items.keys().any(|k| k > l));
                let items: Vec<Value> = page
                    .iter()
                    .filter(|(k, _)| k.starts_with(prefix))
                    .map(|(k, _)| json!({ "pk": { "S": k } }))
                    .collect();
                let mut v = json!({ "Items": items });
                if more {
                    v["LastEvaluatedKey"] = json!({ "pk": { "S": last.unwrap() } });
                }
                (200, v)
            }
            t => panic!("the fake does not know {t}"),
        };
        if lose_answer {
            return Err("timeout after apply".into());
        }
        Ok(r)
    }
}
