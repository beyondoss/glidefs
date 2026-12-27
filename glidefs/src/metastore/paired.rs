//! A head store on a table with an identity of its own (DynamoDB, Firestore), paired with the pool's bucket: what every such backend shares. A backend
//! gives the raw calls ([`Table`]); [`Paired`] is the [`MetaStore`] over them.
//!
//! * Pairing (D21 DIS-1, D22 CE-H/CE-I): [`Paired::connect`] reads both sentinel copies and the table's identity and refuses to serve unless the
//!   kernel says `Paired`. The kernel's `Backend::Ddb` reads "this backend", `Backend::S3` "another": a sentinel names its backend in its bytes.
//! * The grant gate (CE-D1): [`MetaStore::before_grant`] validates the identity again before every grant of an existing head, single-flight, so a
//!   same-name restore is seen by a process that was running across it.
//! * Every decision is `glidefs_kernels::ddb_meta`'s; this file performs the reads and holds the gate's lock.
use super::{Cas, Created, Failure, MetaStore, Result, Versioned, ambiguous};
use async_trait::async_trait;
use bytes::Bytes;
use glidefs_kernels::ddb_meta::{self as km, Backend, Fresh, Gate, Live, Pair, PairVerdict, Rec, TableVerdict, Ttl};
use std::sync::Arc;
use tokio::sync::Mutex;

/// The raw calls of one pool's keys in a table. The key grammar and the reserved sentinel key are [`Paired`]'s to check, the size is the table's.
#[async_trait]
pub trait Table: Send + Sync {
    /// What `MetaStore::backend` answers.
    const BACKEND: &'static str;
    /// The backend's name in a sentinel.
    const PAIR_NAME: &'static str;
    async fn create(&self, key: &str, value: Bytes) -> Result<Created>;
    async fn put_if(&self, key: &str, etag: &str, value: Bytes) -> Result<Cas>;
    async fn delete_if(&self, key: &str, etag: &str) -> Result<bool>;
    async fn get(&self, key: &str) -> Result<Option<Versioned>>;
    /// Every key of the pool that starts with `under`, the sentinel's too.
    async fn keys(&self, under: &str) -> Result<Vec<String>>;
    /// The table's identity, and whether it serves and is protected from deletion.
    async fn describe(&self) -> (Live, Option<(bool, bool)>);
    async fn ttl(&self) -> Ttl;
    /// Whether the table under the configured name is still the one `paired` names, answered by requests that begin in this call; the text says what
    /// was read.
    async fn revalidate(&self, paired: u128) -> (Fresh, String) {
        let (live, _) = self.describe().await;
        (fresh(live, paired), format!("{live:?}"))
    }
}

/// A described identity against the paired one.
pub(super) fn fresh(live: Live, paired: u128) -> Fresh {
    match live {
        Live::Id(id) if id == paired => Fresh::Match,
        Live::Id(_) => Fresh::Mismatch,
        Live::NotFound | Live::Err => Fresh::Failed,
    }
}

const PAIR_KEY: &str = "__pair__";
/// The S3 copy of the sentinel, in the MetaStore the pool's S3 side uses (`P/store.pair`).
pub const PAIR_S3_KEY: &str = "P/store.pair";

/// A sentinel's bytes: `glidefs-pair/1 e=<32 hex> table=<32 hex> backend=<name>`, `own` the name of the backend that writes it.
fn encode_pair(own: &str, p: &Pair) -> Bytes {
    let b = match p.backend {
        Backend::Ddb => own,
        Backend::S3 => "s3",
    };
    Bytes::from(format!("glidefs-pair/1 e={:032x} table={:032x} backend={b}", p.e, p.table_id))
}

/// `own`: the name of the backend that reads it; another backend's sentinel is a foreign one.
fn decode_pair(own: &str, v: &[u8]) -> Option<Pair> {
    let t = std::str::from_utf8(v).ok()?;
    let mut it = t.split(' ');
    (it.next()? == "glidefs-pair/1").then_some(())?;
    let e = u128::from_str_radix(it.next()?.strip_prefix("e=")?, 16).ok()?;
    let table_id = u128::from_str_radix(it.next()?.strip_prefix("table=")?, 16).ok()?;
    let backend = match it.next()?.strip_prefix("backend=")? {
        b if b == own => Backend::Ddb,
        "s3" | "ddb" | "firestore" => Backend::S3,
        _ => return None,
    };
    it.next().is_none().then_some(Pair { e, table_id, backend })
}

fn user_key(key: &str) -> Result<()> {
    super::parse_key(key)?;
    if key == PAIR_KEY {
        return Err(Failure::Refused(format!("key {key:?} is reserved for the pairing sentinel")));
    }
    Ok(())
}

struct GateState {
    gate: Gate,
    /// The TableId this process is paired with.
    table_id: u128,
}

pub struct Paired<T> {
    pub(super) table: T,
    /// The bucket's copy of the sentinel lives in the pool's object metastore.
    s3: Arc<dyn MetaStore>,
    gate: Mutex<GateState>,
    /// Held across a validation, so one runs at a time and the rest wait for its answer. A lock and not a flag: a caller that hangs up drops its
    /// request in the middle of the check, and the next one waiting must get the turn.
    validating: Mutex<()>,
}

#[derive(Debug, thiserror::Error)]
pub enum PairError {
    #[error("the pairing check could not be completed: {0}")]
    Unknown(String),
    #[error("this table is not the one the pool is paired with (a restored table, another backend or no sentinel): {0}")]
    Unpaired(String),
    #[error("{0}")]
    Refused(String),
}

static PAIR_REFUSED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub fn write_prometheus(out: &mut String) {
    use std::fmt::Write;
    let _ = writeln!(out, "# HELP glidefs_metastore_pair_refused_total Process starts the pairing or start check of a table-backed metadata store refused");
    let _ = writeln!(out, "# TYPE glidefs_metastore_pair_refused_total counter");
    let _ = writeln!(out, "glidefs_metastore_pair_refused_total {}", PAIR_REFUSED.load(std::sync::atomic::Ordering::Relaxed));
}

/// A sentinel write that did not create the key lost a race with another pairing (or a removal): nothing is assumed, the operator re-runs.
fn created(c: Created) -> std::result::Result<(), PairError> {
    match c {
        Created::Created(_) => Ok(()),
        other => Err(PairError::Unknown(format!("a sentinel write did not apply ({other:?}): another pairing is running; re-run"))),
    }
}

struct PairPlan {
    act: km::PairAct,
    s3: Rec,
    item: Rec,
    table_id: u128,
    h_empty: bool,
}

impl<T: Table> Paired<T> {
    pub fn new(table: T, s3: Arc<dyn MetaStore>) -> Self {
        Self { table, s3, gate: Mutex::new(GateState { gate: km::gate_new(), table_id: 0 }), validating: Mutex::new(()) }
    }

    async fn read_pair(&self) -> (Rec, Rec) {
        let item = match self.table.get(PAIR_KEY).await {
            Ok(None) => Rec::Absent,
            Ok(Some(v)) => decode_pair(T::PAIR_NAME, &v.value).map_or(Rec::Unreadable, Rec::Is),
            Err(_) => Rec::Unreadable,
        };
        let s3 = match self.s3.get(PAIR_S3_KEY).await {
            Ok(None) => Rec::Absent,
            Ok(Some(v)) => decode_pair(T::PAIR_NAME, &v.value).map_or(Rec::Unreadable, Rec::Is),
            Err(_) => Rec::Unreadable,
        };
        (s3, item)
    }

    /// The table clauses of the startup probe (K11): ACTIVE, TTL disabled, deletion protection on.
    pub async fn check_table(&self) -> std::result::Result<(), PairError> {
        let (_, t) = self.table.describe().await;
        let table = km::Table { active: t.is_some_and(|t| t.0), ttl: self.table.ttl().await, protected: t.is_some_and(|t| t.1) };
        match km::table_verdict(table) {
            TableVerdict::Pass => Ok(()),
            TableVerdict::Wait => Err(PairError::Unknown(format!("the {} table is not ACTIVE or its TTL cannot be read", T::BACKEND))),
            TableVerdict::RefuseTtl => Err(PairError::Refused(format!("the {} table has TTL enabled: no TTL roots (D4)", T::BACKEND))),
            TableVerdict::RefuseUnprotected => Err(PairError::Refused(format!("the {} table has no deletion protection: a same-name restore must be a deliberate act (CE-D1)", T::BACKEND))),
        }
    }

    /// The pairing check: DescribeTable, both sentinel copies, the kernel's verdict. On `Paired` the gate takes the table's id.
    pub async fn check_pair(&self) -> std::result::Result<(), PairError> {
        let (live, _) = self.table.describe().await;
        let (s3, item) = self.read_pair().await;
        match km::pair_verdict(s3, item, live) {
            PairVerdict::Paired => {
                if let Live::Id(id) = live {
                    self.gate.lock().await.table_id = id;
                }
                Ok(())
            }
            PairVerdict::Unknown => Err(PairError::Unknown(format!("live {live:?}, s3 sentinel {s3:?}, item sentinel {item:?}"))),
            PairVerdict::Unpaired => Err(PairError::Unpaired(format!("live {live:?}, s3 sentinel {s3:?}, item sentinel {item:?}"))),
        }
    }

    /// Whether the pool has no head on either side (CE-I): no key of this pool's DynamoDB namespace but the sentinel, and no head of the S3 metastore
    /// (`P/h/{4 hex}/{vol}` at the root or under `exports/{pool}/`), which an S3-era pool's volumes live at and would be orphaned by a pairing. Both
    /// listings are complete (a scan to the end; an S3 LIST of the metastore), an error on either is no answer.
    async fn heads_empty(&self) -> std::result::Result<bool, PairError> {
        let w = |e: Failure| PairError::Unknown(e.to_string());
        let ddb = self.table.keys("").await.map_err(w)?.iter().all(|k| k == PAIR_KEY);
        let s3 = self.s3_heads_empty().await?;
        Ok(ddb && s3)
    }

    async fn s3_heads_empty(&self) -> std::result::Result<bool, PairError> {
        Ok(!self.s3.any_head().await.map_err(|e| PairError::Unknown(e.to_string()))?)
    }

    /// The explicit first pairing (an operator act, DESIGN-v5.1 s10: "operator tool, once"), one write at a time: read both sentinels and the live
    /// table, ask the kernel's `pair_plan`, do its one write, and ask again. Neither sentinel: the S3 copy is created, then (next step) the item takes
    /// its bytes. A crash between the two leaves the S3 copy for the live table, and a re-run copies it into the item (same `E`). Both present: nothing
    /// is written and the check says whether they match this table (a different table or backend is refused). An item with no S3 copy is a table
    /// paired to ANOTHER store: refused (`repair` is the act). Nothing is ever overwritten.
    pub async fn pair(&self) -> std::result::Result<(), PairError> {
        let w = |e: Failure| PairError::Unknown(e.to_string());
        let mut plan = self.plan_pair().await?;
        if plan.act == km::PairAct::PutS3 {
            let bytes = encode_pair(T::PAIR_NAME, &Pair { e: rand::random(), table_id: plan.table_id, backend: Backend::Ddb });
            created(self.s3.create(PAIR_S3_KEY, bytes).await.map_err(w)?)?;
            // The item is the NEXT step, planned from what is now read: it follows only an S3 copy that exists (`pair_plan`).
            plan = self.plan_pair().await?;
        }
        match plan.act {
            km::PairAct::PutItem => {
                let Rec::Is(p) = plan.s3 else { unreachable!("pair_plan: PutItem only over a readable S3 sentinel") };
                created(self.table.create(PAIR_KEY, encode_pair(T::PAIR_NAME, &p)).await.map_err(w)?)?;
            }
            // Both present: the check says whether they are this table's (a re-run is then a no-op). Otherwise refused, with the reason.
            km::PairAct::Refuse if matches!((plan.s3, plan.item), (Rec::Is(_), Rec::Is(_))) => {}
            km::PairAct::Refuse | km::PairAct::PutS3 => {
                return Err(PairError::Refused(format!("first pairing refused: sentinels {:?} / {:?}, live table {:032x}, no head on either side: {}", plan.s3, plan.item, plan.table_id, plan.h_empty)));
            }
        }
        self.check_pair().await
    }

    async fn plan_pair(&self) -> std::result::Result<PairPlan, PairError> {
        let (live, _) = self.table.describe().await;
        let Live::Id(table_id) = live else { return Err(PairError::Unknown(format!("DescribeTable: {live:?}"))) };
        let (s3, item) = self.read_pair().await;
        let h_empty = self.heads_empty().await?;
        Ok(PairPlan { act: km::pair_plan(s3, item, table_id, h_empty), s3, item, table_id, h_empty })
    }

    /// The operator's re-pair (FA-operator: "restored, I accept the loss", or the way out of "item with no S3 copy"): the kernel's `repair_plan`
    /// refuses an S3 side that holds heads, an unreadable or other-backend sentinel and a pool with no sentinel (that is `pair`); a pair that matches
    /// is a no-op. Otherwise both copies are rewritten with the live TableId and a new `E`, the item first (a crash between leaves two `E`s, which
    /// the check refuses and a re-run rewrites).
    pub async fn repair(&self) -> std::result::Result<(), PairError> {
        let (live, _) = self.table.describe().await;
        let Live::Id(table_id) = live else { return Err(PairError::Unknown(format!("DescribeTable: {live:?}"))) };
        let (s3, item) = self.read_pair().await;
        let s3_h_empty = self.s3_heads_empty().await?;
        match km::repair_plan(s3, item, table_id, s3_h_empty) {
            km::RepairAct::Noop => return self.check_pair().await,
            km::RepairAct::Refuse => return Err(PairError::Refused(format!("repair refused: sentinels {s3:?} / {item:?}, live table {table_id:032x}, no S3 head: {s3_h_empty}"))),
            km::RepairAct::Rewrite => {}
        }
        let bytes = encode_pair(T::PAIR_NAME, &Pair { e: rand::random(), table_id, backend: Backend::Ddb });
        let w = |e: Failure| PairError::Unknown(e.to_string());
        match self.table.get(PAIR_KEY).await.map_err(w)? {
            Some(v) => drop(self.table.put_if(PAIR_KEY, &v.etag, bytes.clone()).await.map_err(w)?),
            None => drop(self.table.create(PAIR_KEY, bytes.clone()).await.map_err(w)?),
        }
        match self.s3.get(PAIR_S3_KEY).await.map_err(w)? {
            Some(v) => drop(self.s3.put_if(PAIR_S3_KEY, &v.etag, bytes).await.map_err(w)?),
            None => drop(self.s3.create(PAIR_S3_KEY, bytes).await.map_err(w)?),
        }
        self.gate.lock().await.gate = km::gate_new();
        self.check_pair().await
    }

    /// The start check (CE-I): the pairing check, and then no S3 head (`ddb_meta::start_verdict`). Costs one LIST page for `h/` plus one per pool of
    /// `exports/` (plus one delimiter LIST of the pools) per start, over the check_pair's DescribeTable and two sentinel reads; a failed LIST is waited out.
    async fn check_start(&self) -> std::result::Result<(), PairError> {
        self.check_pair().await?;
        let heads = self.s3.any_head().await.map_err(|e| PairError::Unknown(e.to_string()))?;
        match km::start_verdict(PairVerdict::Paired, heads) {
            PairVerdict::Paired => Ok(()),
            _ => Err(PairError::Unpaired(format!("the S3 metadata store holds volume heads: this pool is an S3 pool, not a {} one (CE-I)", T::BACKEND))),
        }
    }

    /// The process start: wait out an unanswered table or sentinel (backoff `initial` doubling to `max`), refuse a table that breaks a clause
    /// or is not the paired one.
    pub async fn connect(&self, initial: std::time::Duration, max: std::time::Duration) -> anyhow::Result<()> {
        let mut delay = initial;
        loop {
            let r = match self.check_table().await {
                Ok(()) => self.check_start().await,
                e => e,
            };
            match r {
                Ok(()) => return Ok(()),
                Err(PairError::Unknown(w)) => {
                    tracing::warn!(error = %w, retry_in = ?delay, backend = T::BACKEND, "metadata store not verifiable yet; waiting");
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(max);
                }
                Err(e) => {
                    PAIR_REFUSED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    tracing::error!(error = %e, backend = T::BACKEND, "metadata store refused (glidefs_metastore_pair_refused_total)");
                    return Err(e.into());
                }
            }
        }
    }

    /// CE-D1: a grant of an existing head waits for a check of the table that began after the grant was asked for and found the paired one.
    async fn validate_grant(&self) -> Result<()> {
        let ticket = {
            let g = self.gate.lock().await;
            km::ask(&g.gate)
        };
        let _turn = self.validating.lock().await;
        loop {
            let mut g = self.gate.lock().await;
            if km::may_grant(&g.gate, ticket) {
                return Ok(());
            }
            if g.gate.latched {
                return Err(Failure::Refused("the table is not the one this pool is paired with (a restore or another table): no grant (CE-D1)".into()));
            }
            let (gate, n) = km::begin(g.gate);
            g.gate = gate;
            let paired = g.table_id;
            drop(g);
            let (fresh, read) = self.table.revalidate(paired).await;
            let mut g = self.gate.lock().await;
            g.gate = km::finish(g.gate, n, fresh);
            drop(g);
            if fresh == Fresh::Failed {
                return Err(ambiguous(T::BACKEND, "before_grant", read));
            }
        }
    }
}

#[async_trait]
impl<T: Table> MetaStore for Paired<T> {
    async fn create(&self, key: &str, value: Bytes) -> Result<Created> {
        user_key(key)?;
        self.table.create(key, value).await
    }

    async fn put_if(&self, key: &str, etag: &str, value: Bytes) -> Result<Cas> {
        user_key(key)?;
        self.table.put_if(key, etag, value).await
    }

    async fn delete_if(&self, key: &str, etag: &str) -> Result<bool> {
        user_key(key)?;
        self.table.delete_if(key, etag).await
    }

    async fn get(&self, key: &str) -> Result<Option<Versioned>> {
        user_key(key)?;
        self.table.get(key).await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<String>> {
        let under = if prefix.is_empty() { String::new() } else { format!("{}/", super::parse_prefix(prefix)?.as_ref()) };
        let mut keys = self.table.keys(&under).await?;
        keys.retain(|k| k != PAIR_KEY);
        Ok(keys)
    }

    fn backend(&self) -> &'static str {
        T::BACKEND
    }

    fn max_value_bytes(&self) -> usize {
        km::MAX_VALUE as usize
    }

    async fn before_grant(&self) -> Result<()> {
        self.validate_grant().await
    }

    async fn pairing(&self) -> Option<PairVerdict> {
        Some(match self.check_pair().await {
            Ok(()) => PairVerdict::Paired,
            Err(PairError::Unpaired(_)) => PairVerdict::Unpaired,
            Err(PairError::Unknown(_) | PairError::Refused(_)) => PairVerdict::Unknown,
        })
    }
}
