//! The conformance suite: concurrent clients run random calls on one store, record a history, and the history is checked against the
//! contract. One entry point, [`conformance`], for every backend: the in-memory fault store (CI), real S3 (nightly), a future store.
use super::backend::ContractStore;
use super::checker::{Event, Violation, check, render};
use super::spec::*;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};

/// Keys per history: two groups of three. Small, so calls collide; one LIST page holds them all.
pub use super::spec::KEYS;

#[derive(Clone, Copy, Debug)]
pub struct SuiteCfg {
    pub clients: usize,
    pub ops_per_client: usize,
    pub histories: usize,
    pub seed: u64,
    pub spec: SpecCfg,
    /// How many of [`KEYS`] the clients use: fewer, and calls collide more.
    pub nkeys: usize,
    /// Half the create-only writes are multipart (C1-mp): needs a backend with a `MultipartCreate`.
    pub multipart: bool,
    /// Send only the five operations of the production `MetaStore` (create, put_if, delete_if, get, list): an overwrite, a ranged read and an
    /// unconditional delete become a create and a get.
    pub metastore: bool,
}

impl SuiteCfg {
    pub const CI: SuiteCfg = SuiteCfg {
        clients: 4,
        ops_per_client: 9,
        histories: 40,
        seed: 1,
        spec: SpecCfg {
            lost_retry_rejects: false,
            conflict_409: false,
        },
        nkeys: 6,
        multipart: false,
        metastore: false,
    };
}

struct Clock(AtomicU64);
impl Clock {
    fn tick(&self) -> u64 {
        self.0.fetch_add(1, SeqCst)
    }
}

struct Shared {
    store: Arc<dyn ContractStore>,
    clock: Clock,
    next_val: AtomicU64,
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

async fn client(
    sh: Arc<Shared>,
    id: usize,
    seed: u64,
    n: usize,
    nkeys: usize,
    cfg_mp: bool,
    metastore: bool,
) -> Vec<Event> {
    let mut rng = Rng(seed.wrapping_mul(0x2545_F491_4F6C_DD1D) | 1);
    let mut etags: HashMap<Key, Vec<String>> = HashMap::new(); // what this client has seen of each key, to condition on later
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        let key = KEYS[rng.below(nkeys)];
        let val = sh.next_val.fetch_add(1, SeqCst);
        let if_match = || -> Cond { Cond::IfMatch("\"stale-etag\"".into()) };
        let op = match rng.below(100) {
            0..=14 => Op::Put {
                key,
                val,
                cond: Cond::Overwrite,
            },
            15..=29 => Op::Put {
                key,
                val,
                cond: if cfg_mp && rng.below(2) == 0 {
                    Cond::CreateMultipart
                } else {
                    Cond::Create
                },
            },
            30..=49 => {
                let seen = etags.get(&key).filter(|v| !v.is_empty());
                let cond = match seen {
                    Some(v) if rng.below(10) != 0 => Cond::IfMatch(v[rng.below(v.len())].clone()),
                    _ => if_match(),
                };
                Op::Put { key, val, cond }
            }
            50..=57 => Op::Get { key },
            58..=63 => Op::Head { key },
            64..=70 => {
                let start = rng.below(BODY_LEN - 1);
                Op::GetRange {
                    key,
                    start,
                    end: start + 1 + rng.below(BODY_LEN - start),
                }
            }
            71..=78 => Op::Delete { key },
            79..=87 => {
                let seen = etags.get(&key).filter(|v| !v.is_empty());
                let etag = match seen {
                    Some(v) if rng.below(8) != 0 => v[rng.below(v.len())].clone(),
                    _ => "\"stale-etag\"".into(),
                };
                Op::DeleteIfMatch { key, etag }
            }
            _ => Op::List {
                group: [None, Some(0), Some(1)][rng.below(3)],
            },
        };
        let op = match op {
            Op::Put {
                key,
                val,
                cond: Cond::Overwrite,
            } if metastore => Op::Put {
                key,
                val,
                cond: Cond::Create,
            },
            Op::GetRange { key, .. } | Op::Delete { key } if metastore => Op::Get { key },
            o => o,
        };
        let call = sh.clock.tick();
        let outcome = sh.store.call(&op).await;
        let ret = sh.clock.tick();
        match &outcome {
            Outcome::Reply(
                Reply::PutOk { etag } | Reply::Got { etag, .. } | Reply::Head { etag },
            ) => etags.entry(key).or_default().push(etag.clone()),
            _ => {}
        }
        out.push(Event {
            client: id,
            op,
            call,
            ret,
            outcome,
        });
    }
    out
}

/// One history on `store` under `base`: `cfg.clients` tasks of `cfg.ops_per_client` random calls each.
pub async fn run_history(store: Arc<dyn ContractStore>, cfg: SuiteCfg, seed: u64) -> Vec<Event> {
    let sh = Arc::new(Shared {
        store,
        clock: Clock(AtomicU64::new(1)),
        next_val: AtomicU64::new(seed.wrapping_mul(1_000_003) << 8 | 1),
    });
    let tasks: Vec<_> = (0..cfg.clients)
        .map(|c| {
            tokio::spawn(client(
                sh.clone(),
                c,
                seed * 31 + c as u64,
                cfg.ops_per_client,
                cfg.nkeys,
                cfg.multipart,
                cfg.metastore,
            ))
        })
        .collect();
    let mut h = Vec::new();
    for t in tasks {
        h.extend(t.await.expect("client task"));
    }
    h
}

#[derive(Default, Debug)]
pub struct Summary {
    pub histories: usize,
    pub calls: usize,
    pub ambiguous: usize,
    /// Calls that got a definite answer, by kind: a backend on which one kind is always ambiguous proves nothing about it.
    pub definite: std::collections::BTreeMap<&'static str, usize>,
    /// Calls the store ANSWERED YES to, by kind (a `PutOk`, a `CondDeleted(true)`): a store that refuses every conditional write (C14 lets
    /// S3 answer 409) passes the checker, and only this count shows it.
    pub landed: std::collections::BTreeMap<&'static str, usize>,
}

pub fn kind(op: &Op) -> &'static str {
    match op {
        Op::Put {
            cond: Cond::Overwrite,
            ..
        } => "put:overwrite",
        Op::Put {
            cond: Cond::Create, ..
        } => "put:create",
        Op::Put {
            cond: Cond::CreateMultipart,
            ..
        } => "put:create-mp",
        Op::Put {
            cond: Cond::IfMatch(_),
            ..
        } => "put:if-match",
        Op::Get { .. } => "get",
        Op::GetRange { .. } => "range",
        Op::Head { .. } => "head",
        Op::Delete { .. } => "delete",
        Op::DeleteIfMatch { .. } => "delete-if",
        Op::List { .. } | Op::Probe { .. } => "list",
    }
}

impl Summary {
    /// Every kind in `kinds` got at least `n` definite answers.
    pub fn landed_at_least(&self, kinds: &[&str], n: usize) -> Result<(), String> {
        let short: Vec<_> = kinds
            .iter()
            .filter(|k| self.landed.get(*k).copied().unwrap_or(0) < n)
            .collect();
        if short.is_empty() {
            Ok(())
        } else {
            Err(format!(
                "fewer than {n} acknowledged writes for {short:?}: {:?}",
                self.landed
            ))
        }
    }

    pub fn at_least(&self, kinds: &[&str], n: usize) -> Result<(), String> {
        let short: Vec<_> = kinds
            .iter()
            .filter(|k| self.definite.get(*k).copied().unwrap_or(0) < n)
            .collect();
        if short.is_empty() {
            Ok(())
        } else {
            Err(format!(
                "fewer than {n} definite answers for {short:?}: {:?}",
                self.definite
            ))
        }
    }
}

/// Run `cfg.histories` histories, each on a fresh store (or a fresh namespace of one) from `fresh(seed)`, and check each against the
/// contract. The first violation is returned with its history. THE entry point: a new backend implements [`ContractStore`] and calls this.
pub async fn conformance<F>(cfg: SuiteCfg, fresh: F) -> Result<Summary, Violation>
where
    F: FnMut(u64) -> Arc<dyn ContractStore>,
{
    conformance_each(cfg, fresh, |_| async { Ok(()) }).await
}

/// [`conformance`], running `after(seed)` right after each history's calls and BEFORE it is checked (a live leg cleans its namespace there,
/// so what it leaves behind never outgrows one history, whatever the check says).
pub async fn conformance_each<F, A, Fut>(
    cfg: SuiteCfg,
    mut fresh: F,
    mut after: A,
) -> Result<Summary, Violation>
where
    F: FnMut(u64) -> Arc<dyn ContractStore>,
    A: FnMut(u64) -> Fut,
    Fut: std::future::Future<Output = Result<(), String>>,
{
    let mut sum = Summary::default();
    for i in 0..cfg.histories {
        let seed = cfg.seed + i as u64;
        let h = run_history(fresh(seed), cfg, seed).await;
        sum.histories += 1;
        after(seed)
            .await
            .map_err(|e| Violation(format!("seed {seed}: cleanup: {e}")))?;
        sum.calls += h.len();
        sum.ambiguous += h.iter().filter(|e| e.outcome == Outcome::Ambiguous).count();
        for e in h.iter().filter(|e| e.outcome != Outcome::Ambiguous) {
            *sum.definite.entry(kind(&e.op)).or_default() += 1;
            if matches!(
                e.outcome,
                Outcome::Reply(Reply::PutOk { .. } | Reply::CondDeleted(true))
            ) {
                *sum.landed.entry(kind(&e.op)).or_default() += 1;
            }
        }
        check(&h, cfg.spec).map_err(|v| Violation(format!("seed {seed}: {}", v.0)))?;
    }
    Ok(sum)
}

#[allow(dead_code)]
pub fn show(h: &[Event]) -> String {
    render(h)
}

/// C15, stale-incarnation CAS refused (DESIGN D18): a holder of the ETag of a deleted incarnation cannot update the key's next
/// incarnation. Create, delete, create again, update at the first ETag: the update must be refused and the second incarnation stand.
pub async fn stale_incarnation_is_refused(
    store: &dyn ContractStore,
    val_base: Val,
) -> Result<(), String> {
    let (a, b, c) = (val_base, val_base + 1, val_base + 2);
    let key = 0;
    let put = |val, cond| Op::Put { key, val, cond };
    let first = store.call(&put(a, Cond::Create)).await;
    let Outcome::Reply(Reply::PutOk { etag: e1 }) = first else {
        return Err(format!("first create answered {first:?}"));
    };
    let del = store
        .call(&Op::DeleteIfMatch {
            key,
            etag: e1.clone(),
        })
        .await;
    if del != Outcome::Reply(Reply::CondDeleted(true)) {
        return Err(format!("delete answered {del:?}"));
    }
    let second = store.call(&put(b, Cond::Create)).await;
    let Outcome::Reply(Reply::PutOk { etag: e2 }) = second else {
        return Err(format!("second create answered {second:?}"));
    };
    if e1 == e2 {
        return Err(format!("the second incarnation has the first's ETag {e1}"));
    }
    match store.call(&put(c, Cond::IfMatch(e1))).await {
        Outcome::Reply(Reply::Precondition) => {}
        o => {
            return Err(format!(
                "an update at the first incarnation's ETag answered {o:?}, not Precondition"
            ));
        }
    }
    match store.call(&Op::Get { key }).await {
        Outcome::Reply(Reply::Got { val, .. }) if val == b => Ok(()),
        o => Err(format!("the second incarnation does not stand: {o:?}")),
    }
}
