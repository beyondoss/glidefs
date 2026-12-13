//! The one interface a backend implements to be tested: [`ContractStore`], the contract's calls in the contract's terms. `ObjectBackend`
//! adapts anything on the `object_store` trait (S3 Standard, S3 Express, the fault store); `live.rs` has the DynamoDB adapter.
use super::spec::*;
use super::suite::KEYS;
use async_trait::async_trait;
use futures::StreamExt;
use glidefs::metastore::{Cas, Created, Failure, MetaStore};
use object_store::path::Path;
use object_store::{
    Error, GetOptions, GetRange, ObjectStore, PutMode, PutOptions, PutPayload, UpdateVersion,
};
use std::sync::Arc;

/// A store under test. `call` runs one contract op on this store's namespace and answers in the contract's terms: a reply when the
/// store said whether the call applied (a 404, a 412, a condition that failed), [`Outcome::Ambiguous`] for every other failure.
#[async_trait]
pub trait ContractStore: Send + Sync {
    async fn call(&self, op: &Op) -> Outcome;
}

/// The conditional DELETE, which `object_store` has no call for: `parse_object_store::S3Delete` on S3, the fault store here.
#[async_trait]
pub trait ConditionalDelete: Send + Sync {
    /// `Ok(true)`: removed, or already gone (404). `Ok(false)`: the key holds another version (412), left. `Err`: ambiguous.
    async fn delete_if_match(&self, key: &Path, etag: &str) -> Result<bool, String>;
}

/// A create-only MULTIPART write (C1-mp), which `object_store` cannot express: `put_multipart_opts` has no condition. The adapter
/// initiates, uploads the one part and completes with `If-None-Match: *`; the condition is tested at Complete.
#[async_trait]
pub trait MultipartCreate: Send + Sync {
    /// `PutOk` (applied), `AlreadyExists` (refused: 412, or a 409 conflict), or `Ambiguous`.
    async fn create(&self, key: &Path, bytes: Vec<u8>) -> Outcome;
}

pub struct ObjectBackend {
    pub store: Arc<dyn ObjectStore>,
    pub cd: Arc<dyn ConditionalDelete>,
    pub mp: Option<Arc<dyn MultipartCreate>>,
    pub base: Path,
}

pub fn key_path(base: &Path, k: Key) -> Path {
    base.child(format!("g{}", group_of(k)))
        .child(format!("k{}", k % 10))
}

fn group_path(base: &Path, g: Option<u8>) -> Path {
    match g {
        Some(g) => base.child(format!("g{g}")),
        None => base.clone(),
    }
}

/// What a call answered, in the contract's terms. Errors that say whether the call applied (404, 412, 409) are replies; every other
/// error is ambiguous.
fn outcome_of<T>(
    r: Result<T, Error>,
    ok: impl FnOnce(T) -> Reply,
    absent_is: Option<Reply>,
) -> Outcome {
    match r {
        Ok(v) => Outcome::Reply(ok(v)),
        Err(Error::AlreadyExists { .. }) => Outcome::Reply(Reply::AlreadyExists),
        Err(Error::Precondition { .. }) => Outcome::Reply(Reply::Precondition),
        Err(Error::NotFound { .. }) => Outcome::Reply(absent_is.unwrap_or(Reply::NotFound)),
        Err(_) => Outcome::Ambiguous,
    }
}

#[async_trait]
impl ContractStore for ObjectBackend {
    async fn call(&self, op: &Op) -> Outcome {
        let (s, base) = (&self.store, &self.base);
        match op {
            Op::Put {
                key,
                val,
                cond: Cond::CreateMultipart,
            } => {
                self.mp
                    .as_ref()
                    .expect("a CreateMultipart op needs a MultipartCreate")
                    .create(&key_path(base, *key), body(*val))
                    .await
            }
            Op::Put { key, val, cond } => {
                let mode = match cond {
                    Cond::Overwrite => PutMode::Overwrite,
                    Cond::Create | Cond::CreateMultipart => PutMode::Create,
                    Cond::IfMatch(e) => PutMode::Update(UpdateVersion {
                        e_tag: Some(e.clone()),
                        version: None,
                    }),
                };
                let r = s
                    .put_opts(
                        &key_path(base, *key),
                        PutPayload::from(body(*val)),
                        PutOptions::from(mode),
                    )
                    .await;
                // A store that returns no ETag cannot serve the contract: report it as a corrupt reply.
                match r {
                    Ok(p) => match p.e_tag {
                        Some(etag) => Outcome::Reply(Reply::PutOk { etag }),
                        None => Outcome::Reply(Reply::Corrupt),
                    },
                    e => outcome_of(e, |_| unreachable!(), None),
                }
            }
            Op::Get { key } => match s.get(&key_path(base, *key)).await {
                Ok(g) => {
                    let etag = g.meta.e_tag.clone();
                    match (g.bytes().await, etag) {
                        (Ok(b), Some(etag)) => match val_of_body(&b) {
                            Some(val) => Outcome::Reply(Reply::Got { val, etag }),
                            None => Outcome::Reply(Reply::Corrupt),
                        },
                        (Ok(_), None) => Outcome::Reply(Reply::Corrupt),
                        (Err(_), _) => Outcome::Ambiguous,
                    }
                }
                e => outcome_of(e, |_| unreachable!(), None),
            },
            Op::GetRange { key, start, end } => {
                let opts = GetOptions {
                    range: Some(GetRange::Bounded(*start as u64..*end as u64)),
                    ..Default::default()
                };
                match s.get_opts(&key_path(base, *key), opts).await {
                    Ok(g) => match g.bytes().await {
                        Ok(b) => Outcome::Reply(Reply::Range(b.to_vec())),
                        Err(_) => Outcome::Ambiguous,
                    },
                    e => outcome_of(e, |_| unreachable!(), None),
                }
            }
            Op::Head { key } => match s.head(&key_path(base, *key)).await {
                Ok(m) => match m.e_tag {
                    Some(etag) => Outcome::Reply(Reply::Head { etag }),
                    None => Outcome::Reply(Reply::Corrupt),
                },
                e => outcome_of(e, |_| unreachable!(), None),
            },
            Op::Delete { key } => outcome_of(
                s.delete(&key_path(base, *key)).await,
                |_| Reply::Deleted,
                None,
            ),
            Op::DeleteIfMatch { key, etag } => {
                match self.cd.delete_if_match(&key_path(base, *key), etag).await {
                    Ok(b) => Outcome::Reply(Reply::CondDeleted(b)),
                    Err(_) => Outcome::Ambiguous,
                }
            }
            Op::Probe { .. } => unreachable!("a probe is made by the checker"),
            Op::List { group } => {
                let prefix = group_path(base, *group);
                let mut stream = s.list(Some(&prefix));
                let mut keys = Vec::new();
                while let Some(m) = stream.next().await {
                    match m {
                        Ok(m) => match KEYS.iter().find(|k| key_path(base, **k) == m.location) {
                            Some(k) => keys.push(*k),
                            None => return Outcome::Reply(Reply::Listed(vec![255])), // a key nobody wrote
                        },
                        Err(_) => return Outcome::Ambiguous,
                    }
                }
                Outcome::Reply(Reply::Listed(keys))
            }
        }
    }
}

// ---- the production MetaStore, as a ContractStore ----
//
// `MetaBackend` wraps `glidefs::metastore::MetaStore` (the code that runs, not a test adapter). The MetaStore has five operations: the suite
// sends only those to it (`SuiteCfg::metastore`).

/// The name of key `k` in a store: `g{group}/k{n}` (the group is a directory, so a LIST of `g1` is a group's keys).
pub fn key_name(k: Key) -> String {
    format!("g{}/k{}", group_of(k), k % 10)
}

fn key_of(name: &str) -> Option<Key> {
    let (g, k) = name.strip_prefix('g')?.split_once("/k")?;
    Some(g.parse::<u8>().ok()? * 10 + k.parse::<u8>().ok()?)
}

pub struct MetaBackend(pub Arc<dyn MetaStore>);

fn ambiguous<T>(r: Result<T, Failure>) -> Result<T, Outcome> {
    match r {
        Ok(v) => Ok(v),
        Err(Failure::Ambiguous(_)) => Err(Outcome::Ambiguous),
        Err(f @ Failure::Refused(_)) => panic!("the suite sent a call no backend takes: {f}"),
    }
}

#[async_trait]
impl ContractStore for MetaBackend {
    async fn call(&self, op: &Op) -> Outcome {
        let s = &self.0;
        let reply = async {
            Ok(match op {
                Op::Put {
                    key,
                    val,
                    cond: Cond::Create,
                } => match ambiguous(s.create(&key_name(*key), body(*val).into()).await)? {
                    Created::Created(etag) => Reply::PutOk { etag },
                    Created::AlreadyExists => Reply::AlreadyExists,
                    // the key was deleted while the create was in flight: not applied (spec C11/C14: "not applied, whatever the key holds"), reported as the
                    // spec's AlreadyExists
                    Created::DeletedConcurrently => Reply::AlreadyExists,
                },
                Op::Put {
                    key,
                    val,
                    cond: Cond::IfMatch(e),
                } => match ambiguous(s.put_if(&key_name(*key), e, body(*val).into()).await)? {
                    Cas::Put(etag) => Reply::PutOk { etag },
                    Cas::Precondition => Reply::Precondition,
                },
                Op::Get { key } | Op::Head { key } => {
                    match ambiguous(s.get(&key_name(*key)).await)? {
                        None => Reply::NotFound,
                        Some(v) => match (op, val_of_body(&v.value)) {
                            (Op::Head { .. }, _) => Reply::Head { etag: v.etag },
                            (_, Some(val)) => Reply::Got { val, etag: v.etag },
                            (_, None) => Reply::Corrupt,
                        },
                    }
                }
                Op::DeleteIfMatch { key, etag } => {
                    Reply::CondDeleted(ambiguous(s.delete_if(&key_name(*key), etag).await)?)
                }
                Op::List { group } => {
                    let prefix = group.map_or(String::new(), |g| format!("g{g}"));
                    let mut keys = Vec::new();
                    for name in ambiguous(s.list(&prefix).await)? {
                        match key_of(&name) {
                            Some(k) => keys.push(k),
                            None => return Ok(Reply::Listed(vec![255])), // a key nobody wrote
                        }
                    }
                    // The trait assumes no order (C8): the spec's ascending answer is the sorted one.
                    keys.sort_unstable();
                    Reply::Listed(keys)
                }
                Op::Put {
                    cond: Cond::Overwrite | Cond::CreateMultipart,
                    ..
                }
                | Op::Delete { .. }
                | Op::GetRange { .. }
                | Op::Probe { .. } => {
                    panic!(
                        "{op:?} is not a MetaStore operation: the suite sends only create, put_if, delete_if, get and list"
                    )
                }
            })
        };
        match reply.await {
            Ok(r) => Outcome::Reply(r),
            Err(o) => o,
        }
    }
}
