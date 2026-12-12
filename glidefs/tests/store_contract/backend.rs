//! The one interface a backend implements to be tested: [`ContractStore`], the contract's calls in the contract's terms. `ObjectBackend`
//! adapts anything on the `object_store` trait (S3 Standard, S3 Express, the fault store); `live.rs` has the DynamoDB adapter.
use super::spec::*;
use super::suite::KEYS;
use async_trait::async_trait;
use futures::StreamExt;
use object_store::path::Path;
use object_store::{Error, GetOptions, GetRange, ObjectStore, PutMode, PutOptions, PutPayload, UpdateVersion};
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
    base.child(format!("g{}", group_of(k))).child(format!("k{}", k % 10))
}

fn group_path(base: &Path, g: Option<u8>) -> Path {
    match g {
        Some(g) => base.child(format!("g{g}")),
        None => base.clone(),
    }
}

/// What a call answered, in the contract's terms. Errors that say whether the call applied (404, 412, 409) are replies; every other
/// error is ambiguous.
fn outcome_of<T>(r: Result<T, Error>, ok: impl FnOnce(T) -> Reply, absent_is: Option<Reply>) -> Outcome {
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
        Op::Put { key, val, cond: Cond::CreateMultipart } => {
            self.mp.as_ref().expect("a CreateMultipart op needs a MultipartCreate").create(&key_path(base, *key), body(*val)).await
        }
        Op::Put { key, val, cond } => {
            let mode = match cond {
                Cond::Overwrite => PutMode::Overwrite,
                Cond::Create | Cond::CreateMultipart => PutMode::Create,
                Cond::IfMatch(e) => PutMode::Update(UpdateVersion { e_tag: Some(e.clone()), version: None }),
            };
            let r = s.put_opts(&key_path(base, *key), PutPayload::from(body(*val)), PutOptions::from(mode)).await;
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
            let opts = GetOptions { range: Some(GetRange::Bounded(*start as u64..*end as u64)), ..Default::default() };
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
        Op::Delete { key } => outcome_of(s.delete(&key_path(base, *key)).await, |_| Reply::Deleted, None),
        Op::DeleteIfMatch { key, etag } => match self.cd.delete_if_match(&key_path(base, *key), etag).await {
            Ok(b) => Outcome::Reply(Reply::CondDeleted(b)),
            Err(_) => Outcome::Ambiguous,
        },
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
