//! The one interface a backend is tested through: [`ContractStore`], the contract's calls in the contract's terms, and its one
//! implementation, [`MetaBackend`]: it wraps the PRODUCTION `glidefs::metastore::MetaStore` (S3 Standard, DynamoDB, and S3
//! over the fault store). There is no test-only adapter of a store: the code under test is the code that runs.
use super::spec::*;
use async_trait::async_trait;
use glidefs::metastore::{Cas, Created, Failure, MetaStore};
use std::sync::Arc;

/// A store under test. `call` runs one contract op on this store's namespace and answers in the contract's terms: a reply when the
/// store said whether the call applied, [`Outcome::Ambiguous`] when it did not.
#[async_trait]
pub trait ContractStore: Send + Sync {
    async fn call(&self, op: &Op) -> Outcome;
}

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
                Op::Put { key, val, cond: Cond::Create } => match ambiguous(s.create(&key_name(*key), body(*val).into()).await)? {
                    Created::Created(etag) => Reply::PutOk { etag },
                    Created::AlreadyExists => Reply::AlreadyExists,
                    // the key was deleted while the create was in flight: not applied (spec C11/C14: "not applied, whatever the key holds"), reported as the
                    // spec's AlreadyExists
                    Created::DeletedConcurrently => Reply::AlreadyExists,
                },
                Op::Put { key, val, cond: Cond::IfMatch(e) } => match ambiguous(s.put_if(&key_name(*key), e, body(*val).into()).await)? {
                    Cas::Put(etag) => Reply::PutOk { etag },
                    Cas::Precondition => Reply::Precondition,
                },
                Op::Get { key } | Op::Head { key } => match ambiguous(s.get(&key_name(*key)).await)? {
                    None => Reply::NotFound,
                    Some(v) => match (op, val_of_body(&v.value)) {
                        (Op::Head { .. }, _) => Reply::Head { etag: v.etag },
                        (_, Some(val)) => Reply::Got { val, etag: v.etag },
                        (_, None) => Reply::Corrupt,
                    },
                },
                Op::DeleteIfMatch { key, etag } => Reply::CondDeleted(ambiguous(s.delete_if(&key_name(*key), etag).await)?),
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
                Op::Put { cond: Cond::Overwrite | Cond::CreateMultipart, .. } | Op::Delete { .. } | Op::GetRange { .. } | Op::Probe { .. } => {
                    panic!("{op:?} is not a MetaStore operation: the suite sends only create, put_if, delete_if, get and list")
                }
            })
        };
        match reply.await {
            Ok(r) => Outcome::Reply(r),
            Err(o) => o,
        }
    }
}
