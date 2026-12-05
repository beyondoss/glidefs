//! The owner record of a bless or a collector pass: the one object its commit and an operator's abandon both write by compare-and-swap
//! (`glidefs_kernels::gc_liveness`: `start_verdict`, `commit_verdict`, `fence_verdict`, `removable`; the model `o_step`).
//!
//! A holder (a bless, a collector pass) takes a token from a lease counter, creates `{records}/{token}` as `held`, and commits it
//! (`committed`) before the publish or the deletes it guards. An operator's abandon fences the token (`fenced`) and only then removes its
//! markers and claims: a fenced record can never commit, so the holder's publish or deletes can never land. A committed record is refused
//! the fence, so a publish or delete that may be in flight is never cleared under.

use std::sync::Arc;

use anyhow::{Context, Result};
use glidefs_kernels::gc_liveness::{Owner, OwnerWrite, commit_verdict, fence_verdict, start_verdict};
use glidefs_kernels::manifest_publish::Mode;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, PutPayload};

/// The record's key for `token` under `records` (a directory-like prefix without a trailing slash).
pub fn record_key(records: &str, token: u64) -> ObjectPath {
    ObjectPath::from(format!("{}/{}", records.trim_end_matches('/'), token))
}

fn body(o: Owner) -> &'static str {
    match o {
        Owner::Held => "held",
        Owner::Committed => "committed",
        Owner::Fenced => "fenced",
        Owner::Absent => "",
    }
}

/// What the store holds of the record, and its version. A body that is none of the states is an error: nothing is decided on it.
pub async fn read(store: &Arc<dyn ObjectStore>, key: &ObjectPath) -> Result<(Owner, Option<String>)> {
    match store.get(key).await {
        Ok(r) => {
            let etag = r.meta.e_tag.clone();
            let text = String::from_utf8_lossy(&r.bytes().await?).to_string();
            let o = [Owner::Held, Owner::Committed, Owner::Fenced].into_iter().find(|o| body(*o) == text.trim()).with_context(|| format!("owner record {key} holds {text:?}"))?;
            Ok((o, etag))
        }
        Err(object_store::Error::NotFound { .. }) => Ok((Owner::Absent, None)),
        Err(e) => Err(e).with_context(|| format!("read owner record {key}")),
    }
}

/// Carry out a verdict's write. `Ok(true)`: the record now says what the verdict wanted (written, or already). `Ok(false)`: refused, or the
/// write lost to another's.
async fn apply(store: &Arc<dyn ObjectStore>, key: &ObjectPath, w: OwnerWrite, etag: Option<&str>) -> Result<bool> {
    let (to, mode) = match w {
        OwnerWrite::Already => return Ok(true),
        OwnerWrite::Refuse => return Ok(false),
        OwnerWrite::Create(o) => (o, Mode::CreateOnly),
        OwnerWrite::Update(o) => (o, Mode::Conditional),
    };
    match crate::effects::store().put_by_mode(&**store, key, PutPayload::from(body(to)), mode, etag).await {
        Ok(_) => Ok(true),
        Err(object_store::Error::Precondition { .. } | object_store::Error::AlreadyExists { .. }) => Ok(false),
        Err(e) => Err(e).with_context(|| format!("write owner record {key}")),
    }
}

/// The holder creates its record `held`. An error when a fence got there first (the operator abandoned this token).
pub async fn start(store: &Arc<dyn ObjectStore>, key: &ObjectPath) -> Result<()> {
    let (o, etag) = read(store, key).await?;
    if apply(store, key, start_verdict(o), etag.as_deref()).await? {
        Ok(())
    } else {
        anyhow::bail!("owner record {key} is already {o:?}: this run was abandoned")
    }
}

/// The holder commits, before the publish or the deletes the record guards. An error when the record is fenced or missing: do not publish, do
/// not delete.
pub async fn commit(store: &Arc<dyn ObjectStore>, key: &ObjectPath) -> Result<()> {
    let (o, etag) = read(store, key).await?;
    if apply(store, key, commit_verdict(o), etag.as_deref()).await? {
        Ok(())
    } else {
        anyhow::bail!("owner record {key} is {o:?}: this run was abandoned and may not publish or delete")
    }
}

/// An operator fences the token. `Ok(Some(o))`: the record is `Fenced` (what `removable` admits); `Ok(None)`: refused (the holder committed:
/// its publish or deletes may be in flight) or the write lost to the holder's own commit.
pub async fn fence(store: &Arc<dyn ObjectStore>, key: &ObjectPath) -> Result<Option<Owner>> {
    let (o, etag) = read(store, key).await?;
    if apply(store, key, fence_verdict(o), etag.as_deref()).await? { Ok(Some(Owner::Fenced)) } else { Ok(None) }
}

/// The records of a bless of `name` (a base, an image, a tag): `{db}/bless-owners/{name}`.
pub fn bless_records(db_path: &str, name: &str) -> String {
    format!("{}/bless-owners/{}", db_path.trim_end_matches('/'), name)
}

/// A bless starts: its token (a counter per name, so a later bless holds a higher one) and its record, `held`. Everything it writes before
/// its publish carries the token; the publish is preceded by [`commit`].
pub async fn begin_bless(store: &Arc<dyn ObjectStore>, db_path: &str, name: &str) -> Result<(u64, ObjectPath)> {
    let token = acquire_lease(store, &format!("{}/bless-lease/bases/{}", db_path.trim_end_matches('/'), name)).await?;
    let key = record_key(&bless_records(db_path, name), token);
    start(store, &key).await?;
    Ok((token, key))
}

/// Take the collector lease at `key`: a counter, advanced by a conditional PUT, so a newer collector always holds a higher token than an
/// older one. Returns this collector's token.
pub async fn acquire_lease(store: &Arc<dyn object_store::ObjectStore>, key: &str) -> Result<u64> {
    use glidefs_kernels::gc_liveness::{lease_next, LeaseRead};
    let path = ObjectPath::from(key.to_string());
    for _ in 0..16 {
        let (read, etag) = match store.get(&path).await {
            Ok(r) => {
                let etag = r.meta.e_tag.clone();
                let read = match String::from_utf8_lossy(&r.bytes().await?).trim().parse::<u64>() {
                    Ok(n) => LeaseRead::Counter(n),
                    Err(_) => LeaseRead::Unreadable,
                };
                (read, etag)
            }
            Err(object_store::Error::NotFound { .. }) => (LeaseRead::Absent, None),
            Err(e) => return Err(e).context("read collector lease"),
        };
        let Some(next) = lease_next(read) else {
            anyhow::bail!("collector lease at {key} cannot issue a token (unreadable or exhausted counter)");
        };
        let put = crate::effects::store().put_by_mode(&**store, &path, object_store::PutPayload::from(next.token.to_string()), next.mode, etag.as_deref()).await;
        match put {
            Ok(_) => return Ok(next.token),
            Err(object_store::Error::Precondition { .. } | object_store::Error::AlreadyExists { .. }) => continue,
            Err(e) => return Err(e).context("take collector lease"),
        }
    }
    anyhow::bail!("collector lease at {key} is contended: another collector keeps taking it")
}
