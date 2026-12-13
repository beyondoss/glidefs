//! An in-memory store on the `object_store` trait with seeded faults, and the mutants that must make the suite red.
//!
//! Faults (all seeded, per call): a delay before and after the apply (so linearization points spread inside the call's interval), a
//! 503 SlowDown or a timeout BEFORE the call applied (not applied), a timeout AFTER it applied (applied, the answer lost). All three
//! errors are `Error::Generic`: the caller cannot tell them apart, which is the contract (C10, C12). LIST may answer from the
//! snapshot it took at its call while writes land during its delay: S3 allows that (the list linearizes at its call). It does not
//! allow a LIST that misses a write completed before it was called: that is the `ListStale` mutant.
use super::backend::{ConditionalDelete, MultipartCreate};
use super::spec::BODY_LEN;
use super::spec::{Outcome, Reply};
use async_trait::async_trait;
use futures::stream::{self, BoxStream, StreamExt, TryStreamExt};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    Error, GetOptions, GetRange, GetResult, GetResultPayload, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult,
    Result,
};
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;

#[derive(Clone, Copy, Debug)]
pub struct Faults {
    pub p_503: f64,
    pub p_timeout_before: f64,
    pub p_timeout_after: f64,
    pub max_delay_us: u64,
}

impl Faults {
    pub const NONE: Faults = Faults {
        p_503: 0.0,
        p_timeout_before: 0.0,
        p_timeout_after: 0.0,
        max_delay_us: 300,
    };
    pub const SOME: Faults = Faults {
        p_503: 0.04,
        p_timeout_before: 0.03,
        p_timeout_after: 0.05,
        max_delay_us: 600,
    };
}

/// A store that breaks one clause of the contract.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mutant {
    /// C2: an `If-Match` PUT ignores the ETag (a store with no conditional writes: `storage_compatibility`'s Flaky).
    IfMatchIgnoresEtag,
    /// C1: a create-only PUT overwrites.
    CreateOverwrites,
    /// C3: `If-Match` tests the ETag, yields, then writes: another writer lands in between.
    CasNotAtomic,
    /// C6: a delete answers Ok and leaves the object.
    DeleteNotApplied,
    /// C7: a conditional delete ignores the version.
    CondDeleteIgnoresEtag,
    /// C8a (`E-s3-list-current`): a LIST answers what the previous LIST saw.
    ListStale,
    /// C8b: a LIST is not in ascending order.
    ListReversed,
    /// C4: a third of the reads answer the version before the last overwrite.
    StaleRead,
    /// C5: every version of a key has the same ETag.
    EtagCollides,
    /// C15: a version counter that restarts when the key is deleted and created again: a stale incarnation's `If-Match` matches the new one.
    EtagRestartsAfterDelete,
    /// C9: a ranged GET is shifted by one byte.
    RangeOffByOne,
    /// C1-mp: a multipart create-only upload has no condition at all (what `upload_pack`'s large-pack branch does today).
    MultipartIgnoresCondition,
    /// C1-mp: a multipart create-only upload tests the key at INITIATE and writes at Complete: a key created in between is overwritten.
    MultipartCondAtInitiate,
    /// C14: a third of the create-only PUTs on an ABSENT key answer `AlreadyExists` with no delete anywhere (S3 409s only for a concurrent delete).
    Spurious409OnCreate,
    /// C11: a quarter of the acknowledged writes are lost right after the acknowledgement.
    DropsAckedWrite,
}

impl Mutant {
    pub const ALL: [Mutant; 15] = [
        Mutant::IfMatchIgnoresEtag,
        Mutant::CreateOverwrites,
        Mutant::CasNotAtomic,
        Mutant::DeleteNotApplied,
        Mutant::CondDeleteIgnoresEtag,
        Mutant::ListStale,
        Mutant::ListReversed,
        Mutant::StaleRead,
        Mutant::EtagCollides,
        Mutant::EtagRestartsAfterDelete,
        Mutant::RangeOffByOne,
        Mutant::MultipartIgnoresCondition,
        Mutant::MultipartCondAtInitiate,
        Mutant::Spurious409OnCreate,
        Mutant::DropsAckedWrite,
    ];
}

#[derive(Default, Debug)]
pub struct Stats {
    pub rejected_503: AtomicU64,
    pub timeout_before: AtomicU64,
    pub timeout_after: AtomicU64,
}

struct Inner {
    mem: InMemory,
    faults: Faults,
    mutant: Option<Mutant>,
    rng: std::sync::Mutex<u64>,
    /// Serializes the apply of every write and conditional delete: the store's atomicity (C3).
    apply: tokio::sync::Mutex<()>,
    /// `StaleRead`: the version of a key before its last overwrite.
    prev: std::sync::Mutex<HashMap<Path, (bytes::Bytes, String)>>,
    /// `ListStale`: what the last LIST of a prefix answered.
    last_list: std::sync::Mutex<HashMap<Option<Path>, Vec<ObjectMeta>>>,
    /// `EtagRestartsAfterDelete`: writes to a key since it was last deleted.
    count: std::sync::Mutex<HashMap<Path, u64>>,
    stats: Stats,
}

#[derive(Clone)]
pub struct FaultStore(Arc<Inner>);

impl fmt::Debug for FaultStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "FaultStore({:?})", self.0.mutant)
    }
}
impl fmt::Display for FaultStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "FaultStore")
    }
}

enum Fate {
    Ok,
    /// Applied, then the answer is lost.
    LoseAnswer,
}

fn generic(what: &str) -> Error {
    Error::Generic {
        store: "FaultStore",
        source: what.to_string().into(),
    }
}

impl FaultStore {
    pub fn new(seed: u64, faults: Faults, mutant: Option<Mutant>) -> Self {
        FaultStore(Arc::new(Inner {
            mem: InMemory::new(),
            faults,
            mutant,
            rng: std::sync::Mutex::new(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1),
            apply: tokio::sync::Mutex::new(()),
            prev: Default::default(),
            last_list: Default::default(),
            count: Default::default(),
            stats: Stats::default(),
        }))
    }

    pub fn stats(&self) -> &Stats {
        &self.0.stats
    }

    fn rand(&self) -> u64 {
        let mut s = self.0.rng.lock().unwrap();
        *s ^= *s << 13;
        *s ^= *s >> 7;
        *s ^= *s << 17;
        *s
    }

    fn unit(&self) -> f64 {
        (self.rand() >> 11) as f64 / (1u64 << 53) as f64
    }

    async fn delay(&self) {
        let us = self.rand() % self.0.faults.max_delay_us.max(1);
        tokio::time::sleep(Duration::from_micros(us)).await;
    }

    /// Delay, then roll the faults that fire before the apply.
    async fn before(&self) -> Result<Fate> {
        let f = self.0.faults;
        self.delay().await;
        let r = self.unit();
        if r < f.p_503 {
            self.0.stats.rejected_503.fetch_add(1, Relaxed);
            return Err(generic("503 SlowDown"));
        }
        if r < f.p_503 + f.p_timeout_before {
            self.0.stats.timeout_before.fetch_add(1, Relaxed);
            self.delay().await;
            return Err(generic("operation timed out (before the store applied it)"));
        }
        if r < f.p_503 + f.p_timeout_before + f.p_timeout_after {
            return Ok(Fate::LoseAnswer);
        }
        Ok(Fate::Ok)
    }

    async fn after<T>(&self, fate: Fate, v: T) -> Result<T> {
        self.delay().await;
        match fate {
            Fate::Ok => Ok(v),
            Fate::LoseAnswer => {
                self.0.stats.timeout_after.fetch_add(1, Relaxed);
                Err(generic("operation timed out (after the store applied it)"))
            }
        }
    }

    fn is(&self, m: Mutant) -> bool {
        self.0.mutant == Some(m)
    }

    fn collided(&self, path: &Path) -> String {
        format!("\"collide-{path}\"")
    }

    fn out_etag(&self, path: &Path, real: Option<String>) -> Option<String> {
        if self.is(Mutant::EtagCollides) {
            real.map(|_| self.collided(path))
        } else if self.is(Mutant::EtagRestartsAfterDelete) {
            real.map(|_| {
                format!(
                    "\"v{}\"",
                    self.0.count.lock().unwrap().get(path).copied().unwrap_or(0)
                )
            })
        } else {
            real
        }
    }

    async fn remember_prev(&self, path: &Path) {
        if !self.is(Mutant::StaleRead) {
            return;
        }
        if let Ok(r) = self.0.mem.get(path).await {
            let e = r.meta.e_tag.clone().unwrap_or_default();
            if let Ok(b) = r.bytes().await {
                self.0.prev.lock().unwrap().insert(path.clone(), (b, e));
            }
        }
    }
}

#[async_trait]
impl ObjectStore for FaultStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        let fate = self.before().await?;
        let mut opts = opts;
        match &opts.mode {
            PutMode::Update(_) if self.is(Mutant::IfMatchIgnoresEtag) => {
                opts = PutOptions::default()
            }
            PutMode::Create if self.is(Mutant::CreateOverwrites) => opts = PutOptions::default(),
            PutMode::Create
                if self.is(Mutant::Spurious409OnCreate)
                    && self.rand() % 3 == 0
                    && self.0.mem.head(location).await.is_err() =>
            {
                return Err(Error::AlreadyExists {
                    path: location.to_string(),
                    source: "409 with no delete".into(),
                });
            }
            PutMode::Update(v) if self.is(Mutant::CasNotAtomic) => {
                // test, yield, write: not one step
                let cur = self.0.mem.head(location).await.ok().and_then(|m| m.e_tag);
                if cur != v.e_tag {
                    return Err(Error::Precondition {
                        path: location.to_string(),
                        source: "etag mismatch".into(),
                    });
                }
                tokio::time::sleep(Duration::from_micros(1500)).await;
                let put = self
                    .0
                    .mem
                    .put_opts(location, payload, PutOptions::default())
                    .await?;
                return self.after(fate, put).await;
            }
            _ => {}
        }
        if let PutMode::Update(v) = &mut opts.mode
            && (self.is(Mutant::EtagCollides) || self.is(Mutant::EtagRestartsAfterDelete))
            && v.e_tag.is_some()
            && v.e_tag == self.out_etag(location, Some(String::new()))
        {
            v.e_tag = self.0.mem.head(location).await.ok().and_then(|m| m.e_tag);
        }
        let mut put = {
            let _g = self.0.apply.lock().await;
            self.remember_prev(location).await;
            let p = self.0.mem.put_opts(location, payload, opts).await?;
            *self
                .0
                .count
                .lock()
                .unwrap()
                .entry(location.clone())
                .or_default() += 1;
            p
        };
        put.e_tag = self.out_etag(location, put.e_tag);
        if self.is(Mutant::DropsAckedWrite) && self.rand() % 4 == 0 {
            let _ = self.0.mem.delete(location).await; // acknowledged, then gone
        }
        self.after(fate, put).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.0.mem.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let fate = self.before().await?;
        let mut options = options;
        if self.is(Mutant::RangeOffByOne)
            && let Some(GetRange::Bounded(r)) = &options.range
        {
            options.range = Some(GetRange::Bounded(
                r.start + 1..(r.end + 1).min(BODY_LEN as u64),
            ));
        }
        let stale = self.is(Mutant::StaleRead)
            && !options.head
            && options.range.is_none()
            && self.rand() % 3 == 0;
        let mut res = self.0.mem.get_opts(location, options).await?;
        if stale && let Some((b, e)) = self.0.prev.lock().unwrap().get(location).cloned() {
            res.meta.e_tag = Some(e);
            res.payload = GetResultPayload::Stream(stream::once(async move { Ok(b) }).boxed());
        } else {
            res.meta.e_tag = self.out_etag(location, res.meta.e_tag.take());
        }
        self.after(fate, res).await
    }

    async fn delete(&self, location: &Path) -> Result<()> {
        let fate = self.before().await?;
        if !self.is(Mutant::DeleteNotApplied) {
            let _g = self.0.apply.lock().await;
            self.0.mem.delete(location).await?;
            self.0.count.lock().unwrap().remove(location);
        }
        self.after(fate, ()).await
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let this = self.clone();
        let prefix = prefix.cloned();
        stream::once(async move {
            let fate = this.before().await?;
            // The snapshot is taken here, at the call; writes that land during the delay below are not in it (allowed).
            let mut metas: Vec<ObjectMeta> = this.0.mem.list(prefix.as_ref()).try_collect().await?;
            if this.is(Mutant::ListReversed) {
                metas.reverse();
            }
            if this.is(Mutant::ListStale) {
                metas = std::mem::replace(
                    this.0
                        .last_list
                        .lock()
                        .unwrap()
                        .entry(prefix.clone())
                        .or_default(),
                    metas,
                );
            }
            for m in &mut metas {
                m.e_tag = this.out_etag(&m.location.clone(), m.e_tag.take());
            }
            let metas = this.after(fate, metas).await?;
            Ok::<_, Error>(stream::iter(metas.into_iter().map(Ok)))
        })
        .try_flatten()
        .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.0.mem.list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &Path, to: &Path) -> Result<()> {
        self.0.mem.copy(from, to).await
    }

    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> Result<()> {
        self.0.mem.copy_if_not_exists(from, to).await
    }
}

#[async_trait]
impl ConditionalDelete for FaultStore {
    async fn delete_if_match(&self, key: &Path, etag: &str) -> std::result::Result<bool, String> {
        let fate = self.before().await.map_err(|e| e.to_string())?;
        let removed = {
            let _g = self.0.apply.lock().await;
            match self.0.mem.head(key).await {
                Err(Error::NotFound { .. }) => true,
                Err(e) => return Err(e.to_string()),
                Ok(m) => {
                    let real = m.e_tag.unwrap_or_default();
                    let held = self.out_etag(key, Some(real.clone())).unwrap_or(real);
                    if held == etag || self.is(Mutant::CondDeleteIgnoresEtag) {
                        if !self.is(Mutant::DeleteNotApplied) {
                            self.0.mem.delete(key).await.map_err(|e| e.to_string())?;
                            self.0.count.lock().unwrap().remove(key);
                        }
                        true
                    } else {
                        false
                    }
                }
            }
        };
        self.after(fate, removed).await.map_err(|e| e.to_string())
    }
}

#[async_trait]
impl MultipartCreate for FaultStore {
    async fn create(&self, key: &Path, bytes: Vec<u8>) -> Outcome {
        let Ok(fate) = self.before().await else {
            return Outcome::Ambiguous;
        };
        // initiate; a mutant that tests here has looked at the key before the window
        let seen_at_initiate = self.0.mem.head(key).await.is_ok();
        if self.is(Mutant::MultipartCondAtInitiate) && seen_at_initiate {
            return Outcome::Reply(Reply::AlreadyExists);
        }
        // the part uploads: the window in which another writer can create the key
        tokio::time::sleep(Duration::from_micros(1200)).await;
        // Complete, with If-None-Match: tested and applied as one step
        let res = {
            let _g = self.0.apply.lock().await;
            let mode = if self.is(Mutant::MultipartIgnoresCondition)
                || self.is(Mutant::MultipartCondAtInitiate)
            {
                PutOptions::default()
            } else {
                PutOptions::from(PutMode::Create)
            };
            let r = self
                .0
                .mem
                .put_opts(key, PutPayload::from(bytes), mode)
                .await;
            if r.is_ok() {
                *self.0.count.lock().unwrap().entry(key.clone()).or_default() += 1;
            }
            r
        };
        match res {
            Ok(mut p) => {
                p.e_tag = self.out_etag(key, p.e_tag);
                match self.after(fate, p).await {
                    Ok(p) => Outcome::Reply(Reply::PutOk {
                        etag: p.e_tag.unwrap_or_default(),
                    }),
                    Err(_) => Outcome::Ambiguous,
                }
            }
            Err(Error::AlreadyExists { .. }) => Outcome::Reply(Reply::AlreadyExists),
            Err(_) => Outcome::Ambiguous,
        }
    }
}

/// The production `ObjectMetaStore` takes the same conditional DELETE through its own trait.
#[async_trait]
impl glidefs::metastore::CondDelete for FaultStore {
    async fn delete_if_match(&self, key: &Path, etag: &str) -> std::result::Result<bool, String> {
        ConditionalDelete::delete_if_match(self, key, etag).await
    }
}
