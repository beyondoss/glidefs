//! One head listing serves every pool of a run.
//!
//! A listing of the register reads the whole store (a DynamoDB `Scan` is billed for the whole table, whatever prefix it filters on), so a run
//! that listed once per pool per phase cost pools times heads. Here a run lists:
//!
//! 1. once before any pool starts (`list_heads`): which pools hold a head, and what the total-wipe guard, the `Creating` reaper and the first
//!    root scan read. None of them deletes a pack on it.
//! 2. once per ROUND for the reads a delete rests on: the `chunks/` pass's second scan and each `p/` pass's `h/`. Each must see a listing that
//!    BEGAN after the pool asked (after its pass record, its claims and its pack listing): a volume forked or created before that is in it, and
//!    one absent from an older listing would read as purged. So a pool that asks waits, and one listing begun then answers every pool that had
//!    asked (`gc_scan::listing_answers`). It is to the pool what its own `LIST` would have been, so no ordering proof changes.
//!
//! A listing starts once every pool still running has asked, or a pool has waited `gc_scan::LISTING_WAIT_MS` (`gc_scan::listing_due`): its
//! claims hold under a lease, so it does not wait for a slow pool without bound. A pool asks at most once in the `chunks/` pass and once per
//! `p/` pass, so a run that no listing times out in lists at most `1 + 1 + PASSES_PER_RUN` times, however many pools there are.
//!
//! Every pool is in flight at once (its pack listing and pass state are held while it waits); `CONCURRENT_POOLS` of them work at a time.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use glidefs_kernels::ddb_meta::PairVerdict;
use glidefs_kernels::gc_scan;
use parking_lot::Mutex;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;
use tracing::error;

use crate::metastore::{Cas, Created, Failure, MetaStore, Result, Versioned};

/// Pools that work at once.
const CONCURRENT_POOLS: usize = 16;

/// The head keys of one listing, by pool: `exports/{pool}/h/{4 hex}/{vol}`.
pub(super) type HeadKeys = HashMap<String, Vec<String>>;

/// One listing of every head in the store. A short or failed listing is an error, never "no heads".
pub(super) async fn list_heads(store: &dyn MetaStore) -> Result<HeadKeys> {
    let mut heads = HeadKeys::new();
    for key in store.list("exports").await? {
        if let Some((pool, _)) = crate::cli::orphan::head_of_key(&key) {
            heads.entry(pool).or_default().push(key);
        }
    }
    Ok(heads)
}

#[derive(Default)]
struct Round {
    /// Pools that have not finished.
    live: usize,
    /// Pools asking that no listing begun yet will answer, and since when the first of them has.
    waiting: usize,
    since: Option<Instant>,
    /// Listings begun.
    begun: u64,
    running: bool,
    /// The last listing that ended: its ordinal and its answer.
    done: Option<(u64, std::result::Result<Arc<HeadKeys>, String>)>,
}

pub(super) struct Register {
    store: Arc<dyn MetaStore>,
    round: Mutex<Round>,
    changed: Notify,
    turns: Arc<Semaphore>,
    failed: AtomicUsize,
}

impl Register {
    pub(super) fn new(store: Arc<dyn MetaStore>) -> Arc<Self> {
        Arc::new(Self { store, round: Mutex::default(), changed: Notify::new(), turns: Arc::new(Semaphore::new(CONCURRENT_POOLS)), failed: AtomicUsize::new(0) })
    }

    /// The store as `pool`'s content store sees it. Every pool of a run joins before any of them works, and leaves when this is dropped.
    pub(super) fn join(self: &Arc<Self>, pool: &str) -> Arc<PoolRegister> {
        self.round.lock().live += 1;
        Arc::new(PoolRegister { register: Arc::clone(self), pool: pool.to_string(), turn: Mutex::new(None) })
    }

    /// Listings of this run that failed: each pool that waited on one kept everything.
    pub(super) fn failed_listings(&self) -> usize {
        self.failed.load(Ordering::Relaxed)
    }

    /// The answer of a listing that began after this call.
    async fn listing(&self) -> Result<Arc<HeadKeys>> {
        let asked = {
            let mut r = self.round.lock();
            r.waiting += 1;
            r.since.get_or_insert_with(Instant::now);
            r.begun
        };
        self.changed.notify_waiters();
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let (start, deadline) = {
                let mut r = self.round.lock();
                if let Some((n, answer)) = &r.done
                    && gc_scan::listing_answers(asked, *n)
                {
                    return answer.clone().map_err(Failure::Ambiguous);
                }
                let waited = r.since.map_or(0, |t| u64::try_from(t.elapsed().as_millis()).unwrap_or(u64::MAX));
                if !r.running && gc_scan::listing_due(r.live, r.waiting, waited) {
                    r.running = true;
                    r.begun += 1;
                    r.waiting = 0;
                    r.since = None;
                    (Some(r.begun), None)
                } else {
                    let wait = Duration::from_millis(gc_scan::LISTING_WAIT_MS);
                    // While a listing runs, or once this wait is over without one being due, only a change wakes.
                    (None, r.since.filter(|t| !r.running && t.elapsed() < wait).map(|t| t + wait))
                }
            };
            if let Some(n) = start {
                let answer = list_heads(&*self.store).await.map(Arc::new).map_err(|e| {
                    self.failed.fetch_add(1, Ordering::Relaxed);
                    error!(error = %e, "the heads could not be listed: every pool waiting for them keeps what it holds");
                    e.to_string()
                });
                let mut r = self.round.lock();
                r.running = false;
                r.done = Some((n, answer));
                drop(r);
                self.changed.notify_waiters();
                continue;
            }
            match deadline {
                Some(at) => {
                    tokio::select! {
                        _ = changed => {}
                        _ = tokio::time::sleep_until(at) => {}
                    }
                }
                None => changed.await,
            }
        }
    }
}

/// One pool's handle on the run's register: its `h/` listing is the round's, everything else is the store's.
pub(super) struct PoolRegister {
    register: Arc<Register>,
    pool: String,
    /// The pool's turn to work, given up while it waits for a listing.
    turn: Mutex<Option<OwnedSemaphorePermit>>,
}

impl PoolRegister {
    pub(super) async fn take_turn(&self) -> Result<()> {
        let permit = Arc::clone(&self.register.turns).acquire_owned().await.map_err(|e| Failure::Refused(format!("the run takes no more turns: {e}")))?;
        *self.turn.lock() = Some(permit);
        Ok(())
    }
}

impl Drop for PoolRegister {
    fn drop(&mut self) {
        self.register.round.lock().live -= 1;
        self.register.changed.notify_waiters();
    }
}

#[async_trait]
impl MetaStore for PoolRegister {
    async fn create(&self, key: &str, value: Bytes) -> Result<Created> {
        self.register.store.create(key, value).await
    }
    async fn put_if(&self, key: &str, etag: &str, value: Bytes) -> Result<Cas> {
        self.register.store.put_if(key, etag, value).await
    }
    async fn delete_if(&self, key: &str, etag: &str) -> Result<bool> {
        self.register.store.delete_if(key, etag).await
    }
    async fn get(&self, key: &str) -> Result<Option<Versioned>> {
        self.register.store.get(key).await
    }
    async fn list(&self, prefix: &str) -> Result<Vec<String>> {
        if prefix.strip_prefix("exports/").and_then(|p| p.strip_suffix("/h")) != Some(self.pool.as_str()) {
            return self.register.store.list(prefix).await;
        }
        drop(self.turn.lock().take());
        let answer = self.register.listing().await;
        self.take_turn().await?;
        Ok(answer?.get(&self.pool).cloned().unwrap_or_default())
    }
    fn backend(&self) -> &'static str {
        self.register.store.backend()
    }
    fn max_value_bytes(&self) -> usize {
        self.register.store.max_value_bytes()
    }
    async fn before_grant(&self) -> Result<()> {
        self.register.store.before_grant().await
    }
    async fn pairing(&self) -> Option<PairVerdict> {
        self.register.store.pairing().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metastore::test_utils::MemMetaStore;

    const HEADS: &str = "exports/p/h";

    /// A pool's second listing sees a head created after its first: an older listing never answers. Red under `mut_gc_listing_reused`.
    #[tokio::test]
    async fn a_pool_is_answered_only_by_a_listing_begun_after_it_asked() {
        let store = Arc::new(MemMetaStore::default());
        let register = Register::new(store.clone());
        let pool = register.join("p");
        pool.take_turn().await.unwrap();
        assert!(pool.list(HEADS).await.unwrap().is_empty());
        store.create("exports/p/h/00ff/born", Bytes::from_static(b"x")).await.unwrap();
        assert_eq!(pool.list(HEADS).await.unwrap(), ["exports/p/h/00ff/born"]);
    }

    /// A pool that works for long does not hold the others' listing for ever. Red under `mut_gc_listing_waits_for_every_pool`.
    #[tokio::test(start_paused = true)]
    async fn a_waiting_pool_is_listed_for_after_the_bound() {
        let register = Register::new(Arc::new(MemMetaStore::default()));
        let (pool, _working) = (register.join("p"), register.join("q"));
        pool.take_turn().await.unwrap();
        let began = Instant::now();
        tokio::time::timeout(Duration::from_secs(3600), pool.list(HEADS)).await.expect("listed").unwrap();
        assert_eq!(began.elapsed(), Duration::from_millis(gc_scan::LISTING_WAIT_MS));
    }
}
