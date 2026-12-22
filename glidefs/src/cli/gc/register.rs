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
//! A pool keeps what it listed while it waits, so the run has a budget of listed keys, `HELD_KEYS_BUDGET`: pools start only under it
//! (`gc_scan::admits`) and a started one charges it as it lists, stopping at it (`gc_scan::may_hold`). One pool at a time may pass it, so a pool
//! larger than the budget is still collected; a paused pool is not waited for by a listing. So a run holds at most the budget and one pool.
//! `CONCURRENT_POOLS` of the started ones work at a time. A listing waits for the pools the run still has room to start. Past the budget a run
//! makes its listings once per batch that fits, so their number grows with keys / budget, never with the number of pools alone.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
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
pub(super) const CONCURRENT_POOLS: usize = 16;

/// Listed keys the pools of a run may hold (`gc_scan::admits` starts a pool, `gc_scan::may_hold` lets a started one list on). A `p/` key costs a
/// candidate, its listing entry and its name in the pass's sets, about 500 bytes (estimated, not measured), so this is about 250 MB. One pool at a
/// time may pass it: the one too large for it.
const HELD_KEYS_BUDGET: usize = 500_000;

/// Keys a pool lists between two charges.
pub(super) const HOLD_EVERY: usize = 1000;

/// What a started pool is charged on top of what it lists. It covers its pass state, and it caps a batch at 1000 pools: a pool answered by a
/// listing waits for a turn to read its roots, and holds claims under a lease (`LEASE_TTL_MS`) meanwhile.
pub(super) const POOL_KEYS: usize = 500;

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
    /// Pools that have started and not finished, those not started yet, and the keys the started ones hold.
    live: usize,
    pending: usize,
    held: usize,
    /// Started pools that stopped listing for want of room: no listing waits for them.
    paused: usize,
    /// The one pool let past the budget.
    over: Option<String>,
    #[cfg(test)]
    peak: usize,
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
    /// Pools start one at a time, in turn: the one at the door waits for room.
    door: tokio::sync::Mutex<()>,
    room: Notify,
    budget: usize,
    turns: Arc<Semaphore>,
    failed: AtomicUsize,
}

impl Register {
    pub(super) fn new(store: Arc<dyn MetaStore>) -> Arc<Self> {
        #[cfg(test)]
        let budget = tests::BUDGET.get();
        #[cfg(not(test))]
        let budget = HELD_KEYS_BUDGET;
        Self::with_budget(store, budget)
    }

    fn with_budget(store: Arc<dyn MetaStore>, budget: usize) -> Arc<Self> {
        Arc::new(Self {
            store,
            round: Mutex::default(),
            changed: Notify::new(),
            door: tokio::sync::Mutex::new(()),
            room: Notify::new(),
            budget,
            turns: Arc::new(Semaphore::new(CONCURRENT_POOLS)),
            failed: AtomicUsize::new(0),
        })
    }

    /// The store as `pool`'s content store sees it. Every pool of a run joins before any of them works, starts at its first
    /// `take_turn`, and leaves when this is dropped.
    pub(super) fn join(self: &Arc<Self>, pool: &str) -> Arc<PoolRegister> {
        self.round.lock().pending += 1;
        Arc::new(PoolRegister {
            register: Arc::clone(self),
            pool: pool.to_string(),
            turn: Mutex::new(None),
            started: AtomicBool::new(false),
            paused: AtomicBool::new(false),
            held: AtomicUsize::new(0),
        })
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
                let admitting = r.pending > 0 && gc_scan::admits(r.held, self.budget);
                if !r.running && gc_scan::listing_due(r.live - r.paused, r.waiting, waited, admitting) {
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
    started: AtomicBool,
    /// Counted in `Round::paused`: a pool dropped while it waits for room leaves that count too.
    paused: AtomicBool,
    /// The keys this pool is charged.
    held: AtomicUsize,
}

impl PoolRegister {
    /// Wait for a turn to work. The first one starts the pool, once the run has room for what it will list.
    pub(super) async fn take_turn(&self) -> Result<()> {
        let permit = if self.started.load(Ordering::Acquire) { self.permit().await? } else { self.start().await? };
        *self.turn.lock() = Some(permit);
        Ok(())
    }

    async fn permit(&self) -> Result<OwnedSemaphorePermit> {
        Arc::clone(&self.register.turns).acquire_owned().await.map_err(|e| Failure::Refused(format!("the run takes no more turns: {e}")))
    }

    async fn start(&self) -> Result<OwnedSemaphorePermit> {
        let register = &*self.register;
        let _door = register.door.lock().await;
        loop {
            let room = register.room.notified();
            tokio::pin!(room);
            room.as_mut().enable();
            if !gc_scan::admits(register.round.lock().held, register.budget) {
                room.await;
                continue;
            }
            // Asked for only with room, so a pool that waits for room holds no turn a started one needs.
            let permit = self.permit().await?;
            let mut r = register.round.lock();
            if gc_scan::admits(r.held, register.budget) {
                r.pending -= 1;
                r.live += 1;
                r.held += POOL_KEYS;
                self.held.store(POOL_KEYS, Ordering::Relaxed);
                self.started.store(true, Ordering::Release);
                drop(r);
                register.changed.notify_waiters();
                return Ok(permit);
            }
        }
    }

    /// The pool holds `keys` listed keys (the most it has held counts). Past the budget it waits here, its turn given up, until there is room
    /// or it is the pool let past.
    pub(super) async fn hold(&self, keys: usize) -> Result<()> {
        let register = &*self.register;
        let charge = keys.saturating_add(POOL_KEYS);
        let mut waited = false;
        loop {
            let room = register.room.notified();
            tokio::pin!(room);
            room.as_mut().enable();
            {
                let mut r = register.round.lock();
                let more = charge.saturating_sub(self.held.load(Ordering::Relaxed));
                let is_over = r.over.as_deref() == Some(self.pool.as_str());
                if more == 0 || gc_scan::may_hold(r.held, register.budget, is_over, r.over.is_none()) {
                    if more > 0 {
                        if !gc_scan::admits(r.held + more, register.budget) && r.over.is_none() {
                            r.over = Some(self.pool.clone());
                        }
                        r.held += more;
                        self.held.store(charge, Ordering::Relaxed);
                        #[cfg(test)]
                        {
                            r.peak = r.peak.max(r.held);
                        }
                    }
                    r.paused -= usize::from(self.paused.swap(false, Ordering::Relaxed));
                    break;
                }
                // Both change under the round's lock.
                if !self.paused.swap(true, Ordering::Relaxed) {
                    waited = true;
                    r.paused += 1;
                }
            }
            drop(self.turn.lock().take());
            register.changed.notify_waiters();
            room.await;
        }
        register.changed.notify_waiters();
        if waited {
            self.take_turn().await?;
        }
        Ok(())
    }
}

impl Drop for PoolRegister {
    fn drop(&mut self) {
        let mut r = self.register.round.lock();
        if *self.started.get_mut() {
            // Mutation `mut_gc_dropped_pool_stays_paused`: a pool dropped while it waits stays counted as paused, so `live - paused` underflows.
            if !cfg!(feature = "mut_gc_dropped_pool_stays_paused") {
                r.paused -= usize::from(*self.paused.get_mut());
            }
            r.live -= 1;
            r.held -= *self.held.get_mut();
            r.over.take_if(|over| *over == self.pool);
        } else {
            r.pending -= 1;
        }
        drop(r);
        self.register.room.notify_waiters();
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
pub(super) mod tests {
    use super::*;
    use crate::metastore::test_utils::MemMetaStore;

    thread_local! {
        /// The budget of the registers a test's run makes (a tokio test runs on its own thread).
        pub(in crate::cli::gc) static BUDGET: std::cell::Cell<usize> = const { std::cell::Cell::new(super::HELD_KEYS_BUDGET) };
    }

    const HEADS: &str = "exports/p/h";

    /// One pool alone lists past the budget; the others stop, are not waited for, and go on when it ends. Red under
    /// `mut_gc_listing_grows_without_bound`.
    #[tokio::test(start_paused = true)]
    async fn a_run_holds_no_more_keys_than_its_budget_and_one_pool() {
        let register = Register::with_budget(Arc::new(MemMetaStore::default()), 1_000);
        let (large, other) = (register.join("p"), register.join("q"));
        large.take_turn().await.unwrap();
        other.take_turn().await.unwrap();
        large.hold(5_000).await.unwrap();
        {
            let mut more = std::pin::pin!(other.hold(500));
            assert!(tokio::time::timeout(Duration::from_secs(1), &mut more).await.is_err(), "no room");
            let began = Instant::now();
            large.list(HEADS).await.unwrap();
            assert_eq!(began.elapsed(), Duration::ZERO, "a paused pool is not waited for");
            drop(large);
            more.await.unwrap();
        }
        assert_eq!(register.round.lock().peak, 5_000 + 2 * POOL_KEYS);
    }

    /// A pool dropped while it waits for room (an abandoned run) leaves every count: a listing is still answered. Red under
    /// `mut_gc_dropped_pool_stays_paused`.
    #[tokio::test(start_paused = true)]
    async fn a_pool_dropped_while_it_waits_for_room_is_counted_no_more() {
        let register = Register::with_budget(Arc::new(MemMetaStore::default()), 1_000);
        let (large, other) = (register.join("p"), register.join("q"));
        large.take_turn().await.unwrap();
        other.take_turn().await.unwrap();
        large.hold(5_000).await.unwrap();
        assert!(tokio::time::timeout(Duration::from_secs(1), other.hold(500)).await.is_err(), "no room");
        drop(other);
        assert_eq!(register.round.lock().paused, 0);
        large.list(HEADS).await.unwrap();
    }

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

    /// A pool that would take the run past its budget of keys does not start until one ends, and the listing does not wait for it. Red under
    /// `mut_gc_pools_admitted_without_bound`.
    #[tokio::test(start_paused = true)]
    async fn no_pool_starts_while_the_run_holds_its_budget_of_keys() {
        let register = Register::with_budget(Arc::new(MemMetaStore::default()), 1_000);
        let (first, second) = (register.join("p"), register.join("q"));
        first.take_turn().await.unwrap();
        first.hold(1_000).await.unwrap();
        assert!(tokio::time::timeout(Duration::from_secs(1), second.take_turn()).await.is_err(), "no room");
        let began = Instant::now();
        first.list(HEADS).await.unwrap();
        assert_eq!(began.elapsed(), Duration::ZERO, "the pool that cannot start is not waited for");
        drop(first);
        second.take_turn().await.unwrap();
    }
}
