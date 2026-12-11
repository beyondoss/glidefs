//! A bounded, time-limited cache of small store reads whose answer is stable by policy (a base's image-index entry, a base's boot-set sidecar).
//!
//! Each fork of a base reads the same two objects; at fleet create rates that is thousands of identical GETs a second against one key
//! prefix. An entry is served for `ttl` after it was fetched, then read again. Only a read that succeeded is stored (a failed read is never
//! cached), and the cache holds at most `max` entries: when full it drops the expired ones and, if none were, stores nothing (the caller just
//! reads the store), so memory is bounded and the cache never evicts a fresh entry for another.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

pub struct TtlCache<V> {
    ttl: Duration,
    max: usize,
    map: parking_lot::Mutex<HashMap<String, (Instant, V)>>,
    lookups: AtomicU64,
    hits: AtomicU64,
}

impl<V: Clone> TtlCache<V> {
    pub fn new(ttl: Duration, max: usize) -> Self {
        Self { ttl, max, map: parking_lot::Mutex::new(HashMap::new()), lookups: AtomicU64::new(0), hits: AtomicU64::new(0) }
    }

    /// The entry fetched under `key` less than `ttl` ago.
    pub fn get(&self, key: &str) -> Option<V> {
        self.lookups.fetch_add(1, Ordering::Relaxed);
        let hit = self.map.lock().get(key).filter(|(at, _)| at.elapsed() < self.ttl).map(|(_, v)| v.clone());
        if hit.is_some() {
            self.hits.fetch_add(1, Ordering::Relaxed);
        }
        hit
    }

    /// Remember what the store just returned for `key`. Dropped (not cached) when the cache is full of fresh entries.
    pub fn keep(&self, key: String, value: V) {
        let mut map = self.map.lock();
        if map.len() >= self.max && !map.contains_key(&key) {
            let ttl = self.ttl;
            map.retain(|_, (at, _)| at.elapsed() < ttl);
            if map.len() >= self.max {
                return;
            }
        }
        map.insert(key, (Instant::now(), value));
    }

    /// Reads that asked the cache (`get` calls), and those it answered.
    pub fn lookups(&self) -> u64 {
        self.lookups.load(Ordering::Relaxed)
    }
    pub fn hits(&self) -> u64 {
        self.hits.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serves_a_fresh_entry_and_forgets_an_expired_one() {
        let c = TtlCache::new(Duration::from_secs(3600), 4);
        assert_eq!(c.get("a"), None);
        c.keep("a".into(), 1);
        assert_eq!(c.get("a"), Some(1));
        assert_eq!((c.lookups(), c.hits()), (2, 1));
        let expired = TtlCache::new(Duration::ZERO, 4);
        expired.keep("a".into(), 1);
        assert_eq!(expired.get("a"), None, "an entry older than the ttl is read again");
    }

    #[test]
    fn a_full_cache_of_fresh_entries_stores_nothing_more() {
        let c = TtlCache::new(Duration::from_secs(3600), 2);
        c.keep("a".into(), 1);
        c.keep("b".into(), 2);
        c.keep("c".into(), 3);
        assert_eq!((c.get("a"), c.get("b"), c.get("c")), (Some(1), Some(2), None), "the bound holds and no fresh entry is evicted");
        c.keep("a".into(), 9);
        assert_eq!(c.get("a"), Some(9), "a key already held is replaced");
    }

    #[test]
    fn a_full_cache_drops_its_expired_entries_to_make_room() {
        let c = TtlCache::new(Duration::ZERO, 1);
        c.keep("a".into(), 1);
        c.keep("b".into(), 2);
        assert_eq!(c.map.lock().len(), 1);
    }
}
