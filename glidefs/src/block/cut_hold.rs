//! The export's `flush_lock` and the hold minted from it: the executable half of `glidefs_kernels::cut_hold` (the Verus model of cuts of one
//! export). Tokio-backed, so it lives here: a kernel crate depends on no runtime.

use std::marker::PhantomData;

/// An export's `flush_lock`: the only thing that makes a [`CutGuard`], so the only thing a [`CutHold`] can come from.
pub struct CutLock(tokio::sync::Mutex<()>);

/// The held lock: made only by [`CutLock::lock`] / [`CutLock::try_lock`], released when dropped.
pub struct CutGuard<'g>(#[allow(dead_code)] tokio::sync::MutexGuard<'g, ()>);

impl CutLock {
    /// A new lock. It stays `pub` because it is called across crates and no visibility reaches both: production builds exactly one per export
    /// (`WriteCache::open`, `open_fresh_active`: `init.rs`, the `flush_lock` field), and the other callers are the mutants
    /// (`mut_hop_cut_unlocked`, `mut_owner_check_outside_lock`) and tests/benches of `glidefs` (a separate crate: `cfg(test)` of
    /// `kernels` does not reach them). A fresh lock cannot make a hold of an export's lock, only of its own, so a hold from `new()` guards nothing else.
    pub fn new() -> CutLock {
        CutLock(tokio::sync::Mutex::new(()))
    }
    pub async fn lock(&self) -> CutGuard<'_> {
        CutGuard(self.0.lock().await)
    }
    pub fn try_lock(&self) -> Result<CutGuard<'_>, tokio::sync::TryLockError> {
        self.0.try_lock().map(CutGuard)
    }
}

impl Default for CutLock {
    fn default() -> Self {
        CutLock::new()
    }
}

/// Proof that the holder holds an export's `flush_lock`: made only from a [`CutGuard`] (itself made only by the lock), and valid for as long as
/// the guard is borrowed. Every step of an owned cut takes `&CutHold`.
pub struct CutHold<'g> {
    held: PhantomData<&'g ()>,
}

impl CutGuard<'_> {
    /// The one mint: the hold borrows this guard, so it cannot outlive the lock. glidefs's `cut_hold_structure` test pins every call to a place
    /// that has just taken the lock.
    pub fn hold(&self) -> CutHold<'_> {
        CutHold { held: PhantomData }
    }
}
