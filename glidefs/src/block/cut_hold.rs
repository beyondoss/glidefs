//! The export's `flush_lock` and the hold minted from it: the executable half of `glidefs_kernels::cut_hold` (the Verus model of cuts of one
//! export). Tokio-backed, so it lives here: a kernel crate depends on no runtime.

use std::marker::PhantomData;

/// An export's `flush_lock`: the only thing that makes a [`CutGuard`], so the only thing a [`CutHold`] can come from.
///
/// A flush holds it across its uploads, which on a slow link takes minutes, and an attach needs it for a moment. So an attach that waits says so
/// ([`Self::lock_for_attach`]) and a flush stops uploading for it ([`Self::attach_waits`]).
pub struct CutLock {
    lock: tokio::sync::Mutex<()>,
    attaches_waiting: tokio::sync::watch::Sender<usize>,
}

/// An attach that waits for the lock, until it has it or gives up.
struct Waiting<'a>(&'a tokio::sync::watch::Sender<usize>);

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.send_modify(|n| *n -= 1);
    }
}

/// The held lock: made only by [`CutLock::lock`] / [`CutLock::try_lock`], released when dropped.
pub struct CutGuard<'g>(#[allow(dead_code)] tokio::sync::MutexGuard<'g, ()>);

impl CutLock {
    /// A new lock. It stays `pub` because it is called across crates and no visibility reaches both: production builds exactly one per export
    /// (`WriteCache::open`, `open_fresh_active`: `init.rs`, the `flush_lock` field), and the other callers are the mutants
    /// (`mut_hop_cut_unlocked`, `mut_owner_check_outside_lock`) and tests/benches of `glidefs` (a separate crate: `cfg(test)` of
    /// `kernels` does not reach them). A fresh lock cannot make a hold of an export's lock, only of its own, so a hold from `new()` guards nothing else.
    pub fn new() -> CutLock {
        CutLock { lock: tokio::sync::Mutex::new(()), attaches_waiting: tokio::sync::watch::Sender::new(0) }
    }
    pub async fn lock(&self) -> CutGuard<'_> {
        CutGuard(self.lock.lock().await)
    }
    /// The lock for an attach: a flush that holds it gives up its uploads.
    pub async fn lock_for_attach(&self) -> CutGuard<'_> {
        self.attaches_waiting.send_modify(|n| *n += 1);
        let _waiting = Waiting(&self.attaches_waiting);
        self.lock().await
    }
    /// Resolves once an attach waits for the lock.
    pub async fn attach_waits(&self) {
        // Mutant `mut_attach_waits_for_upload`: nobody hears of it.
        if cfg!(feature = "mut_attach_waits_for_upload") {
            return std::future::pending().await;
        }
        self.attaches_waiting.subscribe().wait_for(|n| *n > 0).await.expect("the sender lives in this lock, so the channel is open");
    }
    pub fn try_lock(&self) -> Result<CutGuard<'_>, tokio::sync::TryLockError> {
        self.lock.try_lock().map(CutGuard)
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
    issued: Option<std::time::Instant>,
}

impl CutHold<'_> {
    /// Bind the sender's original start to the same hold that travels to
    /// every owned snapshot write, including retries inside the store.
    pub(crate) fn for_cut(mut self, issued: Option<std::time::Instant>) -> Self {
        self.issued = issued;
        self
    }

    pub(crate) fn may_write(&self) -> bool {
        use glidefs_kernels::snapshot_owner::{cut_may_write, OWNED_CUT_REQUEST_BOUND_SECS};
        self.issued.is_none_or(|start| cut_may_write(start.elapsed().as_secs(), OWNED_CUT_REQUEST_BOUND_SECS))
    }
}

impl CutGuard<'_> {
    /// The one mint: the hold borrows this guard, so it cannot outlive the lock. glidefs's `cut_hold_structure` test pins every call to a place
    /// that has just taken the lock.
    pub fn hold(&self) -> CutHold<'_> {
        CutHold { held: PhantomData, issued: None }
    }
}
