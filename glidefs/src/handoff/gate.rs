//! The handler's write gate through a graceful handoff: every state change is the proven kernel's (`glidefs_kernels::handoff_phase`), this file
//! only holds the state in one atomic word and runs the kernel's answer as a compare-and-swap, so concurrent writers and the freeze never
//! interleave inside a decision.
//!
//! The word packs the kernel's [`Gate`]: the phase in the top two bits, the in-flight count in the low 62. A write takes [`WriteGate::enter`]
//! and holds the returned [`WriteGuard`] until it completes (or is cancelled and dropped); `freeze_all` takes [`WriteGate::freeze`] and then
//! [`WriteGate::cut`] on every handler, and sends `PREDS_DEAD` only when every cut answered.

use glidefs_kernels::handoff_phase::{self as kernel, CommitGoAhead, Gate, Phase, WritesEnded};
use std::sync::atomic::{AtomicU64, Ordering, fence};

const PHASE_SHIFT: u32 = 62;
const COUNT_MASK: u64 = (1 << PHASE_SHIFT) - 1;

fn decode(word: u64) -> Gate {
    let phase = match word >> PHASE_SHIFT {
        0 => Phase::Serving,
        1 => Phase::Frozen,
        2 => Phase::Cut,
        _ => Phase::Closed,
    };
    Gate { phase, inflight: word & COUNT_MASK }
}

/// The packed word of `g`, or `None` when its count does not fit the 62 bits (it never does: that many writes in flight at once is not a state
/// the process can reach).
fn encode(g: Gate) -> Option<u64> {
    if g.inflight > COUNT_MASK {
        return None;
    }
    let phase = match g.phase {
        Phase::Serving => 0u64,
        Phase::Frozen => 1,
        Phase::Cut => 2,
        Phase::Closed => 3,
    };
    Some((phase << PHASE_SHIFT) | g.inflight)
}

/// One handler's gate.
#[derive(Debug)]
pub struct WriteGate {
    word: AtomicU64,
    /// The kernel's entry rule: a write's (`handoff_phase::enter`) or a flush's (`handoff_phase::flush_enter`).
    enter_rule: fn(Gate) -> Option<Gate>,
    /// Woken when the gate reopens, so a write held at a frozen gate runs again.
    reopened: tokio::sync::Notify,
}

impl Default for WriteGate {
    /// A write gate, serving.
    fn default() -> Self {
        Self { word: AtomicU64::new(0), enter_rule: kernel::enter, reopened: tokio::sync::Notify::new() }
    }
}

/// A write the gate admitted, counted in flight until this drops.
#[derive(Debug)]
#[must_use = "a dropped guard ends the write's time in flight"]
pub struct WriteGuard<'g> {
    gate: &'g WriteGate,
}

impl Drop for WriteGuard<'_> {
    fn drop(&mut self) {
        self.gate.apply(|g| Some(kernel::exit(g)));
    }
}

/// Why [`WriteGate::enter`] refused: the gate is frozen or cut for a handoff.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Refused;

impl WriteGate {
    /// A cache's flush gate (every path that PUTs to the store enters it), serving.
    pub fn flush() -> Self {
        Self { enter_rule: kernel::flush_enter, ..Self::default() }
    }

    /// Run `f` (a kernel step) on the current gate until its answer swaps in; returns the gate `f` saw and its answer, or `None` when `f` refused.
    fn apply(&self, f: impl Fn(Gate) -> Option<Gate>) -> Option<(Gate, Gate)> {
        let mut cur = self.word.load(Ordering::Acquire);
        loop {
            let before = decode(cur);
            let after = f(before)?;
            let next = encode(after)?;
            if next == cur {
                return Some((before, after));
            }
            match self.word.compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => return Some((before, after)),
                Err(seen) => cur = seen,
            }
        }
    }

    /// A write's entry: the kernel's `enter`. `Err` when the gate does not admit writes.
    pub fn enter(&self) -> Result<WriteGuard<'_>, Refused> {
        self.apply(self.enter_rule).map(|_| WriteGuard { gate: self }).ok_or(Refused)
    }

    /// A write's entry that waits at a frozen or cut gate: held, not failed, so the guest's request is neither lost nor errored. It runs when
    /// the gate reopens (`unfreeze`), or is cancelled when the process hands the device over (the kernel requeues it for the successor).
    pub async fn admit(&self) -> WriteGuard<'_> {
        loop {
            let reopened = self.reopened.notified();
            tokio::pin!(reopened);
            // Registered before the check, so a reopen between the check and the await is not missed.
            reopened.as_mut().enable();
            if let Ok(guard) = self.enter() {
                return guard;
            }
            reopened.await;
        }
    }

    /// Waits until the gate admits a write (without counting one): the zero-copy entries' hold, see [`Self::admits`].
    pub async fn wait_admits(&self) {
        loop {
            let reopened = self.reopened.notified();
            tokio::pin!(reopened);
            reopened.as_mut().enable();
            if self.admits() {
                return;
            }
            reopened.await;
        }
    }

    /// Whether the gate admits a write now, without counting one: for the zero-copy entries, whose in-flight window the data file's rotation gate
    /// counts (the caller holds it when it asks).
    pub fn admits(&self) -> bool {
        // Orders the caller's hold of the rotation gate before this load, as the fence in `freeze` and `close` orders their store before the
        // closer reads that gate: one of the two sides sees the other (AcqRel alone allows neither to on aarch64).
        fence(Ordering::SeqCst);
        (self.enter_rule)(decode(self.word.load(Ordering::Acquire))).is_some()
    }

    /// `freeze_all`: a serving gate becomes frozen (a frozen or cut one stays).
    pub fn freeze(&self) {
        self.apply(|g| Some(kernel::freeze(g)));
        fence(Ordering::SeqCst); // see `admits`
    }

    /// `freeze_all`'s drain: `true` when the gate is cut (it was frozen with nothing in flight, or already cut). `zc_busy` is whether a
    /// zero-copy write is in flight, which the rotation gate counts instead of this gate (see `BlockHandler::cut_for_handoff`).
    pub fn cut(&self, zc_busy: bool) -> bool {
        // The kernel sees the zero-copy write as one more in flight; a cut answer means both counts were zero, so the stored count stays zero.
        self.apply(|g| kernel::cut(Gate { inflight: g.inflight + u64::from(zc_busy), ..g }).map(|c| Gate { inflight: g.inflight, ..c })).is_some()
    }

    /// `unfreeze_all`: back to serving, unless the gate is cut and the successor may be replaying.
    pub fn unfreeze(&self, successor_quiet: bool) {
        self.apply(|g| Some(kernel::unfreeze(g, successor_quiet)));
        self.reopened.notify_waiters();
    }

    /// The successor's gate once its devices are recovered: held until the predecessor's COMMIT (`handoff_phase::succ_hold`).
    pub fn hold(&self) {
        self.apply(|g| Some(kernel::succ_hold(g)));
    }

    /// The successor's gate after the wait for COMMIT: opens only with the go-ahead the wait's verdict minted (`handoff_phase::succ_open`); with
    /// none it stays held.
    pub fn release(&self, go: Option<&CommitGoAhead>) {
        self.apply(|g| Some(kernel::succ_open(g, go)));
        self.reopened.notify_waiters();
    }

    /// A teardown: no write is admitted from now on, whatever a handoff does later (`handoff_phase::close`).
    pub fn close(&self) {
        self.apply(|g| Some(kernel::close(g)));
        fence(Ordering::SeqCst); // see `admits`
    }

    /// The proof that a closed gate has no write left running (`handoff_phase::writes_ended`), `zc_busy` as for [`Self::cut`].
    pub fn writes_ended(&self, zc_busy: bool) -> Option<WritesEnded> {
        let g = decode(self.word.load(Ordering::Acquire));
        kernel::writes_ended(Gate { inflight: g.inflight + u64::from(zc_busy), ..g })
    }

    pub fn phase(&self) -> Phase {
        decode(self.word.load(Ordering::Acquire)).phase
    }

    pub fn inflight(&self) -> u64 {
        decode(self.word.load(Ordering::Acquire)).inflight
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `handoff_phase::thm_no_write_is_admitted_after_the_writes_ended`: a gate a teardown closed stays closed under an aborted handoff's unfreeze,
    /// and its proof waits for the write admitted before. Red under `mut_closed_gate_reopens`.
    #[test]
    fn a_closed_gate_is_never_reopened() {
        let gate = WriteGate::default();
        let running = gate.enter().unwrap();
        gate.close();
        assert!(gate.writes_ended(false).is_none() || cfg!(feature = "mut_writes_ended_ignores_inflight"));
        drop(running);
        assert!(gate.writes_ended(true).is_none() || cfg!(feature = "mut_writes_ended_ignores_inflight"), "a zero-copy write counts");
        gate.freeze();
        gate.unfreeze(true);
        assert!(gate.enter().is_err(), "reopened");
        assert!(gate.writes_ended(false).is_some());
    }

    /// `handoff_phase::thm_one_writer_through_a_handoff`: a frozen gate refuses a new write; one admitted before the freeze keeps the gate from
    /// cutting until it drops; the cut gate refuses.
    #[test]
    fn a_frozen_gate_refuses_and_cuts_after_the_admitted_write_completes() {
        let gate = WriteGate::default();
        let guard = gate.enter().expect("a serving gate admits");
        gate.freeze();
        assert_eq!(gate.phase(), Phase::Frozen);
        assert!(gate.enter().is_err(), "a frozen gate admits no write");
        assert!(!gate.cut(false), "a write is in flight");
        drop(guard);
        assert!(gate.cut(false), "nothing in flight");
        assert_eq!(gate.phase(), Phase::Cut);
        assert!(gate.enter().is_err(), "a cut gate admits no write");
    }

    /// `handoff_phase::unfreeze` (and its liveness partner): a frozen gate serves again; a cut gate only once the successor is quiet.
    #[test]
    fn a_cut_gate_serves_again_only_once_the_successor_is_quiet() {
        let gate = WriteGate::default();
        gate.freeze();
        gate.unfreeze(false);
        assert!(gate.enter().is_ok(), "a frozen gate serves again whatever the successor");
        let gate = WriteGate::default();
        gate.freeze();
        assert!(gate.cut(false));
        gate.unfreeze(false);
        assert!(gate.enter().is_err(), "a cut gate whose successor may replay stays cut");
        gate.unfreeze(true);
        assert!(gate.enter().is_ok());
    }

    /// `handoff_phase::thm_a_successor_acknowledges_no_write_before_the_predecessor_commits`: a held gate admits no write, a release without
    /// COMMIT leaves it held, and a release with COMMIT admits (`lemma_a_commit_opens_the_held_gate`).
    #[test]
    fn a_held_gate_admits_only_after_the_commit() {
        let gate = WriteGate::default();
        gate.hold();
        assert!(gate.enter().is_err(), "a held gate admits no write");
        gate.release(kernel::serve_token(kernel::commit_wait(false)).as_ref());
        assert!(gate.enter().is_err(), "no COMMIT: no go-ahead, still held");
        let go = kernel::serve_token(kernel::commit_wait(true)).expect("COMMIT arrived");
        gate.release(Some(&go));
        assert!(gate.enter().is_ok(), "COMMIT: the gate admits");
    }

    /// `handoff_phase::lemma_serving_admits`: a serving gate admits, counts, and releases on drop.
    #[test]
    fn a_serving_gate_admits_and_counts() {
        let gate = WriteGate::default();
        let a = gate.enter().unwrap();
        let b = gate.enter().unwrap();
        assert_eq!(gate.inflight(), 2);
        drop(a);
        drop(b);
        assert_eq!(gate.inflight(), 0);
    }

    /// A write held at a frozen gate runs once the gate reopens, and does not run while the gate stays cut.
    #[tokio::test]
    async fn a_held_write_runs_when_the_gate_reopens() {
        let gate = std::sync::Arc::new(WriteGate::default());
        gate.freeze();
        let g2 = std::sync::Arc::clone(&gate);
        let held = tokio::spawn(async move {
            let _w = g2.admit().await;
        });
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        assert!(!held.is_finished(), "a frozen gate holds the write");
        gate.unfreeze(true);
        tokio::time::timeout(std::time::Duration::from_secs(5), held).await.expect("reopened").unwrap();
    }

    /// `handoff_phase::flush_enter`: a flush gate admits while serving, and a frozen or cut one admits none.
    #[test]
    fn a_frozen_flush_gate_admits_no_flush() {
        let gate = WriteGate::flush();
        let g = gate.enter().expect("a serving flush gate admits");
        gate.freeze();
        assert!(gate.enter().is_err());
        assert!(!gate.cut(false), "a flush is in flight");
        drop(g);
        assert!(gate.cut(false));
        assert!(gate.enter().is_err());
    }

    /// A zero-copy write in flight keeps a frozen gate from cutting.
    #[test]
    fn a_zero_copy_write_in_flight_blocks_the_cut() {
        let gate = WriteGate::default();
        gate.freeze();
        assert!(!gate.cut(true));
        assert!(gate.cut(false));
    }
}
