//! The predecessor's write gate through a graceful handoff, as pure functions proven with Verus. Each export's `BlockHandler` holds one
//! [`Gate`] (`phase`, `inflight`); every write entry (`write`, `trim`, `write_zeroes`, the zero-copy `pre_write`) takes [`enter`] before it
//! touches the cache and [`exit`] when it completes; `freeze_all` takes [`freeze`] on every handler and then [`cut`] on every handler, and
//! the predecessor sends `PREDS_DEAD` (the successor then replays the WAL tail) only when every `cut` answered `Some`.
//!
//! * [`admit_spec`]: only `Serving` admits a write. `Frozen` (the freeze began) and `Cut` (the freeze finished and nothing is in flight)
//!   refuse it.
//! * [`cut`] moves `Frozen` to `Cut` only with `inflight == 0`: the writes admitted before the freeze have completed (or were cancelled and
//!   dropped their guard) before the successor may replay.
//! * [`unfreeze`] (a handoff that failed, the predecessor serving again): `Frozen` goes back to `Serving`; `Cut` goes back only when the
//!   successor is quiet (`PREDS_DEAD` not sent, or the successor killed and reaped), since once told it may be replaying.
//!
//! * [`thm_one_writer_through_a_handoff`]: in every reachable state of [`World`] (every interleaving of the events of [`WEvent`], no bound),
//!   a successor that has started replaying means the predecessor admits no write and has none in flight.
//! * [`lemma_a_frozen_gate_reaches_cut`], [`lemma_a_quiet_successor_lets_the_cut_gate_serve`], [`lemma_serving_admits`]: the liveness partners of
//!   the three refusals. Axiom (environment, named): every admitted write completes, and a successor that died is eventually reaped.
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red, and the glidefs `handoff::gate` test fails):
//! `mut_w2_today` (a frozen or cut gate admits writes: the handler's freeze does not gate), `mut_w2_cut_ignores_inflight` (a cut with writes in
//! flight), `mut_w2_revive_while_successor_lives` (a cut gate serves again while the successor may be replaying),
//! `mut_w2_serving_refuses` (liveness: a serving gate refuses), `mut_w2_frozen_never_cuts` (liveness: an idle frozen gate never cuts).

use vstd::prelude::*;

verus! {

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    /// No handoff past the freeze: writes are admitted.
    Serving,
    /// The freeze began: no new write is admitted; admitted ones may still be in flight.
    Frozen,
    /// Frozen and nothing in flight: the successor may replay.
    Cut,
}

/// One handler's gate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Gate {
    pub phase: Phase,
    /// Writes admitted by [`enter`] and not yet [`exit`]ed.
    pub inflight: u64,
}

/// Whether a gate in `p` admits a write.
#[cfg(not(feature = "mut_w2_today"))]
pub open spec fn admit_spec(p: Phase) -> bool {
    p is Serving
}

/// Mutation: today's handler, whose freeze does not gate writes.
#[cfg(feature = "mut_w2_today")]
pub open spec fn admit_spec(p: Phase) -> bool {
    true
}

#[cfg(not(feature = "mut_w2_serving_refuses"))]
pub open spec fn enter_spec(g: Gate) -> Option<Gate> {
    if admit_spec(g.phase) && g.inflight < u64::MAX {
        Some(Gate { phase: g.phase, inflight: (g.inflight + 1) as u64 })
    } else {
        None
    }
}

/// Mutation: a serving gate refuses every write.
#[cfg(feature = "mut_w2_serving_refuses")]
pub open spec fn enter_spec(g: Gate) -> Option<Gate> {
    None
}

/// A write entry: `Some(gate with the write counted)` when admitted, `None` when refused.
pub fn enter(g: Gate) -> (r: Option<Gate>)
    ensures
        r == enter_spec(g),
{
    if cfg!(feature = "mut_w2_serving_refuses") {
        return None;
    }
    if (matches!(g.phase, Phase::Serving) || cfg!(feature = "mut_w2_today")) && g.inflight < u64::MAX {
        Some(Gate { phase: g.phase, inflight: g.inflight + 1 })
    } else {
        None
    }
}

pub open spec fn exit_spec(g: Gate) -> Gate {
    if g.inflight > 0 { Gate { phase: g.phase, inflight: (g.inflight - 1) as u64 } } else { g }
}

/// A write completed (or was cancelled and dropped its guard).
pub fn exit(g: Gate) -> (r: Gate)
    ensures
        r == exit_spec(g),
{
    if g.inflight > 0 { Gate { phase: g.phase, inflight: g.inflight - 1 } } else { g }
}

pub open spec fn freeze_spec(g: Gate) -> Gate {
    if g.phase is Serving { Gate { phase: Phase::Frozen, inflight: g.inflight } } else { g }
}

/// `freeze_all` on a handler: a serving gate becomes frozen; a frozen or cut one stays.
pub fn freeze(g: Gate) -> (r: Gate)
    ensures
        r == freeze_spec(g),
{
    if matches!(g.phase, Phase::Serving) { Gate { phase: Phase::Frozen, inflight: g.inflight } } else { g }
}

#[cfg(not(any(feature = "mut_w2_cut_ignores_inflight", feature = "mut_w2_frozen_never_cuts")))]
pub open spec fn cut_spec(g: Gate) -> Option<Gate> {
    match g.phase {
        Phase::Frozen => if g.inflight == 0 { Some(Gate { phase: Phase::Cut, inflight: 0 }) } else { None },
        // Idempotent: a retried `freeze_all` finds the gate cut.
        Phase::Cut => Some(g),
        Phase::Serving => None,
    }
}

/// Mutation: a frozen gate cuts with writes still in flight.
#[cfg(feature = "mut_w2_cut_ignores_inflight")]
pub open spec fn cut_spec(g: Gate) -> Option<Gate> {
    match g.phase {
        Phase::Frozen => Some(Gate { phase: Phase::Cut, inflight: g.inflight }),
        Phase::Cut => Some(g),
        Phase::Serving => None,
    }
}

/// Mutation: a frozen gate never cuts.
#[cfg(feature = "mut_w2_frozen_never_cuts")]
pub open spec fn cut_spec(g: Gate) -> Option<Gate> {
    None
}

/// `freeze_all`'s drain on a handler: `Some(cut gate)` from `Frozen` with nothing in flight, or from `Cut` (a retry); `None` otherwise.
pub fn cut(g: Gate) -> (r: Option<Gate>)
    ensures
        r == cut_spec(g),
{
    if cfg!(feature = "mut_w2_frozen_never_cuts") {
        return None;
    }
    match g.phase {
        Phase::Frozen => {
            if g.inflight == 0 || cfg!(feature = "mut_w2_cut_ignores_inflight") {
                Some(Gate { phase: Phase::Cut, inflight: g.inflight })
            } else {
                None
            }
        },
        Phase::Cut => Some(g),
        Phase::Serving => None,
    }
}

#[cfg(not(feature = "mut_w2_revive_while_successor_lives"))]
pub open spec fn unfreeze_spec(g: Gate, successor_quiet: bool) -> Gate {
    match g.phase {
        Phase::Serving => g,
        Phase::Frozen => Gate { phase: Phase::Serving, inflight: g.inflight },
        Phase::Cut => if successor_quiet { Gate { phase: Phase::Serving, inflight: g.inflight } } else { g },
    }
}

/// Mutation: a cut gate serves again whether or not the successor is quiet.
#[cfg(feature = "mut_w2_revive_while_successor_lives")]
pub open spec fn unfreeze_spec(g: Gate, successor_quiet: bool) -> Gate {
    match g.phase {
        Phase::Serving => g,
        Phase::Frozen | Phase::Cut => Gate { phase: Phase::Serving, inflight: g.inflight },
    }
}

/// `unfreeze_all` on a handler (handoff aborted or reverted): back to `Serving` unless the gate is cut and the successor may be replaying.
pub fn unfreeze(g: Gate, successor_quiet: bool) -> (r: Gate)
    ensures
        r == unfreeze_spec(g, successor_quiet),
{
    match g.phase {
        Phase::Serving => g,
        Phase::Frozen => Gate { phase: Phase::Serving, inflight: g.inflight },
        Phase::Cut => {
            if successor_quiet || cfg!(feature = "mut_w2_revive_while_successor_lives") {
                Gate { phase: Phase::Serving, inflight: g.inflight }
            } else {
                g
            }
        },
    }
}

/// The predecessor's gate and the successor, in every interleaving the protocol allows.
pub struct World {
    pub gate: Gate,
    /// The successor was told `PREDS_DEAD` and is not known dead: it may be replaying the WAL tail, and from there it is the writer.
    pub succ_replaying: bool,
}

pub enum WEvent {
    /// A write entry on the predecessor.
    Enter,
    /// An admitted write completed.
    Exit,
    /// `freeze_all`.
    Freeze,
    /// `cut_all`.
    Cut,
    /// `PREDS_DEAD` is sent to the successor: only after the cut (`coordinator::freeze_all` answered for every handler).
    Replay,
    /// The successor died, or was killed and reaped.
    SuccDie,
    /// The handoff failed: `unfreeze_all`, with `successor_quiet` = `PREDS_DEAD` not sent, or the successor reaped.
    Unfreeze,
}

pub open spec fn start() -> World {
    World { gate: Gate { phase: Phase::Serving, inflight: 0 }, succ_replaying: false }
}

pub open spec fn enabled(w: World, e: WEvent) -> bool {
    match e {
        WEvent::Enter => enter_spec(w.gate) is Some,
        WEvent::Exit => w.gate.inflight > 0,
        WEvent::Freeze => true,
        WEvent::Cut => cut_spec(w.gate) is Some,
        // PREDS_DEAD follows the cut: the gate is cut.
        WEvent::Replay => w.gate.phase is Cut,
        WEvent::SuccDie => true,
        WEvent::Unfreeze => true,
    }
}

pub open spec fn step(w: World, e: WEvent) -> World {
    match e {
        WEvent::Enter => World { gate: enter_spec(w.gate)->Some_0, ..w },
        WEvent::Exit => World { gate: exit_spec(w.gate), ..w },
        WEvent::Freeze => World { gate: freeze_spec(w.gate), ..w },
        WEvent::Cut => World { gate: cut_spec(w.gate)->Some_0, ..w },
        WEvent::Replay => World { succ_replaying: true, ..w },
        WEvent::SuccDie => World { succ_replaying: false, ..w },
        WEvent::Unfreeze => World { gate: unfreeze_spec(w.gate, !w.succ_replaying), ..w },
    }
}

/// A replaying successor means the gate is cut, and the gate admits no write. A cut gate has nothing in flight.
pub open spec fn inv(w: World) -> bool {
    &&& w.succ_replaying ==> w.gate.phase is Cut && !admit_spec(w.gate.phase)
    &&& w.gate.phase is Cut ==> w.gate.inflight == 0
}

pub proof fn lemma_the_start_is_in_the_invariant()
    ensures
        inv(start()),
{
}

pub proof fn lemma_every_event_keeps_the_invariant(w: World, e: WEvent)
    requires
        inv(w),
        enabled(w, e),
    ensures
        inv(step(w, e)),
{
}

/// P.handoff.glidefs-one-writer-through-a-handoff: in every reachable state, a successor that has started replaying the WAL tail means the
/// predecessor's gate is cut: it admits no write, and has none in flight (each admitted before the freeze completed or was cancelled first).
pub proof fn thm_one_writer_through_a_handoff(w: World)
    requires
        inv(w),
        w.succ_replaying,
    ensures
        !admit_spec(w.gate.phase),
        w.gate.inflight == 0,
        enter_spec(w.gate) is None,
{
}

/// Liveness partner of the refusal in `enter` on a frozen gate and of `cut` with writes in flight: a frozen gate cuts once its in-flight
/// writes are gone. Ranking: `inflight` (a natural). While frozen it never rises (`enter` refuses), each `exit` lowers it by one, and at
/// zero `cut` answers `Some`. Fairness axiom: every admitted write completes.
pub proof fn lemma_a_frozen_gate_reaches_cut(g: Gate)
    requires
        g.phase is Frozen,
    ensures
        enter_spec(g) is None,
        g.inflight > 0 ==> exit_spec(g).inflight < g.inflight && exit_spec(g).phase is Frozen,
        g.inflight == 0 ==> cut_spec(g) is Some && cut_spec(g)->Some_0.phase is Cut,
{
}

/// Liveness partner of the refusal in `unfreeze` on a cut gate: once the successor is gone, the gate serves again. Fairness axiom: a successor
/// that died is eventually reaped.
pub proof fn lemma_a_quiet_successor_lets_the_cut_gate_serve(g: Gate)
    ensures
        unfreeze_spec(g, true).phase is Serving,
        g.phase is Frozen ==> unfreeze_spec(g, false).phase is Serving,
{
}

/// Liveness partner of the refusal in `enter`: a serving gate admits unless its counter is full.
pub proof fn lemma_serving_admits(g: Gate)
    requires
        g.phase is Serving,
        g.inflight < u64::MAX,
    ensures
        enter_spec(g) is Some,
{
}

} // verus!

#[cfg(test)]
mod tests {
    use super::*;

    fn gate(phase: Phase, inflight: u64) -> Gate {
        Gate { phase, inflight }
    }

    /// `thm_one_writer_through_a_handoff`: a frozen or cut gate admits no write; only a serving one does.
    #[test]
    fn only_a_serving_gate_admits_a_write() {
        assert_eq!(enter(gate(Phase::Serving, 3)), Some(gate(Phase::Serving, 4)));
        assert_eq!(enter(gate(Phase::Frozen, 0)), None);
        assert_eq!(enter(gate(Phase::Cut, 0)), None);
    }

    /// `thm_one_writer_through_a_handoff`: a gate with writes in flight does not cut; with none it does.
    #[test]
    fn a_gate_cuts_only_when_nothing_is_in_flight() {
        assert_eq!(cut(gate(Phase::Frozen, 2)), None);
        assert_eq!(cut(gate(Phase::Serving, 0)), None);
        assert_eq!(cut(gate(Phase::Frozen, 0)), Some(gate(Phase::Cut, 0)));
        let g = exit(exit(gate(Phase::Frozen, 2)));
        assert_eq!(cut(g), Some(gate(Phase::Cut, 0)));
    }

    /// `thm_one_writer_through_a_handoff`: a cut gate serves again only once the successor is quiet; a frozen one always may.
    #[test]
    fn a_cut_gate_serves_again_only_when_the_successor_is_quiet() {
        assert_eq!(unfreeze(gate(Phase::Cut, 0), false), gate(Phase::Cut, 0));
        assert_eq!(unfreeze(gate(Phase::Cut, 0), true), gate(Phase::Serving, 0));
        assert_eq!(unfreeze(gate(Phase::Frozen, 1), false), gate(Phase::Serving, 1));
        assert_eq!(freeze(gate(Phase::Serving, 1)), gate(Phase::Frozen, 1));
        assert_eq!(freeze(gate(Phase::Cut, 0)), gate(Phase::Cut, 0));
    }

    /// `lemma_serving_admits`: a serving gate admits unless its counter is full.
    #[test]
    fn a_serving_gate_admits_until_the_counter_is_full() {
        assert!(enter(gate(Phase::Serving, 0)).is_some());
        assert!(enter(gate(Phase::Serving, u64::MAX - 1)).is_some());
        assert!(enter(gate(Phase::Serving, u64::MAX)).is_none());
    }

    /// `lemma_a_frozen_gate_reaches_cut`: a frozen gate with nothing in flight cuts, and an idle one never cuts under the mutant.
    #[test]
    fn a_frozen_idle_gate_cuts() {
        assert_eq!(cut(gate(Phase::Frozen, 0)).map(|g| g.phase), Some(Phase::Cut));
    }
}
