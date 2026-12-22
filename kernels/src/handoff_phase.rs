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
//! * [`abort_verdict`] (the handoff failed after the freeze): what the predecessor does and may claim. [`thm_after_a_failure_the_gates_open_only_with_preds_dead_unsent_or_the_successor_reaped_and_the_devices_served`].
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red, and the glidefs `handoff::gate` test fails):
//! `mut_w2_today` (a frozen or cut gate admits writes: the handler's freeze does not gate), `mut_w2_cut_ignores_inflight` (a cut with writes in
//! flight), `mut_w2_revive_while_successor_lives` (a cut gate serves again while the successor may be replaying),
//! `mut_w2_serving_refuses` (liveness: a serving gate refuses), `mut_w2_frozen_never_cuts` (liveness: an idle frozen gate never cuts).
//! `abort_verdict`, red in `handoff::predecessor::tests` too: `mut_h_serves_unreaped` (a successor told PREDS_DEAD and not reaped is reported
//! serving), `mut_h_cutover_send_revives` (a CUTOVER that never left revives devices that were never cut over), `mut_h_never_revives`
//! (devices already cut over are reported serving without a revival), `mut_h_opens_before_revive` (the gates reopen although the revival failed), `mut_h_partial_revival_ok` (a revival that left a device missing counts as served), `mut_h_succeeded_reopens` (the predecessor reopens its flush gate after a successful handoff).
//! `mut_h_incomplete_revival_revived` (a failed or partial revival is reported revived), `mut_h_partial_recovery_serves` (FINDING-2: a successor that recovered fewer devices than the snapshot lists sends ALIVE), `mut_h_unreaped_finish_ok` (an unreaped successor under the export-set fence is not `NotServed`).
//! The successor's gate (`succ_hold`, `succ_release`; FINDING-1), red in `tests/handoff_succ_gate.rs` and the handoff model: `mut_h_succ_serves_today` (the successor serves from the device recovery, before the predecessor's COMMIT), `mut_h_succ_releases_uncommitted` (its gate opens without a COMMIT), `mut_h_succ_commit_never_opens` (liveness: a COMMIT never opens it; red in `lemma_a_fair_commit_then_release_reaches_a_write`), `mut_h_late_commit_silent` (a wait without COMMIT returns Ok with the gates held: silently unserved). `mut_h_succ_serves_today` is exactly origin/main before the hold: no hold, no wait, no exit (`successor::await_commit` reads nothing under it).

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
    /// The export is being torn down (a stop, a detach, a failed create): no write is admitted ever again. Nothing leaves this phase.
    Closed,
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

/// A flush cycle's (or any S3 PUT sequence's) entry on the cache's flush gate: the same rule as a write's, a serving gate admits.
#[cfg(not(feature = "mut_n9_flush_ungated"))]
pub open spec fn flush_enter_spec(g: Gate) -> Option<Gate> {
    enter_spec(g)
}

/// Mutation: a flush is admitted at a frozen or cut gate (today: the flush supervisor and the snapshot/drain passes run through a handoff).
#[cfg(feature = "mut_n9_flush_ungated")]
pub open spec fn flush_enter_spec(g: Gate) -> Option<Gate> {
    if g.inflight < u64::MAX { Some(Gate { phase: g.phase, inflight: (g.inflight + 1) as u64 }) } else { None }
}

/// The flush gate's entry: taken by every path that PUTs to the store (`flush_dirty_inner`, the snapshot and drain passes, `sync_manifest`,
/// the attach stamp), so the predecessor issues no PUT once its gate is cut.
pub fn flush_enter(g: Gate) -> (r: Option<Gate>)
    ensures
        r == flush_enter_spec(g),
{
    if cfg!(feature = "mut_n9_flush_ungated") {
        return if g.inflight < u64::MAX { Some(Gate { phase: g.phase, inflight: g.inflight + 1 }) } else { None };
    }
    enter(g)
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
        // A handoff's cut of a handler a teardown closed: answered once its writes completed, and the gate stays closed.
        Phase::Closed => if g.inflight == 0 { Some(g) } else { None },
    }
}

/// Mutation: a frozen gate cuts with writes still in flight.
#[cfg(feature = "mut_w2_cut_ignores_inflight")]
pub open spec fn cut_spec(g: Gate) -> Option<Gate> {
    match g.phase {
        Phase::Frozen => Some(Gate { phase: Phase::Cut, inflight: g.inflight }),
        Phase::Cut => Some(g),
        Phase::Serving => None,
        Phase::Closed => if g.inflight == 0 { Some(g) } else { None },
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
        Phase::Closed => if g.inflight == 0 { Some(g) } else { None },
    }
}

#[cfg(not(feature = "mut_w2_revive_while_successor_lives"))]
pub open spec fn unfreeze_spec(g: Gate, successor_quiet: bool) -> Gate {
    match g.phase {
        Phase::Serving => g,
        Phase::Frozen => Gate { phase: Phase::Serving, inflight: g.inflight },
        Phase::Cut => if successor_quiet { Gate { phase: Phase::Serving, inflight: g.inflight } } else { g },
        Phase::Closed => if cfg!(feature = "mut_closed_gate_reopens") { Gate { phase: Phase::Serving, inflight: g.inflight } } else { g },
    }
}

/// Mutation: a cut gate serves again whether or not the successor is quiet.
#[cfg(feature = "mut_w2_revive_while_successor_lives")]
pub open spec fn unfreeze_spec(g: Gate, successor_quiet: bool) -> Gate {
    match g.phase {
        Phase::Serving => g,
        Phase::Frozen | Phase::Cut => Gate { phase: Phase::Serving, inflight: g.inflight },
        Phase::Closed => g,
    }
}

/// `unfreeze_all` on a handler (handoff aborted or reverted): back to `Serving` unless the gate is cut and the successor may be replaying.
pub fn unfreeze(g: Gate, successor_quiet: bool) -> (r: Gate)
    ensures
        r == unfreeze_spec(g, successor_quiet),
{
    match g.phase {
        Phase::Serving => g,
        // `mut_h_frozen_unfreeze_stuck`: an aborted freeze leaves the gate frozen (the predecessor reports itself serving).
        Phase::Frozen => if cfg!(feature = "mut_h_frozen_unfreeze_stuck") { g } else { Gate { phase: Phase::Serving, inflight: g.inflight } },
        Phase::Cut => {
            if successor_quiet || cfg!(feature = "mut_w2_revive_while_successor_lives") {
                Gate { phase: Phase::Serving, inflight: g.inflight }
            } else {
                g
            }
        },
        // `mut_closed_gate_reopens`: an aborted handoff reopens a gate a teardown closed.
        Phase::Closed => if cfg!(feature = "mut_closed_gate_reopens") { Gate { phase: Phase::Serving, inflight: g.inflight } } else { g },
    }
}

/// A teardown closes the gate for good, from any phase; the writes already admitted stay counted until they complete.
#[cfg(not(feature = "mut_teardown_leaves_gate_open"))]
pub open spec fn close_spec(g: Gate) -> Gate {
    Gate { phase: Phase::Closed, inflight: g.inflight }
}

/// Mutation: today's teardown, which leaves the write gate as it was.
#[cfg(feature = "mut_teardown_leaves_gate_open")]
pub open spec fn close_spec(g: Gate) -> Gate {
    g
}

pub fn close(g: Gate) -> (r: Gate)
    ensures
        r == close_spec(g),
{
    if cfg!(feature = "mut_teardown_leaves_gate_open") {
        g
    } else {
        Gate { phase: Phase::Closed, inflight: g.inflight }
    }
}

/// The proof that an export acknowledges no further write: its gate is closed and nothing admitted before is still running. Built only by
/// [`writes_ended`]. Clearing a head's writer mark takes one (`cache_loss::clear_go`), so no mark is cleared under a gate that could admit a write.
#[derive(Debug)]
pub struct WritesEnded {
    #[allow(dead_code)] // the private field is what seals the type
    sealed: (),
}

#[cfg(not(feature = "mut_writes_ended_ignores_inflight"))]
pub open spec fn writes_ended_spec(g: Gate) -> bool {
    g.phase is Closed && g.inflight == 0
}

/// Mutation: a closed gate counts as ended with writes still running.
#[cfg(feature = "mut_writes_ended_ignores_inflight")]
pub open spec fn writes_ended_spec(g: Gate) -> bool {
    g.phase is Closed
}

/// `g` counts every write running: the caller adds a zero-copy write, which the data file's rotation gate counts, as for [`cut`].
pub fn writes_ended(g: Gate) -> (r: Option<WritesEnded>)
    ensures
        r is Some <==> writes_ended_spec(g),
{
    if matches!(g.phase, Phase::Closed) && (g.inflight == 0 || cfg!(feature = "mut_writes_ended_ignores_inflight")) {
        Some(WritesEnded { sealed: () })
    } else {
        None
    }
}

/// Everything that is ever done to one handler's gate.
pub enum GateOp {
    Enter,
    Exit,
    Freeze,
    Cut,
    Unfreeze { successor_quiet: bool },
    Hold,
    Release { committed: bool },
    Close,
}

pub open spec fn gate_step(g: Gate, op: GateOp) -> Gate {
    match op {
        GateOp::Enter => match enter_spec(g) { Some(n) => n, None => g },
        GateOp::Exit => exit_spec(g),
        GateOp::Freeze => freeze_spec(g),
        GateOp::Cut => match cut_spec(g) { Some(n) => n, None => g },
        GateOp::Unfreeze { successor_quiet } => unfreeze_spec(g, successor_quiet),
        GateOp::Hold => succ_hold_spec(g),
        GateOp::Release { committed } => succ_release_spec(g, committed),
        GateOp::Close => close_spec(g),
    }
}

pub open spec fn run_ops(g: Gate, ops: Seq<GateOp>) -> Gate
    decreases ops.len(),
{
    if ops.len() == 0 { g } else { run_ops(gate_step(g, ops[0]), ops.skip(1)) }
}

/// Safety: once a teardown closed the gate and the writes admitted before have ended, no sequence of gate operations (an aborted handoff's
/// unfreeze and a successor's release included) admits a write again, and nothing is ever in flight.
pub proof fn thm_no_write_is_admitted_after_the_writes_ended(g: Gate, ops: Seq<GateOp>)
    requires
        writes_ended_spec(g),
    ensures
        writes_ended_spec(run_ops(g, ops)),
        enter_spec(run_ops(g, ops)) is None,
        g.inflight == 0,
        run_ops(g, ops).inflight == 0,
    decreases ops.len(),
{
    if ops.len() > 0 {
        thm_no_write_is_admitted_after_the_writes_ended(gate_step(g, ops[0]), ops.skip(1));
    }
}

/// A teardown's close admits no write from then on, whatever was in flight.
pub proof fn thm_a_teardown_closes_the_gate(g: Gate)
    ensures
        close_spec(g).phase is Closed,
        enter_spec(close_spec(g)) is None,
        close_spec(g).inflight == g.inflight,
{
}

/// Liveness partner of [`writes_ended`]: under the axiom that every admitted write completes (`exits` of them, one per write in flight), a
/// closed gate reaches the proof.
pub proof fn lemma_a_closed_gate_whose_writes_complete_ends(g: Gate, exits: Seq<GateOp>)
    requires
        g.phase is Closed,
        exits.len() == g.inflight,
        forall|i: int| 0 <= i < exits.len() ==> (#[trigger] exits[i]) is Exit,
    ensures
        writes_ended_spec(run_ops(g, exits)),
    decreases exits.len(),
{
    if exits.len() > 0 {
        assert(exits[0] is Exit);
        assert forall|i: int| 0 <= i < exits.skip(1).len() implies (#[trigger] exits.skip(1)[i]) is Exit by {
            assert(exits.skip(1)[i] == exits[i + 1]);
        }
        lemma_a_closed_gate_whose_writes_complete_ends(gate_step(g, exits[0]), exits.skip(1));
    }
}

/// The successor's gate on the devices it recovered, from the recovery to P's COMMIT: held (`Frozen`), so a guest write that reaches a recovered
/// device waits at the gate. FINDING-1: the successor used to serve from the recovery, acknowledge writes before ALIVE and COMMIT, and the
/// predecessor, told nothing, revived over them from its own state.
#[cfg(not(feature = "mut_h_succ_serves_today"))]
pub open spec fn succ_hold_spec(g: Gate) -> Gate {
    freeze_spec(g)
}

/// Mutation: today's successor, which serves from the device recovery.
#[cfg(feature = "mut_h_succ_serves_today")]
pub open spec fn succ_hold_spec(g: Gate) -> Gate {
    g
}

/// The successor holds a gate when its devices are recovered (`HandoffCoordinator::hold_gates`).
pub fn succ_hold(g: Gate) -> (r: Gate)
    ensures
        r == succ_hold_spec(g),
{
    if cfg!(feature = "mut_h_succ_serves_today") {
        g
    } else {
        freeze(g)
    }
}

/// The successor's gate once the predecessor answered ALIVE: a COMMIT opens it; anything else leaves it held.
#[cfg(not(any(feature = "mut_h_succ_releases_uncommitted", feature = "mut_h_succ_commit_never_opens")))]
pub open spec fn succ_release_spec(g: Gate, committed: bool) -> Gate {
    if committed { unfreeze_spec(g, true) } else { g }
}

/// Mutation (liveness): a COMMIT never opens the held gate.
#[cfg(feature = "mut_h_succ_commit_never_opens")]
pub open spec fn succ_release_spec(g: Gate, committed: bool) -> Gate {
    g
}

/// Mutation: the gate opens whether or not the predecessor committed.
#[cfg(feature = "mut_h_succ_releases_uncommitted")]
pub open spec fn succ_release_spec(g: Gate, committed: bool) -> Gate {
    unfreeze_spec(g, true)
}

/// The successor's gate after the wait for COMMIT (`HandoffCoordinator::release_gates`): `committed` only when COMMIT arrived.
pub fn succ_release(g: Gate, committed: bool) -> (r: Gate)
    ensures
        r == succ_release_spec(g, committed),
{
    if cfg!(feature = "mut_h_succ_commit_never_opens") {
        return g;
    }
    if committed || cfg!(feature = "mut_h_succ_releases_uncommitted") { unfreeze(g, true) } else { g }
}

/// What the successor does when its wait for COMMIT ended (`successor.rs`, after `release_gates`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitWait {
    /// COMMIT arrived: the successor serves.
    Serve,
    /// No COMMIT (timeout, EOF, an abort), including a timeout that raced a COMMIT the predecessor already delivered and exited on: the
    /// successor returns an error and exits with its gates held and its devices released, so the export fails loudly and is never left
    /// silently unserved.
    FailLoud,
}

#[cfg(not(any(feature = "mut_h_succ_serves_today", feature = "mut_h_late_commit_silent")))]
pub open spec fn commit_wait_spec(arrived: bool) -> CommitWait {
    if arrived { CommitWait::Serve } else { CommitWait::FailLoud }
}

/// Mutation: no wait for COMMIT at all (origin/main before the hold: the successor serves after ALIVE and has no exit here).
#[cfg(feature = "mut_h_succ_serves_today")]
pub open spec fn commit_wait_spec(arrived: bool) -> CommitWait {
    CommitWait::Serve
}

/// Mutation: a wait that ended without COMMIT returns Ok while the gates stay held: the export is silently unserved.
#[cfg(feature = "mut_h_late_commit_silent")]
pub open spec fn commit_wait_spec(arrived: bool) -> CommitWait {
    CommitWait::Serve
}

/// The successor's verdict on the end of its wait for COMMIT. Liveness partner: [`lemma_a_commit_wait_serves_only_on_commit`].
pub fn commit_wait(arrived: bool) -> (r: CommitWait)
    ensures
        r == commit_wait_spec(arrived),
{
    if cfg!(feature = "mut_h_succ_serves_today") || cfg!(feature = "mut_h_late_commit_silent") {
        return CommitWait::Serve;
    }
    if arrived { CommitWait::Serve } else { CommitWait::FailLoud }
}

/// The go-ahead to serve a guest write as the successor: a struct no one outside this file can build, made only from the wait's verdict
/// ([`serve_token`]). The fns that open the successor's serving path (`HandoffCoordinator::reopen_caches_after_commit`, the caches' flush gates)
/// take one, so no path serves before the wait for COMMIT ended in [`CommitWait::Serve`].
pub struct CommitGoAhead {
    _served: (),
}

/// The successor's gate after the wait for COMMIT, from the go-ahead [`serve_token`] minted for the wait's verdict: `succ_release` with
/// `committed` = a go-ahead exists. The write gates open only through this fn (`WriteGate::release`, `BlockHandler::release_after_commit`,
/// `HandoffCoordinator::release_gates`), so no caller-supplied bool opens a held gate: the only way to open one is a [`CommitGoAhead`].
pub fn succ_open(g: Gate, go: Option<&CommitGoAhead>) -> (r: Gate)
    ensures
        r == succ_release_spec(g, go is Some),
{
    succ_release(g, go.is_some())
}

/// The go-ahead for a wait that ended in `v`: `Some` only for [`CommitWait::Serve`].
pub fn serve_token(v: CommitWait) -> (r: Option<CommitGoAhead>)
    ensures
        r is Some <==> v is Serve,
{
    match v {
        CommitWait::Serve => Some(CommitGoAhead { _served: () }),
        CommitWait::FailLoud => None,
    }
}

/// A wait that ended without COMMIT fails loudly (never serves with held gates); one that ended with COMMIT serves.
pub proof fn lemma_a_commit_wait_serves_only_on_commit(arrived: bool)
    ensures
        !arrived ==> commit_wait_spec(arrived) is FailLoud,
        arrived ==> commit_wait_spec(arrived) is Serve,
{
}

/// Liveness partner of [`succ_hold`] and [`succ_release`] (in isolation): a held gate refuses a write and a COMMIT opens it. This is the one-step
/// fact; the liveness proof proper (a rank, a run over the environment's events, the named axiom) is [`lemma_a_fair_commit_opens_the_held_gate`]
/// for the gate alone and [`lemma_a_fair_commit_then_release_reaches_a_write`] over every interleaving.
pub proof fn lemma_a_commit_opens_the_held_gate(g: Gate)
    requires
        g.phase is Serving,
        g.inflight < u64::MAX,
    ensures
        enter_spec(succ_hold_spec(g)) is None,
        enter_spec(succ_release_spec(succ_hold_spec(g), true)) is Some,
{
}

/// What the successor's wait for COMMIT delivers to one held gate: the wait ended with `committed` (a COMMIT) or without.
pub struct Release {
    pub committed: bool,
}

/// The rank of a held gate: `1` while it refuses a write, `0` once it admits.
pub open spec fn gate_rank(g: Gate) -> nat {
    if admit_spec(g.phase) { 0nat } else { 1nat }
}

/// The gate after the environment's sequence of waits that ended, from `g`: each is [`succ_release_spec`].
pub open spec fn run_gate(g: Gate, evs: Seq<Release>) -> Gate
    decreases evs.len(),
{
    if evs.len() == 0 { g } else { run_gate(succ_release_spec(g, evs[0].committed), evs.skip(1)) }
}

/// The environment axiom **FA-commit-delivered**, at the gate: a COMMIT is among the waits that ended.
pub open spec fn commit_delivered(evs: Seq<Release>) -> bool {
    exists|i: int| 0 <= i < evs.len() && (#[trigger] evs[i]).committed
}

/// A wait that ended never raises the rank, never changes the count in flight, and one with a COMMIT leaves the gate admitting.
proof fn lemma_a_release_never_raises_the_rank(g: Gate, r: Release)
    requires
        !(g.phase is Closed),
    ensures
        gate_rank(succ_release_spec(g, r.committed)) <= gate_rank(g),
        succ_release_spec(g, r.committed).inflight == g.inflight,
        r.committed ==> admit_spec(succ_release_spec(g, true).phase),
{
}

/// A gate that admits keeps admitting, with its count, under every wait that ended.
proof fn lemma_a_admitting_gate_stays(g: Gate, evs: Seq<Release>)
    requires
        admit_spec(g.phase),
    ensures
        admit_spec(run_gate(g, evs).phase),
        run_gate(g, evs).inflight == g.inflight,
    decreases evs.len(),
{
    if evs.len() > 0 {
        lemma_a_release_never_raises_the_rank(g, evs[0]);
        lemma_a_admitting_gate_stays(succ_release_spec(g, evs[0].committed), evs.skip(1));
    }
}

/// Liveness partner of the held gate, to the standard: a rank ([`gate_rank`]), a run over the environment's events ([`run_gate`]), the named axiom
/// FA-commit-delivered ([`commit_delivered`], a `requires`, never assumed of the result) and induction with the rank as the first measure. A held
/// gate refuses a write (`lemma_a_commit_opens_the_held_gate`); under the axiom the run ends with it admitting. `mut_h_succ_commit_never_opens`
/// (a COMMIT never opens the gate) fails it in Verus.
pub proof fn lemma_a_fair_commit_opens_the_held_gate(g: Gate, evs: Seq<Release>)
    requires
        g.inflight < u64::MAX,
        !(g.phase is Closed),
        commit_delivered(evs),
    ensures
        enter_spec(run_gate(g, evs)) is Some,
    decreases gate_rank(g), evs.len(),
{
    lemma_a_release_never_raises_the_rank(g, evs[0]);
    let i = choose|i: int| 0 <= i < evs.len() && (#[trigger] evs[i]).committed;
    let g1 = succ_release_spec(g, evs[0].committed);
    if evs[0].committed {
        lemma_a_admitting_gate_stays(g1, evs.skip(1));
    } else {
        assert(i > 0);
        assert(evs.skip(1)[i - 1] == evs[i]);
        assert(commit_delivered(evs.skip(1)));
        lemma_a_fair_commit_opens_the_held_gate(g1, evs.skip(1));
    }
}

/// The predecessor's write gate, its flush gate (every S3 PUT) and the successor, in every interleaving the protocol allows.
pub struct World {
    pub gate: Gate,
    pub fgate: Gate,
    /// The successor was told `PREDS_DEAD` and is not known dead: it may be replaying the WAL tail, and from there it is the writer.
    pub succ_replaying: bool,
    /// Sticky: `PREDS_DEAD` was sent.
    pub preds_dead: bool,
    /// The successor recovered the devices: from here the guest's writes reach its gate `sgate`.
    pub succ_recovered: bool,
    pub sgate: Gate,
    /// The predecessor sent `COMMIT` (it received ALIVE): it never revives from here (sticky).
    pub committed: bool,
    /// Sticky: the successor admitted a guest write, so acknowledged it.
    pub succ_served: bool,
    /// Sticky: the predecessor reopened its gates after `PREDS_DEAD` (a revival): it serves from its own state.
    pub p_resumed: bool,
}

pub enum WEvent {
    /// A write entry on the predecessor.
    Enter,
    /// An admitted write completed.
    Exit,
    /// A flush cycle (a PUT sequence) entry on the predecessor.
    FEnter,
    /// An admitted flush completed.
    FExit,
    /// `freeze_all` (the writes and the flushes).
    Freeze,
    /// `freeze_all`'s drain of the writes.
    Cut,
    /// `freeze_all`'s drain of the flushes.
    FCut,
    /// `PREDS_DEAD` is sent to the successor: only after every cut (`coordinator::freeze_all` answered for every handler and cache).
    Replay,
    /// The successor died, or was killed and reaped.
    SuccDie,
    /// The handoff failed: `unfreeze_all`, with `successor_quiet` = `PREDS_DEAD` not sent, or the successor reaped.
    Unfreeze,
    /// The successor recovered the devices and holds its gate.
    SRecover,
    /// The predecessor received ALIVE and sent COMMIT.
    Commit,
    /// The successor received COMMIT and released its gate.
    SRelease,
    /// A guest write enters the successor's gate.
    SWrite,
}

pub open spec fn start() -> World {
    World {
        gate: Gate { phase: Phase::Serving, inflight: 0 },
        fgate: Gate { phase: Phase::Serving, inflight: 0 },
        succ_replaying: false,
        preds_dead: false,
        succ_recovered: false,
        sgate: Gate { phase: Phase::Serving, inflight: 0 },
        committed: false,
        succ_served: false,
        p_resumed: false,
    }
}

pub open spec fn enabled(w: World, e: WEvent) -> bool {
    match e {
        WEvent::Enter => enter_spec(w.gate) is Some,
        WEvent::Exit => w.gate.inflight > 0,
        WEvent::FEnter => flush_enter_spec(w.fgate) is Some,
        WEvent::FExit => w.fgate.inflight > 0,
        WEvent::Freeze => true,
        WEvent::Cut => cut_spec(w.gate) is Some,
        WEvent::FCut => cut_spec(w.fgate) is Some,
        // PREDS_DEAD follows every cut: both gates are cut. A committed predecessor sends no other.
        WEvent::Replay => w.gate.phase is Cut && w.fgate.phase is Cut && !w.committed,
        WEvent::SuccDie => true,
        // A committed predecessor never revives: it received ALIVE and sent COMMIT, and exits.
        WEvent::Unfreeze => !w.committed,
        WEvent::SRecover => w.succ_replaying && !w.succ_recovered,
        // COMMIT follows ALIVE, which follows the recovery; a predecessor that revived sends none.
        WEvent::Commit => w.succ_replaying && w.succ_recovered && !w.p_resumed && !w.committed,
        WEvent::SRelease => w.succ_replaying && w.succ_recovered,
        WEvent::SWrite => w.succ_recovered && enter_spec(w.sgate) is Some,
    }
}

pub open spec fn step(w: World, e: WEvent) -> World {
    match e {
        WEvent::Enter => World { gate: enter_spec(w.gate)->Some_0, ..w },
        WEvent::Exit => World { gate: exit_spec(w.gate), ..w },
        WEvent::FEnter => World { fgate: flush_enter_spec(w.fgate)->Some_0, ..w },
        WEvent::FExit => World { fgate: exit_spec(w.fgate), ..w },
        WEvent::Freeze => World { gate: freeze_spec(w.gate), fgate: freeze_spec(w.fgate), ..w },
        WEvent::Cut => World { gate: cut_spec(w.gate)->Some_0, ..w },
        WEvent::FCut => World { fgate: cut_spec(w.fgate)->Some_0, ..w },
        WEvent::Replay => World { succ_replaying: true, preds_dead: true, ..w },
        WEvent::SuccDie => World {
            succ_replaying: false,
            succ_recovered: false,
            sgate: Gate { phase: Phase::Serving, inflight: 0 },
            ..w
        },
        WEvent::Unfreeze => World {
            gate: unfreeze_spec(w.gate, !w.succ_replaying),
            fgate: unfreeze_spec(w.fgate, !w.succ_replaying),
            p_resumed: w.p_resumed || w.preds_dead,
            ..w
        },
        WEvent::SRecover => World { succ_recovered: true, sgate: succ_hold_spec(w.sgate), ..w },
        WEvent::Commit => World { committed: true, ..w },
        WEvent::SRelease => World { sgate: succ_release_spec(w.sgate, w.committed), ..w },
        WEvent::SWrite => World { succ_served: true, ..w },
    }
}

/// A replaying successor means both gates are cut and admit nothing. A cut gate has nothing in flight. A successor's gate admits a write only
/// after the predecessor committed; a committed predecessor has both gates cut and never reopens them.
pub open spec fn inv(w: World) -> bool {
    &&& w.succ_replaying ==> w.gate.phase is Cut && !admit_spec(w.gate.phase) && w.fgate.phase is Cut && !admit_spec(w.fgate.phase)
    &&& w.gate.phase is Cut ==> w.gate.inflight == 0
    &&& w.fgate.phase is Cut ==> w.fgate.inflight == 0
    &&& w.succ_recovered ==> (w.sgate.phase is Serving ==> w.committed)
    &&& w.succ_served ==> w.committed
    &&& w.committed ==> w.gate.phase is Cut && w.fgate.phase is Cut
    &&& w.committed ==> !w.p_resumed
    // A teardown's close is no handoff event: an export being torn down has left the handoff.
    &&& !(w.gate.phase is Closed) && !(w.fgate.phase is Closed) && !(w.sgate.phase is Closed)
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

/// P.handoff.glidefs-no-put-after-preds-dead: in every reachable state, once the successor was told `PREDS_DEAD` the predecessor's flush gate
/// is cut: it admits no flush cycle, snapshot or drain pass, manifest sync or attach stamp (every path that PUTs takes that gate), and has none
/// in flight.
pub proof fn thm_no_put_after_preds_dead(w: World)
    requires
        inv(w),
        w.succ_replaying,
    ensures
        flush_enter_spec(w.fgate) is None,
        w.fgate.inflight == 0,
{
}

/// P.handoff.glidefs-a-successor-acknowledges-no-write-before-the-predecessor-commits: in every reachable state, a successor that admitted a
/// guest write has a predecessor that sent COMMIT, so the predecessor never revived (`p_resumed`), and its gates stay cut: the writes the
/// successor acknowledged are never revived over. Liveness partner: [`lemma_a_fair_commit_then_release_reaches_a_write`] (a run over the environment's events under the named axiom
/// FA-commit-delivered ends with the gate admitting); the last clause is the first step of it: `Commit` is enabled and lowers [`succ_rank`].
pub proof fn thm_a_successor_acknowledges_no_write_before_the_predecessor_commits(w: World)
    requires
        inv(w),
    ensures
        w.succ_served ==> w.committed && !w.p_resumed,
        w.succ_served ==> w.gate.phase is Cut && w.fgate.phase is Cut,
        w.succ_recovered && admit_spec(w.sgate.phase) ==> w.committed,
        w.succ_replaying && w.succ_recovered && !w.p_resumed && !w.committed ==> enabled(w, WEvent::Commit),
        w.succ_replaying && w.succ_recovered && !w.p_resumed && !w.committed ==> succ_rank(step(w, WEvent::Commit)) < succ_rank(w),
{
}

/// Ranking of a successor waiting on the handoff: the steps left before its recovered gate admits a write (COMMIT sent, then the gate released).
pub open spec fn succ_rank(w: World) -> nat {
    (if w.committed { 0nat } else { 1nat }) + (if admit_spec(w.sgate.phase) { 0nat } else { 1nat })
}

/// A successor that recovered the devices and was told PREDS_DEAD, with a predecessor that did not revive.
pub open spec fn succ_waiting(w: World) -> bool {
    w.succ_replaying && w.succ_recovered && !w.p_resumed
}

/// An event of the environment that ends the wait: the successor died or was reaped, or the predecessor failed the handoff and reopened.
pub open spec fn disturbs(e: WEvent) -> bool {
    e is SuccDie || e is Unfreeze
}

/// The environment axiom **FA-commit-delivered** (named; the same name in `glidefs/src/handoff/ARCHITECTURE.md` and
/// `models/ARCHITECTURE.md`), in two parts over the environment's event sequence `evs`: [`steady`] (the successor lives and the
/// predecessor does not revive for as long as the wait lasts, so no timeout or abort fires; a wait that does end that way is
/// [`CommitWait::FailLoud`], the other branch, not this one) and [`fair_commit`] (the predecessor's COMMIT, once it received ALIVE, is sent,
/// delivered and received by the successor).
pub open spec fn steady(evs: Seq<WEvent>) -> bool {
    forall|i: int| 0 <= i < evs.len() ==> !disturbs(#[trigger] evs[i])
}

/// A COMMIT occurs, and the successor's receipt of it (`SRelease`) occurs after it.
pub open spec fn fair_commit(evs: Seq<WEvent>) -> bool {
    exists|i: int, j: int| 0 <= i < j < evs.len() && evs[i] is Commit && evs[j] is SRelease
}

/// The world after one event of the environment: taken when the protocol enables it, a no-op otherwise.
pub open spec fn step_or_stay(w: World, e: WEvent) -> World {
    if enabled(w, e) { step(w, e) } else { w }
}

/// The world after the environment's sequence of events `evs`, from `w`.
pub open spec fn run_w(w: World, evs: Seq<WEvent>) -> World
    decreases evs.len(),
{
    if evs.len() == 0 { w } else { run_w(step_or_stay(w, evs[0]), evs.skip(1)) }
}

/// The goal: the predecessor committed and the successor's recovered gate admits a guest write (`SWrite` is enabled: the write is served).
pub open spec fn serves(w: World) -> bool {
    w.committed && w.succ_recovered && enter_spec(w.sgate) is Some
}

proof fn lemma_steady_tail(evs: Seq<WEvent>)
    requires
        steady(evs),
        evs.len() > 0,
    ensures
        steady(evs.skip(1)),
{
    assert forall|i: int| 0 <= i < evs.skip(1).len() implies !disturbs(#[trigger] evs.skip(1)[i]) by {
        assert(evs.skip(1)[i] == evs[i + 1]);
    }
}

/// An event that does not disturb a waiting successor keeps the invariant and the waiting, never lowers `committed`, and leaves an admitting
/// recovered gate admitting; so it never raises [`succ_rank`].
proof fn lemma_a_steady_step_keeps_the_wait(w: World, e: WEvent)
    requires
        inv(w),
        succ_waiting(w),
        w.sgate.inflight < u64::MAX,
        !disturbs(e),
    ensures
        inv(step_or_stay(w, e)),
        succ_waiting(step_or_stay(w, e)),
        step_or_stay(w, e).sgate.inflight < u64::MAX,
        w.committed ==> step_or_stay(w, e).committed,
        serves(w) ==> serves(step_or_stay(w, e)),
        succ_rank(step_or_stay(w, e)) <= succ_rank(w),
{
    if enabled(w, e) {
        lemma_every_event_keeps_the_invariant(w, e);
    }
}

/// The two ranked steps: with the wait on, `Commit` is enabled and lowers [`succ_rank`]; once committed, `SRelease` is enabled and lowers it
/// unless the gate already admits (then the goal holds).
proof fn lemma_a_the_two_ranked_steps_lower_the_rank(w: World)
    requires
        inv(w),
        succ_waiting(w),
        w.sgate.inflight < u64::MAX,
    ensures
        !w.committed ==> enabled(w, WEvent::Commit) && succ_rank(step(w, WEvent::Commit)) < succ_rank(w),
        enabled(w, WEvent::SRelease),
        w.committed && !admit_spec(w.sgate.phase) ==> succ_rank(step(w, WEvent::SRelease)) < succ_rank(w),
{
}

/// A goal state stays one under every event that does not disturb the wait.
proof fn lemma_a_serving_persists(w: World, evs: Seq<WEvent>)
    requires
        inv(w),
        succ_waiting(w),
        w.sgate.inflight < u64::MAX,
        steady(evs),
        serves(w),
    ensures
        serves(run_w(w, evs)),
    decreases evs.len(),
{
    if evs.len() > 0 {
        lemma_a_steady_step_keeps_the_wait(w, evs[0]);
        lemma_steady_tail(evs);
        lemma_a_serving_persists(step_or_stay(w, evs[0]), evs.skip(1));
    }
}

/// Once the predecessor committed, the successor's receipt of COMMIT (`SRelease`) in the sequence opens its gate: the goal.
proof fn lemma_a_committed_then_release_serves(w: World, evs: Seq<WEvent>, j: int)
    requires
        inv(w),
        succ_waiting(w),
        w.sgate.inflight < u64::MAX,
        steady(evs),
        w.committed,
        0 <= j < evs.len(),
        evs[j] is SRelease,
    ensures
        serves(run_w(w, evs)),
    decreases succ_rank(w), evs.len(),
{
    lemma_a_steady_step_keeps_the_wait(w, evs[0]);
    lemma_steady_tail(evs);
    if evs[0] is SRelease {
        lemma_every_event_keeps_the_invariant(w, WEvent::SRelease);
        assert(enabled(w, WEvent::SRelease));
        assert(serves(step_or_stay(w, evs[0])));
        lemma_a_serving_persists(step_or_stay(w, evs[0]), evs.skip(1));
    } else {
        assert(evs.skip(1)[j - 1] == evs[j]);
        lemma_a_committed_then_release_serves(step_or_stay(w, evs[0]), evs.skip(1), j - 1);
    }
}

/// Liveness partner of the held successor gate (the refusal of `succ_hold` and of `succ_release` without a COMMIT). Ranking: [`succ_rank`]
/// (a natural: the COMMIT still to be sent, the gate still to be released), lowered by `Commit` and by `SRelease`
/// ([`lemma_a_the_two_ranked_steps_lower_the_rank`]) and raised by no event of a [`steady`] sequence ([`lemma_a_steady_step_keeps_the_wait`]).
/// Under the named axiom FA-commit-delivered (`steady(evs)` and `fair_commit(evs)`, `requires`, never assumed of the result), the run over the
/// environment's events, from any interleaving, ends with the predecessor committed and the recovered gate admitting a write (the write is
/// served). Proof by induction on the sequence. `mut_h_succ_commit_never_opens` (a COMMIT never opens the gate) fails it in Verus.
pub proof fn lemma_a_fair_commit_then_release_reaches_a_write(w: World, evs: Seq<WEvent>)
    requires
        inv(w),
        succ_waiting(w),
        w.sgate.inflight < u64::MAX,
        steady(evs),
        fair_commit(evs),
    ensures
        serves(run_w(w, evs)),
        succ_rank(run_w(w, evs)) == 0,
        enabled(run_w(w, evs), WEvent::SWrite),
    decreases succ_rank(w), evs.len(),
{
    let (i, j) = choose|i: int, j: int| 0 <= i < j < evs.len() && evs[i] is Commit && evs[j] is SRelease;
    lemma_a_steady_step_keeps_the_wait(w, evs[0]);
    lemma_steady_tail(evs);
    if w.committed {
        lemma_a_committed_then_release_serves(w, evs, j);
    } else if evs[0] is Commit {
        lemma_a_the_two_ranked_steps_lower_the_rank(w);
        assert(evs.skip(1)[j - 1] == evs[j]);
        lemma_a_committed_then_release_serves(step_or_stay(w, evs[0]), evs.skip(1), j - 1);
    } else {
        assert(i > 0);
        assert(evs.skip(1)[i - 1] == evs[i]);
        assert(evs.skip(1)[j - 1] == evs[j]);
        assert(fair_commit(evs.skip(1)));
        lemma_a_fair_commit_then_release_reaches_a_write(step_or_stay(w, evs[0]), evs.skip(1));
    }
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
    requires
        !(g.phase is Closed),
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

/// What the successor's fetch of the volume manifest after the cut found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fetch {
    /// The store's manifest was read and parsed: the successor's copy is replaced by it.
    Fetched,
    /// The store has no manifest.
    Absent,
    /// The fetch or the parse failed.
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Takeover {
    /// The successor's cache and manifest are the predecessor's final ones: serve.
    Adopt,
    /// They may be stale: abort the takeover (the predecessor revives), serve nothing.
    Refuse,
}

/// The successor's per-export takeover verdict in spec: its WAL replay reached the predecessor's `last_wal_seq`, and its manifest is the
/// store's (fetched), or the store has none and the successor's own is empty.
#[cfg(not(any(feature = "mut_n10_ignores_replay_seq", feature = "mut_n10_keeps_copy_on_fetch_error")))]
pub open spec fn takeover_spec(replayed_seq: int, snapshot_seq: int, fetch: Fetch, local_manifest_empty: bool) -> Takeover {
    if replayed_seq >= snapshot_seq && (fetch is Fetched || (fetch is Absent && local_manifest_empty)) {
        Takeover::Adopt
    } else {
        Takeover::Refuse
    }
}

/// Mutation: the replay's sequence is never compared with the snapshot's (today: `adopt_snapshot` never compares `last_wal_seq`).
#[cfg(feature = "mut_n10_ignores_replay_seq")]
pub open spec fn takeover_spec(replayed_seq: int, snapshot_seq: int, fetch: Fetch, local_manifest_empty: bool) -> Takeover {
    if fetch is Fetched || (fetch is Absent && local_manifest_empty) { Takeover::Adopt } else { Takeover::Refuse }
}

/// Mutation: a failed manifest fetch keeps the pre-handoff copy (today: `recover_handoff_devices` warns and goes on).
#[cfg(feature = "mut_n10_keeps_copy_on_fetch_error")]
pub open spec fn takeover_spec(replayed_seq: int, snapshot_seq: int, fetch: Fetch, local_manifest_empty: bool) -> Takeover {
    if replayed_seq >= snapshot_seq { Takeover::Adopt } else { Takeover::Refuse }
}

/// `HandoffCoordinator::takeover_exports`' verdict for one export, called with the replay's reached sequence, the snapshot's, the manifest
/// fetch's result and whether the successor's warmed manifest names no pack. Every export, ublk or NBD, takes it.
pub fn takeover_verdict(replayed_seq: u64, snapshot_seq: u64, fetch: Fetch, local_manifest_empty: bool) -> (r: Takeover)
    ensures
        r == takeover_spec(replayed_seq as int, snapshot_seq as int, fetch, local_manifest_empty),
{
    // `mut_h_failed_fetch_is_absent`: a manifest read that failed counts as the store having none.
    let fetch = if cfg!(feature = "mut_h_failed_fetch_is_absent") && matches!(fetch, Fetch::Failed) { Fetch::Absent } else { fetch };
    if cfg!(feature = "mut_n10_ignores_replay_seq") {
        return if matches!(fetch, Fetch::Fetched) || (matches!(fetch, Fetch::Absent) && local_manifest_empty) {
            Takeover::Adopt
        } else {
            Takeover::Refuse
        };
    }
    if cfg!(feature = "mut_n10_keeps_copy_on_fetch_error") {
        return if replayed_seq >= snapshot_seq { Takeover::Adopt } else { Takeover::Refuse };
    }
    if replayed_seq >= snapshot_seq && (matches!(fetch, Fetch::Fetched) || (matches!(fetch, Fetch::Absent) && local_manifest_empty)) {
        Takeover::Adopt
    } else {
        Takeover::Refuse
    }
}

/// P.handoff.glidefs-a-successor-serves-only-a-current-cache-and-manifest: an export is adopted only when the WAL replay reached the
/// predecessor's last sequence and the manifest is the store's current one (or the store has none and the successor's is empty); a failed
/// fetch is never adopted. Liveness partner: a caught-up replay with a fetched manifest is always adopted.
pub proof fn thm_a_successor_serves_only_a_current_cache_and_manifest(replayed: int, snap: int, fetch: Fetch, empty: bool)
    ensures
        takeover_spec(replayed, snap, fetch, empty) is Adopt ==> replayed >= snap && !(fetch is Failed),
        takeover_spec(replayed, snap, fetch, empty) is Adopt ==> (fetch is Fetched || local_empty_when_absent(fetch, empty)),
        (replayed >= snap && fetch is Fetched) ==> takeover_spec(replayed, snap, fetch, empty) is Adopt,
        (replayed >= snap && fetch is Absent && empty) ==> takeover_spec(replayed, snap, fetch, empty) is Adopt,
{
}

pub open spec fn local_empty_when_absent(fetch: Fetch, empty: bool) -> bool {
    fetch is Absent && empty
}

/// Where the handoff failed after the freeze.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Failed {
    /// CUTOVER was not delivered (the send failed): the devices are up and PREDS_DEAD was not sent.
    CutoverSend,
    /// The freeze failed: no gate was cut, nothing was sent past HELLO_ACK/READY, the devices are untouched.
    FreezeFailed,
    /// The cutover step failed: the devices may be dropped (QUIESCED); PREDS_DEAD was not sent.
    CutoverStep,
    /// PREDS_DEAD may have left (the send failed after the cutover): the devices are dropped and the successor may be replaying.
    PredsDeadSend,
    /// The successor failed, timed out or aborted after PREDS_DEAD: the devices are dropped and the successor may be replaying.
    AfterPredsDead,
    /// ALIVE arrived but COMMIT was not delivered (the send failed): the successor holds its gates ([`succ_hold`]) and admits no write until a
    /// COMMIT, so the predecessor reaps it and revives exactly as after `AfterPredsDead`, with no acknowledged write to lose.
    CommitSend,
}

/// What the predecessor does after a failure, and so what it may report.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Abort {
    /// Reopen the gates: the devices were never cut over, so the predecessor serves as before.
    Serve,
    /// Reopen the gates and recover the devices the cutover dropped: the predecessor serves again once they are back.
    Revive,
    /// The successor may still be replaying and was not reaped: the gates stay cut and nothing is served. Fail loud.
    NotServed,
}

/// The devices were never cut over: the failure came before the cutover step.
pub open spec fn devices_untouched(f: Failed) -> bool {
    f is CutoverSend || f is FreezeFailed
}

/// Whether PREDS_DEAD may have reached the successor (from there it may be replaying the WAL tail).
pub open spec fn preds_dead_may_be_sent(f: Failed) -> bool {
    f is PredsDeadSend || f is AfterPredsDead || f is CommitSend
}

/// The `successor_quiet` of [`unfreeze`] for a failure: PREDS_DEAD cannot have been sent, or the successor was reaped.
#[cfg(not(feature = "mut_h_serves_unreaped"))]
pub open spec fn quiet_spec(f: Failed, reaped: bool) -> bool {
    !preds_dead_may_be_sent(f) || reaped
}

/// Mutation: an unreaped successor counts as quiet.
#[cfg(feature = "mut_h_serves_unreaped")]
pub open spec fn quiet_spec(f: Failed, reaped: bool) -> bool {
    true
}

#[cfg(not(any(feature = "mut_h_cutover_send_revives", feature = "mut_h_never_revives")))]
pub open spec fn abort_spec(f: Failed, reaped: bool) -> Abort {
    if !quiet_spec(f, reaped) {
        Abort::NotServed
    } else if devices_untouched(f) {
        Abort::Serve
    } else {
        Abort::Revive
    }
}

/// Mutation: a CUTOVER that never left revives devices that were never cut over.
#[cfg(feature = "mut_h_cutover_send_revives")]
pub open spec fn abort_spec(f: Failed, reaped: bool) -> Abort {
    if !quiet_spec(f, reaped) { Abort::NotServed } else { Abort::Revive }
}

/// Mutation: devices already cut over are reported serving, no revival.
#[cfg(feature = "mut_h_never_revives")]
pub open spec fn abort_spec(f: Failed, reaped: bool) -> Abort {
    if !quiet_spec(f, reaped) { Abort::NotServed } else { Abort::Serve }
}

/// The predecessor's answer to a failure after the freeze, given whether the successor was killed and reaped. Every failure path of
/// `run_protocol` takes it; the production code reopens the gates and revives exactly as it says.
#[allow(clippy::if_same_then_else)] // verus! exec code: branches kept separate to mirror the spec
pub fn abort_verdict(f: Failed, reaped: bool) -> (r: Abort)
    ensures
        r == abort_spec(f, reaped),
{
    let sent = matches!(f, Failed::PredsDeadSend | Failed::AfterPredsDead | Failed::CommitSend);
    let quiet = if cfg!(feature = "mut_h_serves_unreaped") { true } else { !sent || reaped };
    if !quiet {
        Abort::NotServed
    } else if cfg!(feature = "mut_h_never_revives") {
        Abort::Serve
    } else if matches!(f, Failed::CutoverSend | Failed::FreezeFailed) && !cfg!(feature = "mut_h_cutover_send_revives") {
        Abort::Serve
    } else {
        Abort::Revive
    }
}

/// Whether the gates reopen, given the verdict and whether the devices were revived (`revived` is only asked after `Revive`): `Serve` reopens
/// at once (nothing was cut over); `Revive` reopens only once the devices are back (a failed revival leaves the gates cut, so nothing is
/// admitted to devices that are not served); `NotServed` never. The production code opens the gates exactly when this is true.
#[cfg(not(feature = "mut_h_opens_before_revive"))]
pub open spec fn gate_after_spec(a: Abort, revived: bool) -> bool {
    match a {
        Abort::Serve => true,
        Abort::Revive => revived,
        Abort::NotServed => false,
    }
}

/// Mutation: the gates open before the revival is known to have succeeded.
#[cfg(feature = "mut_h_opens_before_revive")]
pub open spec fn gate_after_spec(a: Abort, revived: bool) -> bool {
    match a {
        Abort::Serve => true,
        Abort::Revive => true,
        Abort::NotServed => false,
    }
}

pub fn gate_after(a: Abort, revived: bool) -> (r: bool)
    ensures
        r == gate_after_spec(a, revived),
{
    match a {
        Abort::Serve => true,
        Abort::Revive => revived || cfg!(feature = "mut_h_opens_before_revive"),
        Abort::NotServed => false,
    }
}

/// P.handoff.glidefs-after-a-failure-the-gates-open-only-with-preds-dead-unsent-or-the-successor-reaped-and-the-devices-served: after a
/// failure past the freeze, the predecessor's gates reopen (`gate_after`) only when (1) PREDS_DEAD cannot have been sent or the successor
/// was reaped (`quiet_spec`, the `successor_quiet` of [`unfreeze`], so a reopened cut gate is `Serving`), and (2) either nothing was cut over
/// (`CutoverSend`) or the devices were revived; a failed revival and an unreaped successor leave the gate `Cut`. Liveness partner: a quiet
/// failure with a successful revival (or none needed) always reopens.
///
/// What this does not cover: that a successor whose CUTOVER was not delivered never serves. That holds because the successor replays and
/// serves only after PREDS_DEAD (`successor.rs`, the wait for PREDS_DEAD after CUTOVER, around lines 165-176); `CutoverSend` is quiet
/// because PREDS_DEAD is not sent, so the successor, alive or not, never writes.
pub proof fn thm_after_a_failure_the_gates_open_only_with_preds_dead_unsent_or_the_successor_reaped_and_the_devices_served(f: Failed, reaped: bool, revived: bool, inflight: int)
    ensures
        gate_after_spec(abort_spec(f, reaped), revived) ==> quiet_spec(f, reaped),
        gate_after_spec(abort_spec(f, reaped), revived) ==> reaped || !preds_dead_may_be_sent(f),
        gate_after_spec(abort_spec(f, reaped), revived) ==> (devices_untouched(f) || revived),
        gate_after_spec(abort_spec(f, reaped), revived) ==> unfreeze_spec(Gate { phase: Phase::Cut, inflight: inflight as u64 }, quiet_spec(f, reaped)).phase is Serving,
        abort_spec(f, reaped) is NotServed ==> !gate_after_spec(abort_spec(f, reaped), revived),
        abort_spec(f, reaped) is Serve ==> devices_untouched(f),
        !devices_untouched(f) && quiet_spec(f, reaped) ==> abort_spec(f, reaped) is Revive,
        devices_untouched(f) ==> abort_spec(f, reaped) is Serve,
        // Liveness: a quiet failure with a good revival (or none needed) reopens the gates; a reaped successor is never NotServed.
        (quiet_spec(f, reaped) && (devices_untouched(f) || revived)) ==> gate_after_spec(abort_spec(f, reaped), revived),
        (reaped || !preds_dead_may_be_sent(f)) ==> abort_spec(f, reaped) !is NotServed,
{
}

/// Whether a revival brought every device back: none of the `expected` devices (the exports whose ublk device the predecessor held at the
/// freeze) is `missing` from the server after the recovery. A partial revival is not a revival.
#[cfg(not(feature = "mut_h_partial_revival_ok"))]
pub open spec fn revival_complete_spec(expected: u64, missing: u64) -> bool {
    missing == 0
}

/// Mutation: a revival that brought some devices back counts as served.
#[cfg(feature = "mut_h_partial_revival_ok")]
pub open spec fn revival_complete_spec(expected: u64, missing: u64) -> bool {
    missing < expected || missing == 0
}

pub fn revival_complete(expected: u64, missing: u64) -> (r: bool)
    ensures
        r == revival_complete_spec(expected, missing),
{
    if cfg!(feature = "mut_h_partial_revival_ok") {
        missing < expected || missing == 0
    } else {
        missing == 0
    }
}

/// P.handoff.glidefs-a-revival-is-served-only-when-no-device-is-missing: a revival counts as served (`revival_complete`, the `revived` of
/// `gate_after`) only when no expected device is missing, so the gates reopen only then (`gate_after_spec`, [`thm_after_a_failure_the_gates_open_only_with_preds_dead_unsent_or_the_successor_reaped_and_the_devices_served`]).
/// Liveness partner: a revival with nothing missing always counts.
pub proof fn thm_a_revival_is_served_only_when_no_device_is_missing(expected: u64, missing: u64)
    ensures
        revival_complete_spec(expected, missing) ==> missing == 0,
        missing > 0 ==> !gate_after_spec(Abort::Revive, revival_complete_spec(expected, missing)),
        missing == 0 ==> revival_complete_spec(expected, missing) && gate_after_spec(Abort::Revive, revival_complete_spec(expected, missing)),
{
}

/// What a revival came to: `missing` is `None` when the revival call itself failed, `Some(n)` when it returned and `n` of the `expected` devices
/// are not served. Only a call that returned with nothing missing is a revival; a failed call and a partial one leave the daemon `NotServed`.
#[cfg(not(feature = "mut_h_incomplete_revival_revived"))]
pub open spec fn revival_ended_spec(expected: u64, missing: Option<u64>) -> Ended {
    match missing {
        Some(m) => if revival_complete_spec(expected, m) { Ended::Revived } else { Ended::NotServed },
        None => Ended::NotServed,
    }
}

/// Mutation: a revival that failed or left devices missing counts as revived (the gates reopen over devices nobody serves).
#[cfg(feature = "mut_h_incomplete_revival_revived")]
pub open spec fn revival_ended_spec(expected: u64, missing: Option<u64>) -> Ended {
    Ended::Revived
}

/// `abort_after_freeze`'s outcome for a revival: the one decision between `RevivedFromFailedHandoff` and `NotServed`, and (via `gate_after`) whether
/// the gates reopen. The production code and the handoff model both call it.
pub fn revival_ended(expected: u64, missing: Option<u64>) -> (r: Ended)
    ensures
        r == revival_ended_spec(expected, missing),
{
    if cfg!(feature = "mut_h_incomplete_revival_revived") {
        return Ended::Revived;
    }
    match missing {
        Some(m) => if revival_complete(expected, m) { Ended::Revived } else { Ended::NotServed },
        None => Ended::NotServed,
    }
}

/// P.handoff.glidefs-a-failed-or-partial-revival-is-never-revived: the predecessor reports `Revived` (and `gate_after` reopens its gates)
/// only when the revival call returned and no expected device is missing. Liveness partner: a revival with nothing missing is always `Revived`.
pub proof fn thm_a_failed_or_partial_revival_is_never_revived(expected: u64, missing: Option<u64>)
    ensures
        revival_ended_spec(expected, missing) is Revived ==> missing == Some(0u64),
        missing == Some(0u64) ==> revival_ended_spec(expected, missing) is Revived,
        missing is None ==> revival_ended_spec(expected, missing) is NotServed,
{
}

/// The successor's verdict on its own device recovery (`CrhStrategy::successor_takeover`): it sends ALIVE, and so serves, only when every device
/// the predecessor's snapshot listed was recovered (`missing == 0`). A successor that recovered fewer fails before ALIVE: the predecessor
/// reaps it and revives, so no device is left QUIESCED behind a reported success.
#[cfg(not(feature = "mut_h_partial_recovery_serves"))]
pub open spec fn recover_spec(missing: u64) -> Takeover {
    if missing == 0 { Takeover::Adopt } else { Takeover::Refuse }
}

/// Mutation (today, FINDING-2): a partial recovery is reported ALIVE and served; the missing devices stay QUIESCED.
#[cfg(feature = "mut_h_partial_recovery_serves")]
pub open spec fn recover_spec(missing: u64) -> Takeover {
    Takeover::Adopt
}

pub fn recover_verdict(missing: u64) -> (r: Takeover)
    ensures
        r == recover_spec(missing),
{
    if cfg!(feature = "mut_h_partial_recovery_serves") || missing == 0 { Takeover::Adopt } else { Takeover::Refuse }
}

/// P.handoff.glidefs-a-successor-serves-only-with-every-device-recovered: a successor adopts its recovery (sends ALIVE) only when no device the
/// snapshot listed is missing. Liveness partner: a recovery with nothing missing is always adopted.
pub proof fn thm_a_successor_serves_only_with_every_device_recovered(missing: u64)
    ensures
        recover_spec(missing) is Adopt ==> missing == 0,
        missing == 0 ==> recover_spec(missing) is Adopt,
{
}

/// `finish_attempt`: whether an attempt that did not succeed ends `NotServed` after its last reap. A successor that could not be reaped while the
/// export-set fence is held may still own a WAL slot and be replaying under a resumed export set, so the daemon must not go on serving.
#[cfg(not(feature = "mut_h_unreaped_finish_ok"))]
pub open spec fn finish_not_served_spec(reaped: bool, fence_held: bool) -> bool {
    !reaped && fence_held
}

/// Mutation: an unreaped successor never makes the attempt `NotServed` (the export set resumes beside a live successor).
#[cfg(feature = "mut_h_unreaped_finish_ok")]
pub open spec fn finish_not_served_spec(reaped: bool, fence_held: bool) -> bool {
    false
}

pub fn finish_not_served(reaped: bool, fence_held: bool) -> (r: bool)
    ensures
        r == finish_not_served_spec(reaped, fence_held),
{
    !cfg!(feature = "mut_h_unreaped_finish_ok") && !reaped && fence_held
}

/// P.handoff.glidefs-an-unreaped-successor-under-the-fence-is-not-served: a failed reap while the export-set fence is held is `NotServed`; a
/// reaped successor, or none to guard (no fence), never is. Liveness partner: a reaped successor never makes an attempt `NotServed`.
pub proof fn thm_an_unreaped_successor_under_the_fence_is_not_served(reaped: bool, fence_held: bool)
    ensures
        finish_not_served_spec(reaped, fence_held) ==> !reaped && fence_held,
        (!reaped && fence_held) ==> finish_not_served_spec(reaped, fence_held),
        reaped ==> !finish_not_served_spec(reaped, fence_held),
{
}

/// The `successor_quiet` to pass to `unfreeze` for a failure: the exec form of `quiet_spec`, so the coordinator reopens a gate with the
/// proven answer and never with a literal.
pub fn abort_quiet(f: Failed, reaped: bool) -> (r: bool)
    ensures
        r == quiet_spec(f, reaped),
{
    if cfg!(feature = "mut_h_serves_unreaped") {
        return true;
    }
    !matches!(f, Failed::PredsDeadSend | Failed::AfterPredsDead | Failed::CommitSend) || reaped
}

/// How a handoff ended, from the predecessor's side, when it is about to reset its caches' handoff phase and reopen their flush gates.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ended {
    /// Aborted or failed before the cutover, or a dry run: nothing was cut over and no successor serves.
    Aborted,
    /// The devices were cut over, the successor reaped and the devices revived.
    Revived,
    /// The successor took over: it owns the WAL and the store token from here, and this process is about to exit.
    Succeeded,
    /// Nothing is served and the successor may be replaying.
    NotServed,
}

/// Whether the predecessor reopens its caches' flush gates (and so lets a checkpoint truncate the WAL and a PUT go out) at the end.
#[cfg(not(feature = "mut_h_succeeded_reopens"))]
pub open spec fn end_reopens_spec(e: Ended) -> bool {
    e is Aborted || e is Revived
}

/// Mutation: a handoff that succeeded reopens the predecessor's flush gate while the successor owns the WAL.
#[cfg(feature = "mut_h_succeeded_reopens")]
pub open spec fn end_reopens_spec(e: Ended) -> bool {
    e is Aborted || e is Revived || e is Succeeded
}

pub fn end_reopens(e: Ended) -> (r: bool)
    ensures
        r == end_reopens_spec(e),
{
    matches!(e, Ended::Aborted | Ended::Revived) || (cfg!(feature = "mut_h_succeeded_reopens") && matches!(e, Ended::Succeeded))
}

/// P.handoff.glidefs-a-predecessor-reopens-no-gate-while-a-successor-owns-the-wal: at the end of a handoff the predecessor reopens its flush
/// gates only when no successor owns or may be replaying the WAL (`Aborted`, `Revived`), never after `Succeeded` or `NotServed`: from a reopened
/// flush gate a checkpoint truncates the WAL and a PUT goes out under the fence token the successor adopted, two writers on one export.
/// Liveness partner: an aborted or revived handoff always reopens.
pub proof fn thm_a_predecessor_reopens_no_gate_while_a_successor_owns_the_wal(e: Ended)
    ensures
        end_reopens_spec(e) ==> !(e is Succeeded) && !(e is NotServed),
        (e is Aborted || e is Revived) ==> end_reopens_spec(e),
{
}

/// Whether THIS process reopens its caches' flush gates at the end of a predecessor-side handoff (`HandoffCoordinator::reopen_caches`):
/// [`end_reopens_spec`] AND no successor gate is held in this process (`successor_gates_held`: `hold_gates` ran and `reopen_caches_after_commit`,
/// the one path with the `CommitGoAhead`, has not). The predecessor's `Ended` verdict says nothing of a successor's gates, so without this a
/// predecessor-path call reopens a successor's held flush gates with no go-ahead.
///
/// Mutation `mut_h_held_pred_reopens`: the held flag is ignored (`reopen_caches` as before the split).
#[cfg(not(feature = "mut_h_held_pred_reopens"))]
pub open spec fn pred_reopens_spec(e: Ended, successor_gates_held: bool) -> bool {
    !successor_gates_held && end_reopens_spec(e)
}

#[cfg(feature = "mut_h_held_pred_reopens")]
pub open spec fn pred_reopens_spec(e: Ended, successor_gates_held: bool) -> bool {
    end_reopens_spec(e)
}

pub fn pred_reopens(e: Ended, successor_gates_held: bool) -> (r: bool)
    ensures
        r == pred_reopens_spec(e, successor_gates_held),
{
    (!successor_gates_held || cfg!(feature = "mut_h_held_pred_reopens")) && end_reopens(e)
}

/// P.handoff.glidefs-a-successors-held-flush-gate-reopens-only-with-the-go-ahead: the predecessor-side reopen never reopens while a successor gate is
/// held in the process, whatever `Ended` says (the successor's only path is `reopen_caches_after_commit`, which takes the `CommitGoAhead`).
/// Liveness partner: with nothing held, an aborted or revived handoff reopens (so the split costs the predecessor's revival nothing).
pub proof fn thm_a_held_successor_gate_is_not_reopened_by_the_predecessor_path(e: Ended, held: bool)
    ensures
        held ==> !pred_reopens_spec(e, held),
        (!held && (e is Aborted || e is Revived)) ==> pred_reopens_spec(e, held),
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

    /// `thm_no_put_after_preds_dead`: the flush gate refuses at a frozen or cut gate and admits at a serving one.
    #[test]
    fn a_frozen_or_cut_flush_gate_admits_no_flush() {
        assert_eq!(flush_enter(gate(Phase::Serving, 0)), Some(gate(Phase::Serving, 1)));
        assert_eq!(flush_enter(gate(Phase::Frozen, 0)), None);
        assert_eq!(flush_enter(gate(Phase::Cut, 0)), None);
    }

    /// `thm_a_successor_serves_only_a_current_cache_and_manifest`.
    #[test]
    fn a_successor_adopts_only_a_current_cache_and_manifest() {
        assert_eq!(takeover_verdict(9, 10, Fetch::Fetched, false), Takeover::Refuse, "a replay behind the snapshot");
        assert_eq!(takeover_verdict(10, 10, Fetch::Failed, true), Takeover::Refuse, "a failed manifest fetch");
        assert_eq!(takeover_verdict(10, 10, Fetch::Absent, false), Takeover::Refuse, "no store manifest but a warmed one");
        assert_eq!(takeover_verdict(10, 10, Fetch::Fetched, false), Takeover::Adopt);
        assert_eq!(takeover_verdict(11, 10, Fetch::Absent, true), Takeover::Adopt);
    }

    /// `thm_after_a_failure_the_gates_open_only_with_preds_dead_unsent_or_the_successor_reaped_and_the_devices_served`.
    #[test]
    fn a_failure_is_served_only_by_a_quiet_successor() {
        for reaped in [false, true] {
            assert_eq!(abort_verdict(Failed::CutoverSend, reaped), Abort::Serve);
            assert_eq!(abort_verdict(Failed::CutoverStep, reaped), Abort::Revive);
        }
        assert_eq!(abort_verdict(Failed::PredsDeadSend, false), Abort::NotServed, "told PREDS_DEAD, not reaped");
        assert_eq!(abort_verdict(Failed::AfterPredsDead, false), Abort::NotServed);
        assert_eq!(abort_verdict(Failed::PredsDeadSend, true), Abort::Revive);
        assert_eq!(abort_verdict(Failed::AfterPredsDead, true), Abort::Revive);
    }

    /// `thm_a_predecessor_reopens_no_gate_while_a_successor_owns_the_wal`.
    #[test]
    fn a_predecessor_reopens_no_gate_after_the_successor_took_over() {
        assert!(end_reopens(Ended::Aborted));
        assert!(end_reopens(Ended::Revived));
        assert!(!end_reopens(Ended::Succeeded));
        assert!(!end_reopens(Ended::NotServed));
        assert!(pred_reopens(Ended::Revived, false) && pred_reopens(Ended::Aborted, false));
        assert!(!pred_reopens(Ended::Revived, true) && !pred_reopens(Ended::Aborted, true), "a held successor gate is not reopened by the predecessor path");
        assert!(!pred_reopens(Ended::Succeeded, false) && !pred_reopens(Ended::NotServed, false));
        assert!(abort_quiet(Failed::FreezeFailed, false));
        assert!(!abort_quiet(Failed::PredsDeadSend, false));
    }

    /// `thm_a_revival_is_served_only_when_no_device_is_missing`.
    #[test]
    fn a_revival_with_a_device_missing_is_not_served() {
        assert!(revival_complete(2, 0));
        assert!(revival_complete(0, 0));
        assert!(!revival_complete(2, 1), "one of two missing");
        assert!(!revival_complete(2, 2));
    }

    /// `thm_a_failed_or_partial_revival_is_never_revived`.
    #[test]
    fn only_a_complete_revival_is_revived() {
        assert_eq!(revival_ended(2, Some(0)), Ended::Revived);
        assert_eq!(revival_ended(2, Some(1)), Ended::NotServed, "one of two missing");
        assert_eq!(revival_ended(2, Some(2)), Ended::NotServed);
        assert_eq!(revival_ended(2, None), Ended::NotServed, "the revival call failed");
    }

    /// `thm_a_successor_serves_only_with_every_device_recovered`.
    #[test]
    fn a_successor_with_a_device_missing_is_not_adopted() {
        assert_eq!(recover_verdict(0), Takeover::Adopt);
        assert_eq!(recover_verdict(1), Takeover::Refuse);
        assert_eq!(recover_verdict(2), Takeover::Refuse);
        assert_eq!(recover_verdict(0), Takeover::Adopt);
    }

    /// `thm_an_unreaped_successor_under_the_fence_is_not_served`.
    #[test]
    fn an_unreaped_successor_under_the_fence_is_not_served() {
        assert!(finish_not_served(false, true));
        assert!(!finish_not_served(false, false), "no fence, nothing to resume");
        assert!(!finish_not_served(true, true));
        assert!(!finish_not_served(true, false));
    }

    /// The gates reopen after a revival only if it succeeded; `Serve` at once; `NotServed` never.
    #[test]
    fn the_gates_reopen_only_after_a_good_revival() {
        assert!(gate_after(Abort::Serve, false));
        assert!(gate_after(Abort::Revive, true));
        assert!(!gate_after(Abort::Revive, false), "a failed revival leaves the gates cut");
        assert!(!gate_after(Abort::NotServed, true));
    }
}
