//! The live handoff (`models/src/handoff.rs`): H1 one writer, H2 no acknowledged write lost, H3 never stuck, over every interleaving of a
//! predecessor, its successor(s), the guest, the disk, the store's head, the kernel's flock slots and the faults, within the bounds each
//! test names. Every decision is a call into `glidefs-kernels`, so a mutant of a kernel (`--features mut_x`) is a mutant of the model:
//! the tests named in `scripts/gates/mutants.tsv` go red under theirs.
#![allow(clippy::expect_used, clippy::panic, clippy::never_loop, clippy::unwrap_used)]
use glidefs_models::handoff::{Cfg, Handoff};
use stateright::{Checker, Expectation, Model};

const NONE: Cfg = Cfg { writes: 0, packs: 0, kills: 0, power: 0, restarts: 0, attempts: 0, fetch_faults: false, disk_loss: 0, drains: 0 };

/// Run the checker; print the state count; every `always` property must hold (a counterexample is printed as its trace), every
/// `sometimes` property listed in `reach` must be reached.
fn check(name: &str, cfg: Cfg, reach: &[&str]) {
    let props = Handoff { cfg }.properties();
    let c = Handoff { cfg }.checker().threads(8).spawn_dfs().join();
    println!("{name}: {} unique states, {} generated, max depth {}", c.unique_state_count(), c.state_count(), c.max_depth());
    for p in props {
        let found = c.discovery(p.name);
        match p.expectation {
            Expectation::Always | Expectation::Eventually => {
                if let Some(path) = found {
                    let acts: Vec<String> = path.into_actions().iter().enumerate().map(|(i, a)| format!("{:>2}. {a:?}", i + 1)).collect();
                    panic!("{}: {:#?}", p.name, acts);
                }
            }
            Expectation::Sometimes => {
                if reach.contains(&p.name) {
                    assert!(found.is_some(), "{} is not reachable: the scenario is vacuous", p.name);
                }
            }
        }
    }
}

const SUCCEEDS: &str = "a handoff succeeds";
const TWICE: &str = "two handoffs in a row succeed";
const ABORTED: &str = "an aborted handoff leaves the predecessor serving";
const REVIVED: &str = "a failed handoff after the cutover is revived";
const LOUD: &str = "a handoff fails loudly";
const COMMIT_LOST: &str = "a COMMIT that was not delivered is revived over a successor that acknowledged nothing";
const NO_COMMIT: &str = "a successor that got no COMMIT exits holding its gates";
const REFUSED: &str = "a cold open over a lost cache is refused";
const DRAINED: &str = "a drained volume opens on an empty cache";
const COLD: &str = "a cold restart takes the slot of a dead owner";

/// One handoff, guest writes and FLUSH, a pack commit, no faults: the happy path and the aborts the protocol itself takes (timeouts, a
/// refused cut, a failed revival). H1, H2, H3.
#[test]
fn a_handoff_keeps_one_writer_and_loses_no_acked_write() {
    check("one handoff", Cfg { writes: 2, packs: 1, attempts: 1, ..NONE }, &[SUCCEEDS, ABORTED, REVIVED, LOUD]);
}

/// Two handoffs in a row (the successor is the next predecessor), with writes between and after: the second successor takes the slot the
/// first one's parent released.
#[test]
fn h1_two_handoffs_in_a_row_keep_one_writer() {
    check("two handoffs", Cfg { writes: 1, attempts: 2, ..NONE }, &[SUCCEEDS, TWICE, ABORTED]);
}

/// A process killed at any step of one handoff, then a supervisor restart: the dead one's flocks release, a live successor's do not.
#[test]
fn h1_a_kill_at_any_step_leaves_one_writer() {
    check("one handoff, one kill, one restart", Cfg { writes: 1, kills: 1, restarts: 1, attempts: 1, ..NONE }, &[SUCCEEDS, COLD]);
}

/// A cold restart needs both slots: a successor that holds the alternate keeps it out (`wal_lock::claim`, `mut_wal_cold_takes_busy`).
#[test]
fn h1_a_cold_restart_never_runs_beside_a_live_successor() {
    check("cold restart vs successor", Cfg { writes: 1, kills: 1, restarts: 1, attempts: 1, ..NONE }, &[COLD]);
}

/// A power loss at any step: only what a FLUSH covered is owed, and a restart replays it (H2).
#[test]
fn h2_a_power_loss_loses_only_unflushed_writes() {
    check("one handoff, power loss, restart", Cfg { writes: 2, power: 1, restarts: 1, attempts: 1, ..NONE }, &[SUCCEEDS]);
}

/// The successor's manifest read may fail; the takeover refuses it unless the store has no head (`takeover_verdict`,
/// `mut_h_failed_fetch_is_absent`, `mut_n10_keeps_copy_on_fetch_error`).
#[test]
fn h2_a_failed_manifest_read_is_never_adopted() {
    check("manifest read faults", Cfg { writes: 1, packs: 1, attempts: 1, fetch_faults: true, ..NONE }, &[SUCCEEDS]);
}

/// A freeze that cannot cut or flush aborts and the predecessor serves again with every gate open (`unfreeze`,
/// `mut_h_frozen_unfreeze_stuck`).
#[test]
fn h3_an_aborted_freeze_never_leaves_a_gate_frozen() {
    check("aborted freeze", Cfg { writes: 1, packs: 1, attempts: 1, ..NONE }, &[ABORTED]);
}

/// Every fault at once, one handoff: a kill, a power loss, a restart, a failed manifest read, two writes and a pack commit.
#[test]
fn every_fault_in_one_handoff_keeps_the_three_properties() {
    check("one handoff, every fault", Cfg { writes: 3, packs: 2, kills: 2, power: 1, restarts: 1, attempts: 1, fetch_faults: true, disk_loss: 1, drains: 1 }, &[SUCCEEDS, ABORTED, LOUD, COLD, REFUSED]);
}

/// FINDING-1 (fixed). The successor recovers the devices before it sends ALIVE; the guest's writes reach it in between. It used to
/// acknowledge them, and if it then failed (a crash, an error, the predecessor's ALIVE wait expiring) the predecessor reaped it and revived
/// from its own state, which lacks those writes. The successor now holds its write gate from the recovery until the predecessor's COMMIT
/// (`succ_hold`, `succ_release`), which follows ALIVE; the predecessor revives only when COMMIT was not delivered. Every interleaving of the
/// writes with ALIVE, COMMIT, a timeout and a failure keeps H2a (`mut_h_succ_serves_today` is the code before the fix: red).
#[test]
fn h2_an_alive_timeout_never_revives_over_a_write_the_successor_acknowledged() {
    check("alive timeout, writes at any step", Cfg { writes: 2, packs: 1, attempts: 1, ..NONE }, &[SUCCEEDS, REVIVED, COMMIT_LOST, NO_COMMIT]);
}

/// The gate opens only on COMMIT (`succ_release`): a successor that waited out no COMMIT keeps its gates held until it exits
/// (`mut_h_succ_releases_uncommitted`: the gate opens at the failed wait, the successor acknowledges a write, then exits).
#[test]
fn h2_a_successor_without_a_commit_acknowledges_no_write() {
    check("no commit, writes and kills", Cfg { writes: 2, packs: 1, kills: 1, restarts: 1, attempts: 1, ..NONE }, &[SUCCEEDS, NO_COMMIT]);
}

/// Two handoffs in a row with a kill, a restart, a lost manifest read, writes and a pack commit: the widest space the model runs.
#[test]
fn every_fault_in_two_handoffs_keeps_the_three_properties() {
    check("two handoffs, every fault", Cfg { writes: 2, packs: 1, kills: 1, power: 0, restarts: 1, attempts: 2, fetch_faults: true, ..NONE }, &[SUCCEEDS, TWICE, ABORTED, LOUD]);
}

/// Bug 22: the node or its SSD is lost with acknowledged writes unpublished. A cold open over the empty directory decides through
/// `cache_loss::attach_verdict` over the head's mark: refused and loud, never served (H2a), and a volume that was drained first opens (the liveness
/// partner). `mut_cache_loss_today` is main: no mark is set, the open proceeds over an empty cache and a daemon serves with `app < acked` (red).
#[test]
fn h2_a_lost_cache_is_refused_never_served_empty() {
    check("lost cache, restart", Cfg { writes: 2, packs: 1, restarts: 1, disk_loss: 1, drains: 1, ..NONE }, &[REFUSED, DRAINED]);
}

/// The handoff successor shares the predecessor's directory: its takeover's attach is a `Replay`, the mark stays the predecessor's, and a handoff
/// still succeeds with the mark protocol on (a lost cache and a drain in the same run).
#[test]
fn h1_a_successor_takes_over_the_mark_with_the_directory() {
    check("handoff with the writer mark", Cfg { writes: 2, packs: 1, attempts: 1, restarts: 1, disk_loss: 1, drains: 1, ..NONE }, &[SUCCEEDS, REFUSED]);
}
