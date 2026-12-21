//! The live handoff (`models/src/handoff.rs`): H1 one writer, H2 no acknowledged write lost, H3 never stuck, over every interleaving of a
//! predecessor, its successor(s), the guest, the disk, the store's head, the kernel's flock slots and the faults, within the bounds each
//! test names. Every decision is a call into `glidefs-kernels`, so a mutant of a kernel (`--features mut_x`) is a mutant of the model:
//! the tests named in `scripts/gates/mutants.tsv` go red under theirs.
#![allow(clippy::expect_used, clippy::panic, clippy::never_loop, clippy::unwrap_used)]
use glidefs_models::handoff::{Cfg, Handoff};
use stateright::{Checker, Expectation, Model};

const NONE: Cfg = Cfg { writes: 0, packs: 0, kills: 0, power: 0, restarts: 0, attempts: 0, fetch_faults: false, lock_faults: false, recover_faults: false, no_alive_timeout: false, disk_loss: 0, drains: 0, commit_err_after_delivery: false, wake: false, foreigns: 0, redecide: false, fence_reuses_first_read: false };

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
const LATE_COMMIT: &str = "a COMMIT delivered, then the successor's wait expired: it fails loudly";
const COMMIT_ERR: &str = "a COMMIT delivered and the send then failed";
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
    check("one handoff, every fault", Cfg { writes: 3, packs: 2, kills: 2, power: 1, restarts: 1, attempts: 1, fetch_faults: true, lock_faults: true, recover_faults: true, disk_loss: 1, drains: 1, ..NONE }, &[SUCCEEDS, ABORTED, LOUD, COLD, REFUSED]);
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

/// H3c: the successor's wait for COMMIT may expire with nothing received, also when the predecessor delivered COMMIT a moment later and
/// exited. The wait then ends in an error (`commit_wait`), the successor exits with its gate held and its devices released: the export fails
/// loudly and a restart serves it. `mut_h_late_commit_silent` (the wait returns Ok with the gate held) is red on H3c.
#[test]
fn h3_a_commit_wait_that_expires_after_a_delivered_commit_fails_loudly() {
    check("late commit", Cfg { writes: 1, kills: 1, restarts: 1, attempts: 1, ..NONE }, &[SUCCEEDS, NO_COMMIT, LATE_COMMIT]);
}

/// Over-approximation of production (`Cfg::commit_err_after_delivery`): the COMMIT send returns an error after the datagram was delivered.
/// Production cannot take this step (named axiom E-seqpacket-atomic: SEQPACKET `send` queues the whole datagram or nothing, `predecessor.rs::send_one`), so the successor
/// that holds COMMIT is never reaped and revived over. The model takes it anyway: the predecessor reaps and revives, the reap kills the
/// successor before the gates reopen, so H1 and H2 hold. NOT covered: a write the successor acknowledges in the window between the delivered
/// COMMIT and the kill (the model, like the code's `reaping` abstraction, takes no successor step once the abort began); only the atomicity of
/// the send excludes it.
#[test]
fn h1_a_commit_send_error_after_delivery_keeps_one_writer() {
    check("commit err after delivery", Cfg { writes: 2, packs: 1, attempts: 1, commit_err_after_delivery: true, ..NONE }, &[SUCCEEDS, REVIVED, COMMIT_ERR]);
}

/// Two handoffs in a row with a kill, a power loss, a restart, a lost manifest read, a partial device recovery, writes and a pack commit: the widest
/// space the model runs. Not combined here (the bound, see `models/ARCHITECTURE.md`): foreign lockfiles (`lock_faults`, covered by
/// `h1_a_foreign_lockfile_never_admits_a_second_daemon`) and a second kill.
#[test]
fn every_fault_in_two_handoffs_keeps_the_three_properties() {
    check("two handoffs, every fault", Cfg { writes: 2, packs: 1, kills: 1, power: 1, restarts: 1, attempts: 2, fetch_faults: true, recover_faults: true, ..NONE }, &[SUCCEEDS, TWICE, ABORTED, LOUD]);
}

/// FINDING-2. The successor recovers the predecessor's ublk devices and sends ALIVE with the number it recovered; the predecessor never compared it
/// with the number the snapshot listed, so a successor that recovered fewer devices (or none) was served and the rest stayed QUIESCED behind a
/// handoff reported as a success. `recover_verdict` refuses it before ALIVE: the successor exits, the predecessor reaps it and revives
/// (`mut_h_partial_recovery_serves` is the code before the fix: red on H3, a successor that serves with a device nobody serves).
#[test]
fn h3_a_partial_device_recovery_is_never_served() {
    check("partial device recovery", Cfg { writes: 1, packs: 1, attempts: 1, recover_faults: true, ..NONE }, &[SUCCEEDS, REVIVED]);
}

/// A lockfile that is not the one the daemon opened (replaced, linked, on another device) is `Busy` (`wal_lock::observe`): a cold start and a
/// passive open are refused, never admitted beside another daemon.
#[test]
fn h1_a_foreign_lockfile_never_admits_a_second_daemon() {
    check("foreign lockfiles", Cfg { writes: 1, kills: 1, restarts: 1, attempts: 1, lock_faults: true, ..NONE }, &[SUCCEEDS, COLD]);
}

/// H3 is not vacuous: with no timeout and no EOF on the predecessor's wait for ALIVE, a successor that dies leaves the predecessor waiting with
/// its gates cut, and the checker reports it. (Passes when it finds the stuck state; the protocol tests above keep the timeout.)
#[test]
fn order_h3_a_wait_without_a_timeout_is_stuck() {
    let cfg = Cfg { attempts: 1, no_alive_timeout: true, ..NONE };
    let c = Handoff { cfg }.checker().threads(8).spawn_dfs().join();
    println!("no alive timeout: {} unique states", c.unique_state_count());
    assert!(c.discovery("H3 never stuck: where nothing can move, the gates are open and the device served, or the failure was raised").is_some(), "the control found no stuck wait: H3 is vacuous");
}

/// Every step of the model is a row of `CORRESPONDENCE.md` and every `Ho*` row is a step: a depth-first walk of a small space takes every action
/// at least once and the set of production lines it stands for is exactly the table's.
#[test]
fn every_step_is_a_correspondence_row_and_every_row_is_a_step() {
    use glidefs_models::correspondence::{Site, ALL};
    use std::collections::HashSet;
    let cfg = Cfg { writes: 1, packs: 1, kills: 1, power: 1, restarts: 1, attempts: 1, fetch_faults: true, recover_faults: true, disk_loss: 1, drains: 1, wake: true, foreigns: 1, ..NONE };
    let m = Handoff { cfg };
    let rows: HashSet<Site> = ALL.iter().copied().filter(|s| s.id().starts_with("Ho")).collect();
    let mut seen: HashSet<Site> = HashSet::new();
    let mut visited: HashSet<glidefs_models::handoff::State> = HashSet::new();
    let mut stack = m.init_states();
    while let Some(s) = stack.pop() {
        if !visited.insert(s.clone()) {
            continue;
        }
        let mut acts = vec![];
        m.actions(&s, &mut acts);
        for a in acts {
            let site = a.site();
            assert!(rows.contains(&site), "{a:?} stands for {site:?}, which is no Ho row of CORRESPONDENCE.md");
            seen.insert(site);
            if let Some(n) = m.next_state(&s, a) {
                stack.push(n);
            }
        }
        if seen == rows {
            return;
        }
    }
    let mut missing: Vec<_> = rows.difference(&seen).map(|s| s.id()).collect();
    missing.sort();
    panic!("rows no step stands for: {missing:?}");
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

/// The head's version, as production's: bug 31 and bug 32 live in the steps between a read and its CAS, so an attach is those steps (`Act::AttRead`,
/// `AttDecide`, `AttCas`), each on the production fns, and a lost CAS reads again.
///
/// Bug 31 (glidefs#436): a wake's open seizes the head (sets mark M), then the fence attach decides on the read the route took BEFORE the open (mark 0),
/// mints a second id, and its CAS on that read's version is lost; the re-read shows M and the kept mark is refused `MarkHeld`.
/// `order_h6_*` below is the code before #436 (glidefs `mut_fence_decides_on_stale_read`: `router.rs` reuses `first`): red.
#[test]
fn h6_a_wake_attaches_twice_and_is_never_refused() {
    check("wake, drained volume", Cfg { restarts: 1, drains: 1, wake: true, redecide: false, ..NONE }, &["a wake attaches twice and serves"]);
}

/// Production's redecide choice: `HeadRegister::attach_marked` after a lost CAS re-reads but keeps the verdict and mark decided on the first read (`false`);
/// the fix on branch `redecide` decides again over the re-read (`true`, set below when it lands).
const PRODUCTION_REDECIDES: bool = false;

/// Bug 32 (open, branch `redecide`): a replay (verdict `Replay`, mark 0) whose CAS is lost to another node's attach keeps mark 0 over the re-read, so it seizes
/// over the foreign mark and the daemon serves with a directory that does not own the head's mark (H5). EXPECTED RED on main today: this test passes
/// because the checker finds the counterexample. When `redecide` merges, set `PRODUCTION_REDECIDES` to true, delete this test and
/// `h5_a_lost_cas_decides_again_over_a_foreign_mark` becomes the green protocol test (it already passes with `redecide: true`).
#[test]
fn expected_red_h5_a_lost_cas_keeping_the_verdict_adopts_over_a_foreign_mark() {
    if PRODUCTION_REDECIDES {
        return;
    }
    let cfg = Cfg { kills: 1, restarts: 1, foreigns: 1, wake: true, redecide: false, ..NONE };
    let c = Handoff { cfg }.checker().threads(8).spawn_dfs().join();
    let h5 = "H5 a writer's directory owns the head's mark: an attach set it, only a drain clears it";
    println!("bug 32 on main: {} unique states, H5 counterexample: {}", c.unique_state_count(), c.discovery(h5).is_some());
    assert!(c.discovery(h5).is_some(), "the model no longer adopts over a foreign mark with the verdict kept: is `attach_marked` re-deciding?");
}

/// The fix's side: with the verdict decided again over the re-read, a foreign attach in the window is never adopted over (H5) and nothing this node alone
/// did is refused (H6).
#[test]
fn h5_a_lost_cas_decides_again_over_a_foreign_mark() {
    check("wake, foreign attach in the window, redecide", Cfg { kills: 1, restarts: 1, foreigns: 1, wake: true, redecide: true, ..NONE }, &["a lost CAS re-reads the head"]);
}

/// The window itself, and every other fault with the attach split: a drain, a lost directory, a wake, a foreign attach, a kill.
#[test]
fn every_fault_with_a_split_attach_keeps_the_properties() {
    check("split attach, every fault", Cfg { writes: 1, kills: 1, restarts: 2, disk_loss: 1, drains: 1, wake: true, foreigns: 1, redecide: true, ..NONE }, &["a wake attaches twice and serves"]);
}

/// The control for the test above: the fence attach on the route's read, as before #436 (`Cfg::fence_reuses_first_read`, the model's twin of glidefs
/// `mut_fence_decides_on_stale_read`). The wake is refused `MarkHeld`: H6 is red. (Passes when it finds the counterexample.)
#[test]
fn order_h6_a_fence_on_the_routes_stale_read_is_refused_mark_held() {
    let cfg = Cfg { restarts: 1, drains: 1, wake: true, redecide: false, fence_reuses_first_read: true, ..NONE };
    let c = Handoff { cfg }.checker().threads(8).spawn_dfs().join();
    let h6 = "H6 an attach over a head only this node touched is never refused";
    let path = c.discovery(h6).expect("the control found no refused wake: H6 is vacuous");
    println!("wake on the stale read: {:?}", path.into_actions());
}
