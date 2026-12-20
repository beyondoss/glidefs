//! The hop chain and the cut in flight (`opus-review/V4-REVIEW.txt` s2, CE-C) against the `chunks/` collector `kernels/src/gc_scan.rs` describes: the
//! heads, then the snapshots, then the manifests, a pass record before the second scan and no copy epoch.
//!
//! Every decision of the pass (`scan_after`, `record_begins`, `record_stands`, `gc_action`, `delete_decision`) is a call into `glidefs_kernels`, the
//! functions `cli::gc` runs. Each scenario is green with the real kernels; the order production does not have (a cut without its head's flush lock) fails
//! the scenario, and the old scan order under `--features glidefs-kernels/mut_scan_heads_last` is red in the kernels tests (`kernels/tests/gc_scan.rs`, leg `kernels`) and in Verus, not in this model (`tests/gc_mutants.rs`).
//! What this model leaves to others: a snapshot is removed only by the `p/` pass, whose removal waits for every record open when it first saw the
//! snapshot tombed (`gc_pass::snap_f`; `glidefs/src/cli/gc/pass_tests.rs`: `a_snapshot_waits_for_a_chunks_pass_record`), so no snapshot vanishes
//! while a pass stands on it: the model removes none.
#![allow(clippy::expect_used, clippy::panic, clippy::never_loop, clippy::unwrap_used)]
use glidefs_models::gc::{self, Collector, CutOrder, Forker, Writer};
use glidefs_models::harness::{Act, Bounds};
use glidefs_models::store::{Key, Store};
use stateright::{Checker, Model, Path};

fn label(a: &Act) -> String {
    match a {
        Act::Step(_, _, l) | Act::Land(_, _, _, l) | Act::Timeout(_, l) | Act::Drop(_, l) => l.clone(),
        other => format!("{other:?}"),
    }
}

const P1: &str = "P1 no pack a root names is deleted";

fn trace(p: Path<<gc::Gc as Model>::State, Act>) -> Vec<String> {
    p.into_actions().iter().enumerate().map(|(i, a)| format!("{:>2}. {}", i + 1, label(a))).collect()
}

fn green(name: &str, m: gc::Gc) {
    let c = m.checker().threads(8).spawn_dfs().join();
    println!("{name}: {} unique states, {} generated", c.unique_state_count(), c.state_count());
    for (prop, p) in c.discoveries() {
        panic!("{name}: {prop} is violated: {:#?}", trace(p));
    }
}

fn red(name: &str, m: gc::Gc) {
    let c = m.checker().threads(8).spawn_dfs().join();
    println!("{name}: {} unique states, {} generated", c.unique_state_count(), c.state_count());
    let found = c.discovery(P1).unwrap_or_else(|| panic!("{name}: expected a loss, none found"));
    let steps = trace(found);
    println!("COUNTEREXAMPLE ({} steps) of `{P1}`:", steps.len());
    for l in &steps {
        println!("{l}");
    }
}

#[test]
fn hop_chain_loses_nothing() {
    green("hop chain", gc::hop_chain(true));
}

#[test]
fn two_evacuations_through_snapshots_lose_nothing() {
    green("evacuation chain", gc::evacuation_chain(true));
}

/// CE-C: the cut holds its head's flush lock, so the volume cannot drop the pack before the snapshot is there.
#[test]
fn a_cut_in_flight_when_the_volume_drops_the_pack_loses_nothing() {
    green("cut in flight", gc::cut_in_flight(true));
}

/// A clone cut into a snapshot after the pass listed the snapshots: the pass read the heads first, and the clone's source snapshot stays.
#[test]
fn a_cut_of_a_fresh_clone_loses_nothing() {
    green("fork then cut", gc::fork_then_cut(true));
}

/// A detach's self-tag (a copy of the head under its flush lock) is read in the `manifests/` class, after the heads.
#[test]
fn a_self_tag_then_a_drop_loses_nothing() {
    green("self tag", gc::self_tag_then_drop(true));
}

/// A promote (a copy of a snapshot into `manifests/`) and a fork of the base.
#[test]
fn a_promote_and_a_fork_of_the_base_lose_nothing() {
    green("promote then fork base", gc::promote_then_fork_base(true));
}

#[test]
fn a_single_evacuation_loses_nothing() {
    green("one evacuation", gc::evacuation(false));
}

#[test]
fn controls_a_collector_with_no_chain_loses_nothing() {
    use glidefs_models::gc::Job::{Add, Drop};
    let store = Store::with(gc::volume(1, 1 << 0));
    let actors = vec![Collector::new(1), Writer::new(1, 1, vec![Drop(1 << 0), Add(vec![1, 2])]), gc::Cutter::new(1, 1), Forker::new(Key::snapshot(1), 2).after(2)];
    let m = gc::scenario(store, actors, Bounds { kills: 0, timeouts: 0, page: 2, liveness: false, only_p1: false });
    green("control", m);
}

/// The pass record is lost (a kill, a lost reply) at every step: every claimed pack is kept, never a pack lost. No cutter: a cut's snapshot PUT
/// that is given up on and lands late is a different loss (`a_cut_put_that_lands_after_the_cut_gave_up_..._expected_red`).
#[test]
fn a_lost_record_reply_or_a_kill_loses_nothing() {
    let m = |b: Bounds| gc::scenario(Store::with(gc::volume(1, 1 << 0)), vec![Collector::new(1), Writer::new(1, 1, vec![gc::Job::Drop(1 << 0)])], b);
    green("lost reply", m(Bounds { kills: 0, timeouts: 1, page: 2, liveness: false, only_p1: true }));
    green("kill", m(Bounds { kills: 1, timeouts: 0, page: 2, liveness: false, only_p1: true }));
}

/// KNOWN GAP, not introduced by `gc_scan` and never covered by the copy epoch it replaces: a cut whose snapshot PUT times out is given up on after
/// its retries (`cut_plan` `Retry::GiveUp`, `Done { persisted: false }`), its flush lock is released and the head may drop the pack; the abandoned
/// request can still land afterwards, after the pass listed the snapshots. The epoch moved only after a PUT that answered, so it never fenced
/// this either. This test PASSES while the loss exists; when it is closed, flip it to `green`.
#[test]
fn a_cut_put_that_lands_after_the_cut_gave_up_loses_the_pack_expected_red() {
    let m = gc::scenario(
        Store::with(gc::volume(1, 1 << 0)),
        vec![Collector::new(1), gc::Cutter::new(1, 1), Writer::new(1, 1, vec![gc::Job::Drop(1 << 0)])],
        Bounds { kills: 0, timeouts: 1, page: 2, liveness: false, only_p1: true },
    );
    red("late landing", m);
}

/// The cut does not hold its head's flush lock: the head drops the pack between the cut's read and its landing.
#[test]
fn order_a_cut_without_the_flush_lock_loses_the_pack_expected_red() {
    red("cut unlocked", gc::cut_in_flight_with(CutOrder::Unlocked, true));
}
