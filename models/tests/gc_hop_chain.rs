//! The hop chain and the cut in flight (`opus-review/V4-REVIEW.txt` s2, CE-C) against the collector Theorem H describes (`kernels/src/gc_hop.rs`).
//!
//! Every decision of the pass (`relist_next`, `needs_reread`, `epoch_stable`, `epoch_token`) is a call into `glidefs_kernels::gc_hop`, the
//! functions `cli::gc`, the content store and the router run. Each scenario is green with the real kernels; the same scenario is red under the
//! kernel mutant that restores today's collector (`tests/gc_mutants.rs`: `mut_hop_no_relist`, `mut_hop_today`) and under each order of
//! calls production does not have (the `order_*` tests below, which PASS when the counterexample is found).
//! `origin/main`'s collector (the `gfs-stateright` branch, #253) is red on the first three: its `bug_repro_*` tests print the traces.
#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::never_loop,
    clippy::unwrap_used
)]
use glidefs_models::gc::{self, Collector, CutOrder, Forker, Writer};
use glidefs_models::harness::{Act, Bounds};
use glidefs_models::store::{Key, Store};
use stateright::{Checker, Model, Path};

fn label(a: &Act) -> String {
    match a {
        Act::Step(_, _, l) | Act::Land(_, _, _, l) | Act::Timeout(_, l) | Act::Drop(_, l) => {
            l.clone()
        }
        other => format!("{other:?}"),
    }
}

const P1: &str = "P1 no pack a root names is deleted";

fn trace(p: Path<<gc::Gc as Model>::State, Act>) -> Vec<String> {
    p.into_actions()
        .iter()
        .enumerate()
        .map(|(i, a)| format!("{:>2}. {}", i + 1, label(a)))
        .collect()
}

fn green(name: &str, m: gc::Gc) {
    let c = m.checker().threads(8).spawn_bfs().join();
    println!(
        "{name}: {} unique states, {} generated",
        c.unique_state_count(),
        c.state_count()
    );
    for (prop, p) in c.discoveries() {
        panic!("{name}: {prop} is violated: {:#?}", trace(p));
    }
}

fn red(name: &str, m: gc::Gc) {
    let c = m.checker().threads(8).spawn_bfs().join();
    println!(
        "{name}: {} unique states, {} generated",
        c.unique_state_count(),
        c.state_count()
    );
    let found = c
        .discovery(P1)
        .unwrap_or_else(|| panic!("{name}: expected a loss, none found"));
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

/// The cut that needs the epoch: a clone cut into a snapshot after the pass listed the snapshots.
#[test]
fn a_cut_of_a_fresh_clone_loses_nothing() {
    green("fork then cut", gc::fork_then_cut(true));
}

#[test]
fn a_snapshot_tagged_then_deleted_loses_nothing() {
    green("tag of a cut", gc::tag_of_a_cut(true));
}

#[test]
fn a_single_evacuation_loses_nothing() {
    green("one evacuation", gc::evacuation(false));
}

#[test]
fn controls_a_collector_with_no_chain_loses_nothing() {
    use glidefs_models::gc::Job::{Add, Drop};
    let store = Store::with(gc::volume(1, 1 << 0));
    let actors = vec![
        Collector::new(1),
        Writer::new(1, 1, vec![Drop(1 << 0), Add(vec![1, 2])]),
        Forker::new(Key::manifest(1), 2),
    ];
    let m = gc::scenario(
        store,
        actors,
        Bounds {
            kills: 0,
            timeouts: 0,
            page: 2,
            liveness: false,
            only_p1: false,
        },
    );
    green("control", m);
}

/// The cut moves the epoch before its snapshot lands: a pass that reads the epoch in between trusts a scan that missed the snapshot.
#[test]
fn order_a_cut_that_bumps_before_it_lands_loses_the_pack_expected_red() {
    red(
        "bump before land",
        gc::fork_then_cut_with(CutOrder::BumpBeforeLand, false, true),
    );
}

/// The cut does not hold its head's flush lock: the head drops the pack between the cut's read and its landing.
#[test]
fn order_a_cut_without_the_flush_lock_loses_the_pack_expected_red() {
    red(
        "cut unlocked",
        gc::cut_in_flight_with(CutOrder::Unlocked, true),
    );
}

/// The pass reads the epoch after its scan's LISTs: a cut that landed during the scan has already moved it.
#[test]
fn order_a_pass_that_reads_the_epoch_late_loses_the_pack_expected_red() {
    red(
        "epoch late",
        gc::fork_then_cut_with(CutOrder::Production, true, true),
    );
}
