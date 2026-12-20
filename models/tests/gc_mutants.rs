//! Each test is a scenario in which one decision of the collector, writer or fork is load-bearing: green with the real kernels, red when
//! that decision is mutated (`--features glidefs-kernels/mut_x`, run by `model-run-aws.sh --expect-red`). The harness drives the real
//! kernels, so a mutant of a kernel is a mutant of the model with no second place to edit.
#![allow(clippy::expect_used, clippy::panic, clippy::never_loop, clippy::unwrap_used)]
use glidefs_models::gc::{self, Collector, Job, Writer};
use glidefs_models::harness::Bounds;
use glidefs_models::store::{Body, Key, Store};
use stateright::{Checker, Model};

// DFS, not BFS: the same states are visited (every property is checked on each), but the pending set is a path, not a frontier. The one-kill
// scenario has ~148M states, and a BFS frontier of them does not fit a 16 GB runner.
fn no_property_is_violated(m: gc::Gc) {
    let c = m.checker().threads(8).spawn_dfs().join();
    println!("{} unique states", c.unique_state_count());
    for (name, p) in c.discoveries() {
        let acts: Vec<String> = p.into_actions().iter().map(|a| format!("{a:?}")).collect();
        let acts: Vec<String> = acts.into_iter().enumerate().map(|(i, a)| format!("{:>2}. {a}", i + 1)).collect();
        panic!("{name}: {acts:#?}");
    }
}

const B: Bounds = Bounds { kills: 0, timeouts: 0, page: 2, liveness: false, only_p1: false };

/// A pack in flight (marker, pack, claims, manifest) against a pass: the marker listed after the claim is what keeps the pack
/// (`mut_delete_ignores_marker`: red).
#[test]
fn scenario_a_publish_races_a_collector() {
    let store = Store::with([(Key::manifest(1), Body::Manifest { packs: 0, fence: 0 }), (Key::def(1), Body::Def)]);
    no_property_is_violated(gc::scenario(store, vec![Collector::new(1), Writer::new(1, 1, vec![Job::Add(vec![1, 2])])], B));
}

/// A snapshot keeps the pack its volume dropped (`mut_delete_ignores_snapshots`: red).
#[test]
fn scenario_a_snapshot_outlives_the_blocks_its_volume_overwrote() {
    let store = Store::with(gc::volume(1, 1));
    // The volume drops the pack only once its cut returned: the snapshot is acked before the manifest stops naming the pack.
    let actors = vec![Collector::new(1), gc::Cutter::new(1, 1), Writer::new(1, 1, vec![Job::Drop(1)]).after(1)];
    no_property_is_violated(gc::scenario(store, actors, B));
}

/// The same publish against a pass when one reply is lost on the way back (the claim PUT, a LIST, the delete: each is a place the pass
/// or the writer must act on "ambiguous").
#[test]
fn scenario_one_lost_reply_never_loses_a_pack() {
    let store = Store::with(gc::volume(1, 1));
    let actors = vec![Collector::new(1), Writer::new(1, 1, vec![Job::Add(vec![2, 3]), Job::Drop(1)])];
    no_property_is_violated(gc::scenario(store, actors, Bounds { timeouts: 1, ..B }));
}

/// A kill at any step of either, then a restart.
#[test]
fn scenario_one_kill_never_loses_a_pack() {
    let store = Store::with(gc::volume(1, 1));
    let actors = vec![Collector::new(1), Writer::new(1, 1, vec![Job::Add(vec![2, 3])])];
    no_property_is_violated(gc::scenario(store, actors, Bounds { kills: 1, ..B }));
}

/// A cut lands its snapshot after the pass listed the snapshots, then the volume drops the pack; a fork child of it lands after the heads were
/// listed: the heads are read first, then the snapshots, and the cut's snapshot is the root the pass finds (`mut_scan_heads_last`: the kernel's
/// old order, kernel-side only (`kernels/tests/gc_scan.rs` and Verus); this test has no registered leg, and the model finds no loss because no snapshot is removed here).
#[test]
fn scenario_a_hop_chain_through_snapshots_is_found_by_the_scan_order() {
    no_property_is_violated(gc::hop_chain(true));
}

/// The same through snapshots, as instd evacuates a disk.
#[test]
fn scenario_an_evacuation_chain_is_found_by_the_scan_order() {
    no_property_is_violated(gc::evacuation_chain(true));
}

/// A clone cut into a snapshot after the pass listed the snapshots, and then dropping the pack.
#[test]
fn scenario_a_cut_of_a_fresh_clone_is_found_by_the_scan_order() {
    no_property_is_violated(gc::fork_then_cut(true));
}
