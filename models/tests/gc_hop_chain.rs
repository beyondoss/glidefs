//! Today's collector against the hop chain (`opus-review/V4-REVIEW.txt` s2, CE-C): the harness finds the data loss as a counterexample.
//!
//! `bug_repro_*` is a test that PASSES while the bug exists: it asserts the checker finds the counterexample, prints the trace, and
//! fails the day today's collector stops losing the pack (then it is deleted, and `controls_*` and the v5 models take over).
//! The controls show the harness is not simply red: the same collector with the same writers and no chain loses nothing.
#![allow(clippy::expect_used, clippy::panic, clippy::never_loop, clippy::unwrap_used)]
use glidefs_models::gc::{self, Collector, Forker, Job, Writer};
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

#[test]
fn bug_repro_todays_gc_deletes_a_pack_a_clone_of_a_clone_names_expected_red_today() {
    let m = gc::hop_chain(true);
    let c = m.checker().threads(8).spawn_bfs().join();
    let found = c.discovery(P1).expect("today's collector loses the pack: the harness must find the hop chain (V4-REVIEW s2)");
    println!("states: {} unique, {} generated", c.unique_state_count(), c.state_count());
    let steps = trace(found);
    println!("COUNTEREXAMPLE ({} steps) of `{P1}`:", steps.len());
    for l in &steps {
        println!("{l}");
    }
    // Only the data-loss property is red: nothing else in the harness is falsely broken by the same schedule.
    for other in ["P2 no acked write is lost", "P3 at most one live writer per token", "P5 counters are monotone"] {
        assert!(c.discovery(other).is_none(), "{other} is violated: {:?}", c.discovery(other).map(trace));
    }
}

#[test]
fn bug_repro_two_evacuations_through_snapshots_delete_a_pack_instd_names_expected_red_today() {
    // instd's path (V4-REVIEW s2, last paragraph): cut S from V, fork S into C, purge V (which deletes V's manifest and S); the same
    // again from C into D. One evacuation per scan of the collector.
    let c = gc::evacuation_chain(true).checker().threads(8).spawn_bfs().join();
    println!("evacuation chain: {} unique states, {} generated", c.unique_state_count(), c.state_count());
    let found = c.discovery(P1).expect("two evacuations, one in each scan, lose the pack (V4-REVIEW s2)");
    let steps = trace(found);
    println!("COUNTEREXAMPLE ({} steps) of `{P1}`:", steps.len());
    for l in &steps {
        println!("{l}");
    }
}

#[test]
fn a_cut_in_flight_when_the_volume_drops_the_pack_loses_nothing_the_flush_lock_holds_the_head() {
    // V4-REVIEW CE-C: a cut (`put_snapshot`) checks no claim and no fence, and its PUT lands after the collector's scans looked. But the cut
    // holds its head's flush lock from its read to its landing (`snapshot_owned`), so the volume cannot drop the pack before the snapshot is
    // there: the pass's second LIST of the snapshots (it starts after the first scan has read the head) finds it. The harness once ran the
    // cut without the lock and "found" a loss (869 states); the lock is production's, and the schedule is not reachable.
    let c = gc::cut_in_flight(true).checker().threads(8).spawn_bfs().join();
    println!("cut in flight: {} unique states", c.unique_state_count());
    for (name, p) in c.discoveries() {
        panic!("{name} is violated: {:?}", trace(p));
    }
}

#[test]
fn bug_repro_a_cut_of_a_clone_the_scan_did_not_see_deletes_a_pack_expected_red_today() {
    // The cut that is reachable: a fork lands after the pass's LIST of the manifests, the clone is cut into a snapshot after its LIST of the
    // snapshots and then drops the pack. A re-LIST of the manifests cannot find a snapshot: only a mark the cut leaves can.
    let c = gc::fork_then_cut(true).checker().threads(8).spawn_bfs().join();
    println!("fork then cut: {} unique states, {} generated", c.unique_state_count(), c.state_count());
    let found = c.discovery(P1).expect("a cut of a fresh clone loses the pack");
    let steps = trace(found);
    println!("COUNTEREXAMPLE ({} steps) of `{P1}`:", steps.len());
    for l in &steps {
        println!("{l}");
    }
}

#[test]
fn a_single_evacuation_loses_nothing() {
    let c = gc::evacuation(false).checker().threads(8).spawn_bfs().join();
    println!("one evacuation: {} unique states", c.unique_state_count());
    for (name, p) in c.discoveries() {
        panic!("{name} is violated: {:?}", trace(p));
    }
}

#[test]
fn controls_a_collector_with_no_chain_loses_nothing() {
    // The same collector, a writer that drops the pack and one that publishes a new one, a single fork: no hop chain.
    let store = Store::with(gc::volume(1, 1 << 0));
    let actors = vec![
        Collector::new(1),
        Writer::new(1, 1, vec![Job::Drop(1 << 0), Job::Add(vec![1, 2])]),
        Forker::new(Key::manifest(1), 2),
    ];
    let m = gc::scenario(store, actors, Bounds { kills: 0, timeouts: 0, page: 2, liveness: false, only_p1: false });
    let c = m.checker().threads(8).spawn_bfs().join();
    println!("control: {} unique states", c.unique_state_count());
    for (name, p) in c.discoveries() {
        panic!("{name} is violated: {:?}", trace(p));
    }
}
