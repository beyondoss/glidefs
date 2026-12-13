//! The harness itself: ambiguity, restarts and the liveness hook, on a world small enough to enumerate.
#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::never_loop,
    clippy::unwrap_used
)]
use glidefs_models::gc::{self, Collector, Job, Role, Writer};
use glidefs_models::harness::{Actor, Bounds, Phase};
use glidefs_models::store::{Body, Key, Store};
use stateright::{Checker, Model};
use std::collections::{HashSet, VecDeque};

/// Every state reachable in `m`, by plain BFS (so the test does not depend on the checker).
fn reachable(m: &gc::Gc) -> Vec<<gc::Gc as Model>::State> {
    let mut seen = HashSet::new();
    let mut q: VecDeque<_> = m.init_states().into();
    let mut all = vec![];
    while let Some(s) = q.pop_front() {
        if !seen.insert(s.clone()) {
            continue;
        }
        let mut acts = vec![];
        m.actions(&s, &mut acts);
        for a in acts {
            if let Some(n) = m.next_state(&s, a) {
                q.push_back(n);
            }
        }
        all.push(s);
    }
    all
}

#[test]
fn a_call_can_land_with_its_reply_lost_or_land_after_its_caller_gave_up_or_never_land() {
    let m = gc::scenario(
        Store::with([(Key::manifest(1), Body::Manifest { packs: 0, fence: 0 })]),
        vec![Writer::new(1, 1, vec![Job::Add(vec![1])])],
        Bounds {
            kills: 1,
            timeouts: 1,
            page: 2,
            liveness: false,
            only_p1: false,
        },
    );
    let all = reachable(&m);
    let abandoned =
        |s: &<gc::Gc as Model>::State| format!("{:?}", s.slots[0].actor).contains("Release(Abort)");
    // Landed, reply lost: the writer has given up on its marker or pack PUT, and the pack is in the store.
    assert!(
        all.iter().any(|s| abandoned(s) && s.store.has_pack(1)),
        "landed with the reply lost"
    );
    // Not landed: it gave up, and the pack is not there.
    assert!(
        all.iter().any(|s| abandoned(s)
            && !s.store.has_pack(1)
            && s.reqs.values().any(|r| r.by.is_none()))
    );
    // Landed late: a request whose caller is gone lands after it.
    assert!(
        all.iter()
            .any(|s| s.slots[0].phase == Phase::Dead && s.reqs.values().any(|r| r.by.is_none())),
        "a killed actor's call stays in flight"
    );
    // And never: a state where the orphan is gone and the pack never appeared.
    assert!(
        all.iter()
            .any(|s| abandoned(s) && !s.store.has_pack(1) && s.reqs.is_empty()),
        "dropped without landing"
    );
}

#[test]
fn every_store_call_is_one_key_or_one_page() {
    // By construction an actor cannot read the store; this checks the calls a whole collector pass makes are the allowed ones.
    let m = gc::scenario(
        Store::with(gc::volume(1, 1 << 0)),
        vec![
            Collector::new(1),
            Writer::new(1, 1, vec![Job::Add(vec![1])]),
        ],
        Bounds {
            kills: 0,
            timeouts: 0,
            page: 1,
            liveness: false,
            only_p1: false,
        },
    );
    for s in reachable(&m).iter() {
        for r in s.reqs.values() {
            use glidefs_models::store::Op::*;
            assert!(matches!(
                r.op,
                Put { .. }
                    | Get { .. }
                    | Delete { .. }
                    | DeleteIfMatch { .. }
                    | MpuStart { .. }
                    | MpuComplete { .. }
                    | ListPage { .. }
            ));
        }
    }
}

#[test]
fn liveness_hook_a_lone_collector_reclaims_an_unnamed_pack_under_a_kill() {
    let m = gc::scenario(
        Store::with([(Key::chunk(0), Body::Pack)]),
        vec![Collector::new(1)],
        Bounds {
            kills: 1,
            timeouts: 0,
            page: 1,
            liveness: true,
            only_p1: false,
        },
    );
    let c = m.checker().spawn_bfs().join();
    println!("liveness: {} unique states", c.unique_state_count());
    for (name, p) in c.discoveries() {
        let last = p.last_state().clone();
        let acts: Vec<String> = p.into_actions().iter().map(|a| format!("{a:?}")).collect();
        panic!(
            "{name}: {acts:#?}\nlast state: {last:#?}\nmoves: {}",
            last.slots[0].actor.moves().len()
        );
    }
    let _: Option<Role> = None;
}
