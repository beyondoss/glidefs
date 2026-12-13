//! Two assumptions the review of #284 found: a `Creating` head is reaped only after `CREATING_REAP_MS` (a fork is `Live` or rolled back by then),
//! and a bless scratch is published only before its token's TTL, with the collector reclaiming its markers a margin later. What the model says
//! when each assumption is violated:
//!
//! * a fork whose child head is reaped while it runs fails at its `Live` write (a version-conditional PUT on a head that is gone): no pack a
//!   committed root names is lost (P1), and the fork does not commit. Visible failure, never data loss.
//! * a young `Creating` head is never reaped (P6; red under `mut_creating_reaped_early`).
#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::never_loop,
    clippy::unwrap_used
)]
use glidefs_models::gc::{self, Gate};
use glidefs_models::harness::{Act, Actor};
use glidefs_models::v51::{self, V51};
use stateright::{Checker, Model, Path};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

fn trace(p: Path<<V51 as Model>::State, Act>) -> Vec<String> {
    p.into_actions()
        .iter()
        .enumerate()
        .map(|(i, a)| format!("{:>2}. {a:?}", i + 1))
        .collect()
}

#[test]
fn a_fork_whose_child_head_is_reaped_fails_visibly_and_loses_no_pack() {
    // Slots: 0 collector, 1 cut, 2 fork, 3 writer, 4 reaper.
    let seen = Arc::new(AtomicBool::new(false));
    let probe = Arc::clone(&seen);
    let c = v51::slow_fork_reaped()
        .checker()
        .threads(8)
        .visitor(move |path: Path<<V51 as Model>::State, Act>| {
            let w = path.last_state();
            if w.slots[4].actor.reaped()
                && w.slots[2].actor.finished()
                && !w.slots[2].actor.committed()
            {
                probe.store(true, Ordering::Relaxed);
            }
        })
        .spawn_bfs()
        .join();
    println!("slow fork reaped: {} unique states", c.unique_state_count());
    for (prop, p) in c.discoveries() {
        panic!("{prop} is violated:\n{}", trace(p).join("\n"));
    }
    assert!(
        seen.load(Ordering::Relaxed),
        "the model must reach a fork reaped mid-run that then failed (else the scenario proves nothing)"
    );
}

#[test]
fn a_young_creating_head_is_never_reaped() {
    let c = v51::young_fork_not_reaped()
        .checker()
        .threads(8)
        .spawn_bfs()
        .join();
    println!("young fork: {} unique states", c.unique_state_count());
    for (prop, p) in c.discoveries() {
        panic!("{prop} is violated:\n{}", trace(p).join("\n"));
    }
}

fn gc_trace(p: Path<<gc::Gc as Model>::State, Act>) -> Vec<String> {
    p.into_actions()
        .iter()
        .enumerate()
        .map(|(i, a)| format!("{:>2}. {a:?}", i + 1))
        .collect()
}

fn bless_run(last: u8, gate: Gate) -> (usize, Vec<(&'static str, Vec<String>)>) {
    let c = gc::bless_against_collector(last, gate)
        .checker()
        .threads(8)
        .spawn_bfs()
        .join();
    let found = c
        .discoveries()
        .into_iter()
        .map(|(n, p)| (n, gc_trace(p)))
        .collect();
    (c.unique_state_count(), found)
}

/// While the PUT lands before the collector may reclaim the scratch's markers (clock never reaches instant 4: the margin holds), a bless that
/// passed its check publishes a base whose packs exist, and one that did not refuses and leaves its pack unnamed: no root names a missing pack.
#[test]
fn a_bless_publish_that_lands_inside_the_margin_loses_no_pack() {
    for gate in [Gate::BeforeGet, Gate::BeforePut] {
        let (n, found) = bless_run(3, gate);
        println!("bless {gate:?}, clock to 3: {n} unique states");
        assert!(found.is_empty(), "{gate:?}: {found:#?}");
    }
}

/// The gap the #304 model found, closed. The check passes at instant 1, the PUT (after the base's read, or alone) is still in flight when the clock
/// reaches the collector's reclaim instant, and the collector reclaims the scratch's marker and deletes the pack. What the model found then was the
/// PUT landing and naming the deleted pack. Now the bless PUT is `If-Match` on the claim it holds on the base name, and the collector deletes that claim
/// BEFORE it reclaims the marker (`promote_base::reap_verdict`): the PUT that lands after is refused, so no root ever names the deleted pack (P1).
/// The visitor asserts the trace the old counterexample ended in is still reached, and now ends so: the late PUT refused, the pack deleted, no base
/// names it. Red under `mut_bless_put_plain` (the PUT is unconditional: it lands over the reaped name and names the deleted pack).
#[test]
fn a_bless_publish_that_lands_after_the_margin_is_refused_and_no_base_names_the_deleted_pack() {
    use glidefs_models::store::{Body, Key};
    for gate in [Gate::BeforeGet, Gate::BeforePut] {
        let seen = Arc::new(AtomicBool::new(false));
        let probe = Arc::clone(&seen);
        let c = gc::bless_against_collector(4, gate)
            .checker()
            .threads(8)
            .visitor(move |path: Path<<gc::Gc as Model>::State, Act>| {
                let w = path.last_state();
                let bless = &w.slots[2].actor;
                let named = w
                    .store
                    .get(&Key::manifest(gc::BLESS_BASE))
                    .map_or(0, |o| o.body.names());
                let clock_at_4 = matches!(
                    w.store.get(&Key::clock()).map(|o| &o.body),
                    Some(Body::Clock(4))
                );
                if clock_at_4
                    && bless.bless_refused_and_ended()
                    && !w.store.has_pack(1)
                    && named == 0
                {
                    probe.store(true, Ordering::Relaxed);
                }
            })
            .spawn_bfs()
            .join();
        println!(
            "bless {gate:?}, clock to 4: {} unique states",
            c.unique_state_count()
        );
        for (prop, p) in c.discoveries() {
            panic!("{gate:?}: {prop} is violated:\n{}", gc_trace(p).join("\n"));
        }
        assert!(
            seen.load(Ordering::Relaxed),
            "{gate:?}: the model must reach the late PUT refused with the pack deleted (else the scenario proves nothing)"
        );
    }
}
