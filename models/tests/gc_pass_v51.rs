//! `gc_pass::Gc` (K9) against the three repros of `gc_hop_chain.rs`, on the v5.1 layout. Those tests pass while today's collector loses the pack
//! (`bug_repro_*`); here the same scenarios run the new pass, and P1 (no pack a committed root names is missing) must hold in every schedule:
//! the hop chain (V4-REVIEW s2), two evacuations through snapshots (instd's path), a cut in flight (CE-C).
#![allow(clippy::expect_used, clippy::panic, clippy::never_loop, clippy::unwrap_used)]
use glidefs_models::harness::Act;
use glidefs_models::v51;
use stateright::{Checker, Model, Path};

fn label(a: &Act) -> String {
    match a {
        Act::Step(_, _, l) | Act::Land(_, _, _, l) | Act::Timeout(_, l) | Act::Drop(_, l) => l.clone(),
        other => format!("{other:?}"),
    }
}

fn trace(p: Path<<v51::V51 as Model>::State, Act>) -> Vec<String> {
    p.into_actions().iter().enumerate().map(|(i, a)| format!("{:>2}. {}", i + 1, label(a))).collect()
}

fn green(name: &str, m: v51::V51) {
    let c = m.checker().threads(8).spawn_bfs().join();
    println!("{name}: {} unique states, {} generated", c.unique_state_count(), c.state_count());
    for (prop, p) in c.discoveries() {
        panic!("{name}: {prop} is violated:\n{}", trace(p).join("\n"));
    }
}

#[test]
fn the_hop_chain_loses_no_pack() {
    green("hop chain", v51::hop_chain(true));
}

#[test]
fn two_evacuations_through_snapshots_lose_no_pack() {
    green("evacuation chain", v51::evacuation_chain(true));
}

#[test]
fn a_cut_in_flight_when_the_volume_drops_the_pack_loses_no_pack() {
    green("cut in flight", v51::cut_in_flight(true));
}

#[test]
fn a_single_evacuation_loses_no_pack() {
    green("one evacuation", v51::evacuation(true));
}

/// KNOWN GAP, pinned (DESIGN-v5.2-delta T2.2; the cut's give-up is `cut_plan::Phase::Abandon`): a cut whose snapshot PUT times out three times is given
/// up on, and it tombs its slot first, so what lands later is hidden and no owned retry answers it (`a_snapshot_put_given_up_on_is_tombed_before_the_cut_
/// ends`, `kernels/tests/cut_plan.rs`; red under `mut_cut_plan_gives_up_untombed`). But the collector removes a tomb whose snapshot is not in its `s/`
/// listing (`gc_pass::tomb_f`, "orphan tomb"), and the abandoned requests are still in flight: one lands after the tomb is gone, and the retry answers it
/// with no recheck, naming a pack the collector deleted. Every counterexample passes through that tomb's DELETE, which this test asserts. This test PASSES
/// while the loss exists; when the collector keeps a tomb past a landing's last moment, or the retry rechecks what it answers, flip it to `green`.
#[test]
fn a_cut_put_that_lands_after_the_cut_gave_up_and_its_tomb_was_collected_loses_the_pack_expected_red() {
    let c = v51::late_cut_put().checker().threads(8).spawn_bfs().join();
    println!("late cut put: {} unique states, {} generated", c.unique_state_count(), c.state_count());
    let found = c.discovery("P1 no pack a root names is deleted").expect("expected a loss, none found");
    let steps = trace(found);
    println!("COUNTEREXAMPLE ({} steps):\n{}", steps.len(), steps.join("\n"));
    assert!(steps.iter().any(|l| l.contains("DELETE tomb/1")), "the loss needs the collector to remove the tomb first");
}

#[test]
fn controls_a_pass_with_no_chain_loses_no_pack() {
    green("no chain", v51::control_no_chain());
}

/// The Add path with a lost slot (`manifest_publish::restage_plan`, called by the model's adder as production calls it in `restage_after_slot_lost`):
/// a commit that names a new pack races another commit of the head; whichever order, no pack a head names is missing and no acked pack is lost.
#[test]
fn a_lost_slot_restages_and_loses_no_pack() {
    green("slot lost", v51::slot_lost(false));
}

/// A snapshot's seq is its W-cut's published (`head_kernel::cut_slot`), never the node's WAL counter: across a relocation (a fresh counter) no two
/// cuts of a volume share a seq (P7) and each is above the last (P8). Red under `glidefs-kernels/mut_cut_names_by_wal_counter`.
#[test]
fn a_relocated_volume_cuts_above_every_earlier_slot() {
    green("relocated cut", v51::relocated_cut());
}

/// A cut that crashed after its W-cut and is cut again takes a new slot above the crashed one's (P7, P8; red under `mut_cut_names_by_wal_counter`).
#[test]
fn a_crashed_cut_is_cut_again_above_its_slot() {
    green("crashed cut", v51::crashed_cut_is_cut_again());
}

/// Row 1.22 on DynamoDB: a manifest over 8 KB is an `m/` PUT before the head that names it; the collector reads the `m/` with the head (`Dec::Spill`), so
/// the packs only the `m/` names are never deleted (P1), no head names a missing `m/` (P11), and nothing over 8 KB is held inline (P10). Red under
/// `mut_ddb_inline_unbounded` (P10), `mut_delete_pending` (the pending `m/` and pack are deleted: P1, P11).
#[test]
fn a_spilled_commit_names_its_m_first_and_loses_no_pack() {
    green("spilled commit", v51::spilled_commit(false));
}

/// The same flush under 8 KB stays inline: no `m/`.
#[test]
fn a_manifest_under_8_kb_stays_inline() {
    green("inline commit", v51::inline_commit());
}

/// Row 5.9: a wake that finds its `m/` gone re-reads the head and follows it to the new `m/`; LineageLost only if the head still names the missing one (P9).
/// Red under `mut_m404_is_lineage_lost` (a failed re-read is Lost).
#[test]
fn a_wake_whose_m_is_collected_follows_the_head_and_is_never_lost_in_error() {
    green("spill moves", v51::spill_moves());
}

/// A snapshot delete is a tomb (`snapshot_delete::step`, called by the model's deleter as production calls it): racing a fork of the same snapshot, the
/// volume's guest dropping the pack and the collector's pass, no pack a committed root names is missing in any order, and the tombed snapshot is no root.
/// Red under `glidefs-kernels/mut_snapshot_delete_ix_before_tomb` (the deleter asks for the entry first, never the tomb).
#[test]
fn a_snapshot_delete_racing_a_fork_loses_no_pack() {
    green("delete races a fork", v51::delete_races_a_fork(true));
}
