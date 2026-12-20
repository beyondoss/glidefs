//! `gc_pass::Gc` (K9) against the three repros of `gc_scan_chain.rs`, on the v5.1 layout. Those tests pass while today's collector loses the pack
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
    let c = m.checker().threads(8).spawn_dfs().join();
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

/// DESIGN-v5.2-delta T2.2: a cut whose snapshot PUT times out three times is given up on (it tombs its slot first, `cut_plan::Phase::Abandon`), and the
/// abandoned requests are still in flight. The collector may remove that tomb (an orphan: `gc_pass::tomb_f`) and one request then land unhidden, after the
/// collector deleted the pack the head dropped. The owned retry answers a snapshot with no index entry only after its recheck committed (`cut_plan::retry_plan`,
/// `cut_recheck`), and the head has moved: it tombs the snapshot and cuts again, so no root names the missing pack (P1). unswept (no registered leg yet)
/// `glidefs-kernels/mut_cut_plan_retry_answers_unchecked`.
#[test]
fn a_cut_put_that_lands_after_the_cut_gave_up_and_its_tomb_was_collected_loses_no_pack() {
    green("late cut put", v51::late_cut_put());
}

/// The same retry after a cut that crashed (was killed) between its snapshot PUT and its index entry: the snapshot is there, untombed, with no entry, and the
/// head has moved on. Without the recheck the retry would answer it. unswept (no registered leg yet) `glidefs-kernels/mut_cut_plan_retry_answers_unchecked`.
#[test]
fn a_cut_that_crashed_before_its_index_entry_loses_no_pack() {
    green("crash before index", v51::crash_before_index());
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

/// A cut that crashed after its W-cut and is cut again takes a new slot above the crashed one's (P7, P8; unswept (no registered leg yet) `mut_cut_names_by_wal_counter`).
#[test]
fn a_crashed_cut_is_cut_again_above_its_slot() {
    green("crashed cut", v51::crashed_cut_is_cut_again());
}

/// Row 1.22 on DynamoDB: a manifest over 8 KB is an `m/` PUT before the head that names it; the collector reads the `m/` with the head (`Dec::Spill`), so
/// the packs only the `m/` names are never deleted (P1), no head names a missing `m/` (P11), and nothing over 8 KB is held inline (P10). unswept (no registered leg yet)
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
/// unswept (no registered leg yet) `mut_m404_is_lineage_lost` (a failed re-read is Lost).
#[test]
fn a_wake_whose_m_is_collected_follows_the_head_and_is_never_lost_in_error() {
    green("spill moves", v51::spill_moves());
}

/// A snapshot delete is a tomb (`snapshot_delete::step_go`, called by the model's deleter as production calls it): racing a fork of the same snapshot, the
/// volume's guest dropping the pack and the collector's pass, no pack a committed root names is missing in any order, and the tombed snapshot is no root.
/// The deleter's two store requests are the tomb PUT and the entry's DELETE (P16: the entry goes only after the tomb stands). Red under
/// `glidefs-models/mut_snapshot_delete_ix_before_tomb` (the deleter asks for the entry first), and red BY P16 alone: the mutant loses no pack, it breaks the order.
#[test]
fn a_snapshot_delete_racing_a_fork_loses_no_pack() {
    let c = v51::delete_races_a_fork(true).checker().threads(8).spawn_dfs().join();
    let found: Vec<&str> = c.discoveries().into_keys().collect();
    if cfg!(feature = "mut_snapshot_delete_ix_before_tomb") {
        assert_eq!(found, ["P16 a snapshot's index entry is deleted only after its tomb stands"], "mut_snapshot_delete_ix_before_tomb must be caught by P16 alone");
    }
    green("delete races a fork", v51::delete_races_a_fork(true));
}

/// A tag is a pointer (`promote_plan::index_plan`, DESIGN-v5.2-delta CT 3.5 and CT 4.8): a tag racing a promote for one name, and a tag of a name a base
/// already holds, never change an entry's kind, in any order, and the tag adds no root. Red under `glidefs-models/mut_tag_replaces_base_entry`.
#[test]
fn a_tag_never_replaces_a_base_entry() {
    green("tag races a promote", v51::tag_races_a_promote(true));
}

/// A promote's base names the snapshot it was read from (`promote_plan::trailer_source`, CT 3.11), through the plan's retries and a retried attempt
/// (`promote_plan::step`), and a retag with the same target is nothing. Red under `glidefs-models/mut_promote_trailer_source_inc_zero`.
#[test]
fn a_promoted_base_names_the_snapshot_it_was_read_from() {
    green("promote and retag", v51::promote_then_retag(true));
}

/// A head of another fmt is refused by the decoder the purge reads it with (`head_kernel::decode`, T0.2 b): no claim, no delete. Red under
/// `glidefs-models/mut_head_fmt_unchecked`.
#[test]
fn a_head_of_another_fmt_is_never_purged() {
    green("legacy head", v51::legacy_head_is_not_purged());
}

/// An attach decides on a read of the head and applies its seize only as a CAS on that read's version (`attach_seize`, `step_fresh` Seize, `HeadRegister::attach_on`,
/// which may be handed the read the route made earlier): two attaches racing on stale reads never lower the head's token (P15). Red under
/// `glidefs-models/mut_seize_unconditioned`, and red BY P15: the mutant's seize names no version, the model reads that as a write over whatever the head
/// holds, and the lower attach lands over the higher (`Attacher::on_reply`). Any other property, or none, is a mutant red for the wrong reason.
#[test]
fn an_attach_on_a_stale_read_never_lowers_the_token() {
    let c = v51::attaches_race_on_stale_reads().checker().threads(8).spawn_dfs().join();
    let found: Vec<&str> = c.discoveries().into_keys().collect();
    if cfg!(feature = "mut_seize_unconditioned") {
        assert_eq!(found, ["P15 a head's fence token never lowers"], "mut_seize_unconditioned must be caught by P15 alone");
    }
    green("attach stale read", v51::attaches_race_on_stale_reads());
}
