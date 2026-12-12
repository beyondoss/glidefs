//! K7 (`manifest_publish::head_on_conflict`, `head_ending_of`, `restage_plan`): design v5.1 s4.3, F1. One SlotLost per attach, against exactly
//! one foreign commit on `V_a`; a second equal-token foreign commit is a LivePeer that halts loudly; a SlotLost re-stages every local block
//! the stored head does not name. Red under `mut_rebase_when_manifest_moved`, `mut_slot_lost_unbounded`, `mut_zero_held_conflict_halts`,
//! `mut_slot_lost_abandons`, `mut_live_peer_silent`, `mut_restage_skips_syncing` and `mut_slot_lost_keeps_old_keys`.
use glidefs_kernels::manifest_publish::{
    AbsentVerdict, Mode, absent_after_refusal,
    BlockState, HeadEnding, HeadFailure, HeadResolution, HeadView, LocalBlock, head_ending_of, head_failure_of_resolution, head_on_conflict,
    restage_plan,
};

const INC: u128 = 7;

fn head(ver: u64, tok: u128, published: u64, man: u128, rest: u128) -> HeadView {
    HeadView { inc: INC, ver, tok, published, man, rest }
}

/// The attach version V_a, the writer's own sent bytes (the next version, one slot on), and what the writer holds.
fn va() -> HeadView {
    head(10, 5, 3, 100, 0)
}
fn ours() -> HeadView {
    head(11, 5, 4, 101, 0)
}

fn resolve(stored: Option<HeadView>, held: u128, v_own: HeadView, v_a: HeadView) -> HeadResolution {
    head_on_conflict(stored, ours(), held, v_own, v_a)
}

#[test]
fn the_store_holding_our_bytes_is_adopted() {
    assert_eq!(resolve(Some(ours()), 5, va(), va()), HeadResolution::Adopt);
    assert_eq!(resolve(Some(ours()), 0, va(), va()), HeadResolution::Adopt);
}

#[test]
fn an_absent_head_or_another_incarnation_is_gone_and_abandons() {
    assert_eq!(resolve(None, 5, va(), va()), HeadResolution::Gone);
    let other = HeadView { inc: INC + 1, ..head(11, 5, 4, 101, 0) };
    assert_eq!(resolve(Some(other), 5, va(), va()), HeadResolution::Gone);
    assert_eq!(head_ending_of(HeadFailure::Gone), HeadEnding::Abandon);
}

#[test]
fn a_newer_token_fences_a_held_nonzero_token_and_a_zero_held_halts() {
    let newer = head(11, 6, 4, 101, 9);
    assert_eq!(resolve(Some(newer), 5, va(), va()), HeadResolution::Fenced);
    assert_eq!(head_ending_of(HeadFailure::Fenced), HeadEnding::Abandon);
    assert_eq!(resolve(Some(newer), 0, va(), va()), HeadResolution::Conflict, "held 0 below the store: halt, never abandon");
    assert_eq!(head_ending_of(HeadFailure::Conflict), HeadEnding::Halt);
    let below = head(11, 4, 4, 101, 9);
    assert_eq!(resolve(Some(below), 5, va(), va()), HeadResolution::Conflict, "a token never falls: fail closed");
}

#[test]
fn only_a_moved_definition_is_a_rebase() {
    // published and manifest equal V_own's; only `rest` (def, indexed, cut_hw) moved.
    let rest_moved = head(11, 5, 3, 100, 1);
    assert_eq!(resolve(Some(rest_moved), 5, va(), va()), HeadResolution::Rebase);
}

/// `mut_rebase_when_manifest_moved`: published equal but the manifest moved is a foreign commit, not a rebase.
#[test]
fn a_manifest_that_moved_is_not_a_rebase() {
    let manifest_moved = head(11, 5, 3, 999, 0);
    assert_ne!(resolve(Some(manifest_moved), 5, va(), va()), HeadResolution::Rebase);
}

/// The dead predecessor's one in-flight commit on V_a (this process wrote nothing since its attach): SlotLost, for a held token of 0 too
/// (`mut_zero_held_conflict_halts`: the restart liveness property).
#[test]
fn a_dead_predecessors_commit_is_slot_lost_at_zero_held() {
    let pred = head(11, 5, 4, 555, 0);
    assert_eq!(resolve(Some(pred), 5, va(), va()), HeadResolution::SlotLost);
    let va0 = head(10, 0, 3, 100, 0);
    let pred0 = head(11, 0, 4, 555, 0);
    assert_eq!(resolve(Some(pred0), 0, va0, va0), HeadResolution::SlotLost, "0/0 restart: the predecessor's one commit is a SlotLost, not a halt");
}

/// F1 (`mut_slot_lost_unbounded`): after a SlotLost, V_own is the stored head and V_a stays; a second equal-token foreign commit is a live
/// peer. The same after this process wrote (V_own != V_a), and for a foreign commit more than one version past V_a.
#[test]
fn a_second_equal_token_commit_is_a_live_peer() {
    let first = head(11, 5, 4, 555, 0);
    assert_eq!(resolve(Some(first), 5, va(), va()), HeadResolution::SlotLost);
    let second = head(12, 5, 5, 777, 0);
    assert_eq!(resolve(Some(second), 5, first, va()), HeadResolution::LivePeer, "after one SlotLost the next equal-token commit is a peer");
    // This process wrote (V_own = ours, past V_a), then a foreign commit lands.
    let after_own = head(12, 5, 5, 888, 0);
    assert_eq!(resolve(Some(after_own), 5, ours(), va()), HeadResolution::LivePeer);
    // One foreign commit but two versions past V_a.
    let far = head(12, 5, 5, 888, 0);
    assert_eq!(resolve(Some(far), 5, va(), va()), HeadResolution::LivePeer);
    // One version past V_a but two slots on.
    let two_slots = head(11, 5, 5, 888, 0);
    assert_eq!(resolve(Some(two_slots), 5, va(), va()), HeadResolution::LivePeer);
    // 0/0: two live writers.
    let va0 = head(10, 0, 3, 100, 0);
    let first0 = head(11, 0, 4, 555, 0);
    let second0 = head(12, 0, 5, 777, 0);
    assert_eq!(resolve(Some(first0), 0, va0, va0), HeadResolution::SlotLost);
    assert_eq!(resolve(Some(second0), 0, first0, va0), HeadResolution::LivePeer);
}

/// `mut_live_peer_silent`: a LivePeer halts and also counts and alerts.
#[test]
fn a_live_peer_halts_loudly() {
    let r = HeadResolution::LivePeer;
    let f = head_failure_of_resolution(r).expect("a live peer is a failure");
    assert_eq!(f, HeadFailure::LivePeer);
    assert_eq!(head_ending_of(f), HeadEnding::HaltLoud);
}

/// `mut_slot_lost_abandons`: a SlotLost, an Adopt and a Rebase end nothing; the flush re-stages and goes on.
#[test]
fn a_slot_lost_is_not_a_failure() {
    assert_eq!(head_failure_of_resolution(HeadResolution::SlotLost), None);
    assert_eq!(head_failure_of_resolution(HeadResolution::Adopt), None);
    assert_eq!(head_failure_of_resolution(HeadResolution::Rebase), None);
    assert_eq!(head_failure_of_resolution(HeadResolution::Fenced), Some(HeadFailure::Fenced));
    assert_eq!(head_failure_of_resolution(HeadResolution::Gone), Some(HeadFailure::Gone));
    assert_eq!(head_failure_of_resolution(HeadResolution::Conflict), Some(HeadFailure::Conflict));
}

fn block(block: u64, state: BlockState, key: Option<u128>) -> LocalBlock {
    LocalBlock { block, state, key }
}

/// `mut_restage_skips_syncing`, `mut_slot_lost_keeps_old_keys`: every Dirty or Syncing block the stored head does not name is re-staged,
/// whether or not it was uploaded under an old key; named and Clean blocks are not.
#[test]
fn restage_covers_every_unnamed_local_block() {
    let stored = [10u128, 20, 30];
    let local = [
        block(0, BlockState::Clean, Some(10)),
        block(1, BlockState::Dirty, None),
        block(2, BlockState::Dirty, Some(99)),
        block(3, BlockState::Syncing, Some(98)),
        block(4, BlockState::Syncing, None),
        block(5, BlockState::Dirty, Some(20)),
        block(6, BlockState::Syncing, Some(30)),
        block(7, BlockState::Clean, None),
    ];
    assert_eq!(restage_plan(&stored, &local), vec![1, 2, 3, 4]);
    assert_eq!(restage_plan(&[], &[]), Vec::<u64>::new());
    assert_eq!(restage_plan(&[], &[block(9, BlockState::Dirty, Some(1))]), vec![9]);
}

/// `mut_create_conflict_is_gone` (P1, gfs-create-409-manifest-gone): S3 can refuse a create-only PUT with 409 while the key is absent. With no
/// tomb that is a retryable conflict, never a purge; a real purge (a tomb, or a conditional PUT whose version was deleted) still abandons.
#[test]
fn a_create_only_conflict_with_an_absent_object_is_retried_not_a_purge() {
    assert_eq!(absent_after_refusal(Mode::CreateOnly, false), AbsentVerdict::Retry);
    assert_eq!(absent_after_refusal(Mode::CreateOnly, true), AbsentVerdict::Purged, "a tomb names the purge");
    assert_eq!(absent_after_refusal(Mode::Conditional, false), AbsentVerdict::Purged, "a version existed and is gone");
    assert_eq!(absent_after_refusal(Mode::Conditional, true), AbsentVerdict::Purged);
}
