//! Trims, zeroed blocks and compactions over the write path's model (`models/src/writepath.rs`): each test is a scenario, and names the
//! interleavings it must reach. Green with the real kernels; red when a decision is mutated (`--features mut_x`).
#![allow(clippy::panic)]
use glidefs_kernels::durability::Transport;
use glidefs_models::writepath::{GOp, Reach, Wp};
use stateright::{Checker, Expectation, Model};

const W0: GOp = GOp::W { blk: 0, fua: false };
const W1: GOp = GOp::W { blk: 1, fua: false };
const T0: GOp = GOp::Trim { blk: 0, fua: false };
const T0_FUA: GOp = GOp::Trim { blk: 0, fua: true };
const Z0: GOp = GOp::Zero { blk: 0, fua: false };
const FLUSH: GOp = GOp::Flush;

fn scenario(script: &[GOp]) -> Wp {
    // The directory fsync that fails after an unlink, and the end of every operation, are `tests/writepath.rs`'s.
    Wp::new(script.to_vec(), Transport::UserCopy).unlink_sync_fails(false).liveness(false)
}

/// No `always` property is violated in any reachable state, and every `sometimes` one is reached.
fn holds(m: Wp) {
    let c = m.clone().checker().threads(8).spawn_bfs().join();
    println!("{} unique states, {} generated, depth {}", c.unique_state_count(), c.state_count(), c.max_depth());
    let found = c.discoveries();
    for p in m.properties() {
        match (p.expectation, found.get(p.name)) {
            (Expectation::Sometimes, None) => panic!("never reached: {}", p.name),
            (Expectation::Sometimes, Some(_)) | (_, None) => {}
            (_, Some(path)) => {
                for (i, (s, a)) in path.clone().into_vec().iter().enumerate() {
                    println!("{i:>3}. {:<24} => {}", a.as_ref().map_or(String::new(), |a| format!("{a:?}")), m.brief(s));
                }
                panic!("{}", p.name);
            }
        }
    }
}

/// A block is written, uploaded, trimmed and uploaded as empty; the compaction drops the chunk from the manifest. Power fails anywhere.
#[test]
fn an_emptied_chunk_stays_empty_across_a_power_loss() {
    holds(scenario(&[W0, T0, FLUSH]).cycles(2).crashes(1).reaches(&[
        Reach::TrimOfAnUploadingBlock,
        Reach::EvictedBetweenTheTrimsReads,
        Reach::EmptiedOnlyInMemory,
        Reach::EmptiedInTheStore,
    ]));
}

/// The same with a trim that is itself FUA.
#[test]
fn a_fua_trim_holds_across_a_power_loss() {
    holds(scenario(&[W0, T0_FUA]).cycles(2).crashes(1).reaches(&[Reach::EmptiedInTheStore]));
}

/// The same with ordinary zeros.
#[test]
fn zeroes_hold_across_a_power_loss() {
    holds(scenario(&[W0, Z0, FLUSH]).cycles(2).crashes(1).reaches(&[Reach::EmptiedOnlyInMemory, Reach::EmptiedInTheStore]));
}

/// The process dies anywhere and starts again on the same machine: every answered write and trim holds, flushed or not.
#[test]
fn a_trim_survives_the_death_of_the_process() {
    holds(scenario(&[W0, T0]).cycles(3).kills(1).reaches(&[Reach::TrimOfAnUploadingBlock, Reach::EmptiedOnlyInMemory, Reach::EmptiedInTheStore]));
}

/// The process dies, and power fails after it.
#[test]
fn a_death_and_then_a_power_loss() {
    holds(scenario(&[W0, FLUSH, T0]).cycles(1).kills(1).crashes(1));
}

/// A block is uploaded, written again and rotated without a FLUSH; the process dies, and power fails while the next one recovers. The
/// recovery's marker trusts the rotated file, so its data must be durable first (`mut_recovery_leaves_the_rotated_file_unsynced`).
#[test]
fn a_power_loss_in_the_recovery_from_a_death() {
    holds(scenario(&[W0, FLUSH, W0]).cycles(2).kills(1).crashes(1));
}

/// A block emptied and written again beside the compaction that drops its zero entry.
#[test]
fn a_block_written_again_is_not_lost_to_a_compaction() {
    holds(scenario(&[W0, T0, W0]).cycles(3).reaches(&[Reach::EmptiedOnlyInMemory, Reach::EmptiedInTheStore]));
}

#[test]
fn a_block_written_and_uploaded_again_is_not_lost_to_a_compaction() {
    holds(scenario(&[W0, T0, W0, T0]).in_order().cycles(5).reaches(&[Reach::EmptiedOnlyInMemory, Reach::EmptiedInTheStore]));
}

/// A trim of a block never written, or emptied already, leaves it alone, rightly.
#[test]
fn a_trim_leaves_only_an_empty_block() {
    holds(scenario(&[T0, W0, T0]).cycles(2).reaches(&[Reach::TrimLeavesAnEmptyBlock, Reach::EvictedBetweenTheTrimsReads]));
    holds(scenario(&[W0, T0, T0]).in_order().cycles(3).reaches(&[Reach::TrimLeavesAnEmptyBlock]));
}

/// The chunk's other block holds data: the compaction builds a pack of it alone.
#[test]
fn the_neighbour_of_an_emptied_block_is_kept() {
    holds(scenario(&[W0, W1, T0]).cycles(2));
    holds(scenario(&[W0, W1, T0, FLUSH]).in_order().cycles(2).crashes(1));
}

/// A snapshot asked for beside a write, a trim and a compaction holds what was acknowledged before it, and keeps it. Its pass is the flush
/// that runs beside the compaction.
#[test]
fn a_snapshot_beside_a_trim_and_a_compaction() {
    holds(scenario(&[W0, GOp::Cut, T0, W1]).cycles(2).reaches(&[Reach::SnapshotOutlivesTheData, Reach::EmptiedOnlyInMemory]));
}

/// A flush pass beside a compaction: it appends a pack before the swap, or leaves a block out of its own by the list the swap replaces, or
/// has nothing to upload while the swapped list waits to be published.
#[test]
fn a_flush_beside_a_compaction() {
    holds(scenario(&[W0, T0, Z0, GOp::Cut, W0]).in_order().cycles(3).reaches(&[
        Reach::AppendedBeforeTheSwap,
        Reach::LeftOutBeforeTheSwap,
        Reach::NothingNewOverAnUnpublishedSwap,
    ]));
}

/// The store does not answer a commit, twice, while a block goes back to its first bytes: the first pass's pack is named again as the newest.
#[test]
fn a_block_that_goes_back_to_its_bytes_while_commits_fail() {
    const A: GOp = GOp::Same { blk: 0, body: 1 };
    const B: GOp = GOp::Same { blk: 0, body: 2 };
    holds(scenario(&[A, B, A]).in_order().cycles(3).timeouts(2).reaches(&[Reach::NamedTwice]));
}

/// The swap's publish is lost, and a pass that has nothing to upload finds the manifest in memory ahead: it publishes before it evicts.
/// Red under `mut_new4_today`.
#[test]
fn a_swap_whose_publish_failed_is_published_by_the_next_pass() {
    holds(scenario(&[W0, Z0, FLUSH]).in_order().cycles(3).timeouts(1).crashes(1).reaches(&[Reach::EmptiedOnlyInMemory]));
}
