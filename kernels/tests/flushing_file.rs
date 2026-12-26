//! `flushing_file`'s decisions as production calls them.

use glidefs_kernels::flush_kernel::Phase;
use glidefs_kernels::flushing_file::{Unlink, handback_records, rotation_stuck};

/// A block given back to the next flush is logged: without its record, recovery recopies the rotated file's older bytes over later writes,
/// which find the block DIRTY and log nothing. Red under `mut_handback_unlogged`.
#[test]
fn a_block_given_back_is_logged() {
    assert!(handback_records(Phase::Syncing));
    assert!(!handback_records(Phase::Dirty), "written since the rotation: that write logged it");
}

/// `mut_stuck_drain_retries`: with a failed sync, a file that is kept is kept for good.
#[test]
fn only_a_failed_sync_makes_a_kept_file_permanent() {
    for v in [Unlink::Unlink, Unlink::KeepStranded, Unlink::KeepUncheckpointed, Unlink::KeepUnsynced] {
        assert!(!rotation_stuck(false, v), "{v:?}");
        assert_eq!(rotation_stuck(true, v), v != Unlink::Unlink, "{v:?}");
    }
}

/// Red under `mut_recovery_leaves_the_rotated_file_unsynced`.
#[test]
fn a_rewrite_over_a_rotated_file_syncs_it_first() {
    use glidefs_kernels::durability::{Recover, RecoverFacts, Trust, recover_plan};
    for (flushing_exists, passive, trust) in [(true, false, Trust::PageCache), (true, false, Trust::DurableOnly), (false, false, Trust::PageCache), (true, true, Trust::PageCache), (true, false, Trust::PageCacheSyncFailed)] {
        let Recover::Go(plan) = recover_plan(RecoverFacts { flushing_exists, passive, wal_corrupt: false, wal_torn: false, trust, persisted_max_seq: 0, wal_max_seq: 1 }) else {
            panic!("a whole WAL is opened")
        };
        assert_eq!(plan.sync_rotated_before_rewrite(), plan.rewrite_wal() && flushing_exists);
        assert_eq!(plan.rewrite_wal(), !passive && trust != Trust::PageCacheSyncFailed);
    }
}
