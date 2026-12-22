use glidefs_kernels::flushing_file::{Unlink, rotation_stuck};

/// `mut_stuck_drain_retries`: with a failed sync, a file that is kept is kept for good.
#[test]
fn only_a_failed_sync_makes_a_kept_file_permanent() {
    for v in [Unlink::Unlink, Unlink::KeepStranded, Unlink::KeepUncheckpointed, Unlink::KeepUnsynced] {
        assert!(!rotation_stuck(false, v), "{v:?}");
        assert_eq!(rotation_stuck(true, v), v != Unlink::Unlink, "{v:?}");
    }
}
