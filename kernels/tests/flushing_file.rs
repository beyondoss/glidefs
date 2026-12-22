//! `flushing_file`'s decisions as production calls them.

use glidefs_kernels::flush_kernel::Phase;
use glidefs_kernels::flushing_file::handback_records;

/// A block given back to the next flush is logged: without its record, recovery recopies the rotated file's older bytes over later writes,
/// which find the block DIRTY and log nothing. Red under `mut_handback_unlogged`.
#[test]
fn a_block_given_back_is_logged() {
    assert!(handback_records(Phase::Syncing));
    assert!(!handback_records(Phase::Dirty), "written since the rotation: that write logged it");
}
