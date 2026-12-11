//! `glidefs_kernels::device_teardown` as the router calls it; each test is red under the `mut_*` feature named in its doc.

use glidefs_kernels::device_teardown::{leaves_after_device, shutdown_done};

/// `mut_device_removal_forgiven`: an export whose device could not be removed does not leave the map; one whose device is gone does.
#[test]
fn an_export_leaves_only_with_its_device_gone() {
    assert!(!leaves_after_device(false));
    assert!(leaves_after_device(true));
}

/// `mut_shutdown_devices_swallows`: a shutdown with a failed manager is not done.
#[test]
fn a_shutdown_is_done_only_with_no_failed_manager() {
    assert!(!shutdown_done(1));
    assert!(!shutdown_done(2));
    assert!(shutdown_done(0));
}
