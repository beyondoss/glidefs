//! `glidefs_kernels::device_teardown` as the router calls it; each test is red under the `mut_*` feature named in its doc.

use glidefs_kernels::device_teardown::leaves_after_device;

/// `mut_device_removal_forgiven`: an export whose device could not be removed does not leave the map; one whose device is gone does.
#[test]
fn an_export_leaves_only_with_its_device_gone() {
    assert!(!leaves_after_device(false));
    assert!(leaves_after_device(true));
}
