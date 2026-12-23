//! `handoff_list_kernel` as the handoff calls it: red under `mut_h_partial_list_adopted` and `mut_h_cut_datagram_read`.

use glidefs_kernels::handoff_list_kernel::{List, datagram_whole, list_step};

#[test]
fn a_list_is_complete_only_when_every_announced_export_arrived() {
    assert_eq!(list_step(20_000, 0), List::More);
    assert_eq!(list_step(20_000, 19_999), List::More);
    assert_eq!(list_step(20_000, 20_000), List::Complete);
    assert_eq!(list_step(20_000, 20_001), List::Over);
    assert_eq!(list_step(0, 0), List::Complete);
}

#[test]
fn a_cut_datagram_is_not_whole() {
    assert!(datagram_whole(false, false));
    assert!(!datagram_whole(true, false));
    assert!(!datagram_whole(false, true));
}
