//! `snapshot_owner`: a delete removes every owner's marker of the deleted sequence and no other; a closed marker is kept for the whole window an
//! in-flight cut can still write in (request bound + store write slack + clock skew). Red under `mut_delete_keeps_markers`,
//! `mut_delete_one_owner` and `mut_keep_omits_clock_skew`.
use glidefs_kernels::snapshot_owner::{
    CLOCK_SKEW_SECS, CLOSED_MARKER_KEEP_SECS, Marker, OWNED_CUT_REQUEST_BOUND_SECS,
    STORE_WRITE_SLACK_SECS, markers_to_delete,
};

#[test]
fn a_delete_removes_every_owners_marker_of_its_sequence_and_no_other() {
    let ms = [
        Marker {
            owner: b"a",
            sequence: 4,
        },
        Marker {
            owner: b"b",
            sequence: 5,
        },
        Marker {
            owner: b"b",
            sequence: 4,
        },
        Marker {
            owner: b"c",
            sequence: 4,
        },
        Marker {
            owner: b"a",
            sequence: 6,
        },
    ];
    let mut gone = markers_to_delete(&ms, 4);
    gone.sort_unstable();
    assert_eq!(
        gone,
        vec![0, 2, 3],
        "all three owners' markers of sequence 4, and only those"
    );
    assert!(
        markers_to_delete(&ms, 9).is_empty(),
        "a sequence nobody marked removes nothing"
    );
    assert_eq!(markers_to_delete(&ms, 5), vec![1]);
}

#[test]
fn a_closed_marker_outlives_every_write_an_in_flight_cut_can_still_make() {
    assert_eq!(
        CLOSED_MARKER_KEEP_SECS,
        OWNED_CUT_REQUEST_BOUND_SECS + STORE_WRITE_SLACK_SECS + CLOCK_SKEW_SECS,
        "request bound + slack + skew"
    );
    assert_eq!(CLOSED_MARKER_KEEP_SECS, 2520);
}
