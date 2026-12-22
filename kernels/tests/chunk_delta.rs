//! `chunk_delta`, the decision a delta push takes before it skips a chunk's blocks.

use glidefs_kernels::chunk_delta::appended_from;

#[test]
fn only_a_list_that_starts_with_the_bases_is_appended_to_it() {
    assert_eq!(appended_from(2, 2, 2), Some(2));
    assert_eq!(appended_from(2, 4, 2), Some(2));
    assert_eq!(appended_from(0, 3, 0), Some(0));
    // A compaction: one pack in place of the base's.
    assert_eq!(appended_from(1, 1, 0), None);
    assert_eq!(appended_from(3, 4, 1), None);
    assert_eq!(appended_from(3, 1, 1), None);
}
