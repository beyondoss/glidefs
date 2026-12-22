//! `request_bound`: how long one object-store request is waited for.
use glidefs_kernels::request_bound::*;

/// A part's first try is given up with time left in an attach's 30 s; the wait grows with bytes and level and stops at the cap.
#[test]
fn a_try_is_waited_for_by_its_bytes_and_level() {
    assert_eq!(bound_secs(0, 0), 10);
    assert_eq!(bound_secs(1, 0), 11);
    assert_eq!(bound_secs(PART_BYTES, 0), 18);
    assert_eq!(bound_secs(PART_BYTES, 1), 36);
    assert_eq!(bound_secs(0, MAX_LEVEL), CAP_SECS);
    assert_eq!(bound_secs(u64::MAX, 0), CAP_SECS);
    assert_eq!(bound_secs(0, u32::MAX), CAP_SECS);
}

/// Each try given up at the current level raises it; tries in flight together raise it once; a smaller success lowers nothing.
#[test]
fn the_level_rises_with_expiries_and_falls_only_for_requests_as_large() {
    let one = after_expiry(FAST, 0, PART_BYTES);
    assert_eq!(one, Slow { level: 1, bytes: PART_BYTES });
    assert_eq!(after_expiry(one, 0, 100), one, "a try made before the raise raises nothing more");
    assert_eq!(after_success(one, 100, 0), one, "a small success says nothing about a part");
    assert_eq!(after_success(one, PART_BYTES, 0), FAST);
    assert_eq!(after_success(one, PART_BYTES, 25).level, 1);
    let mut s = FAST;
    for _ in 0..MAX_LEVEL + 3 {
        s = after_expiry(s, s.level, 0);
    }
    assert_eq!(s.level, MAX_LEVEL);
    assert_eq!(needed(0, CAP_SECS * 2), MAX_LEVEL);
}
