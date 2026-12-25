//! `request_bound`: how long one object-store request is waited for.
use glidefs_kernels::request_bound::*;

/// A part's first try is given up with time left in an attach's 30 s; the wait grows with the load and the level and stops at the cap.
#[test]
fn a_load_is_waited_for_by_its_bytes_and_level() {
    assert_eq!(bound_secs(0, 0), 10);
    assert_eq!(bound_secs(1, 0), 11);
    assert_eq!(bound_secs(PART_BYTES, 0), 18);
    assert_eq!(bound_secs(PART_BYTES, 1), 36);
    assert_eq!(bound_secs(0, MAX_LEVEL), CAP_SECS);
    assert_eq!(bound_secs(u64::MAX, 0), CAP_SECS);
    assert_eq!(bound_secs(0, u32::MAX), CAP_SECS);
}

/// Requests that share the link are waited for by all they carry; a lost reply only until one lone bound after the others are done.
#[test]
fn a_try_is_given_up_by_the_load_of_the_link() {
    let sixteen = 16 * PART_BYTES;
    assert!(!given_up(137, sixteen, 137, sixteen, 0));
    assert!(given_up(138, sixteen, 138, sixteen, 0));
    // The other fifteen were answered in the second second; this one is alone since.
    assert!(!given_up(19, sixteen, 17, PART_BYTES, 0));
    assert!(given_up(20, sixteen, 18, PART_BYTES, 0));
}

/// Each try given up at the current level raises it; tries in flight together raise it once; the level falls only to what the raising load needs
/// at the rate a request showed.
#[test]
fn the_level_rises_with_expiries_and_falls_only_by_a_rate_that_carries_the_load() {
    let one = after_expiry(FAST, 0, PART_BYTES);
    assert_eq!(one, Slow { level: 1, load: PART_BYTES });
    assert_eq!(after_expiry(one, 0, 100), one, "a try made before the raise raises nothing more");
    assert_eq!(after_success(one, 100, 0), one, "a small success says nothing about a part");
    assert_eq!(after_success(one, 0, 0), one);
    assert_eq!(after_success(one, PART_BYTES, 0), FAST);
    assert_eq!(after_success(one, PART_BYTES, 25), one);
    // Sixteen parts expired on half a MiB per second: a part alone, answered in its 16 s, does not say sixteen would be; one answered in 2 s does.
    let sixteen = after_expiry(FAST, 0, 16 * PART_BYTES);
    assert_eq!(after_success(sixteen, PART_BYTES, 16), sixteen);
    assert_eq!(after_success(sixteen, PART_BYTES, 2), FAST);
    assert_eq!(after_success(Slow { level: 1, load: u64::MAX }, 1, u64::MAX).level, 1);
    let mut s = FAST;
    for _ in 0..MAX_LEVEL + 3 {
        s = after_expiry(s, s.level, 0);
    }
    assert_eq!(s.level, MAX_LEVEL);
    assert_eq!(needed(0, CAP_SECS * 2), MAX_LEVEL);
}
