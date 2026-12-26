//! `trim_kernel` and `durability::needs_room`: which blocks a trim empties, and what a zeroing asks of the local disk. Red under
//! `mut_trim_rounds_outward`, `mut_trim_skips_an_unknown_index`, `mut_trim_skips_a_local_block`, `mut_part_zeroed_block_needs_no_room` and
//! `mut_flush_leaves_an_emptied_block_out`.
use glidefs_kernels::durability::{Brings, needs_room};
use glidefs_kernels::flush_kernel::{Phase, already_stored};
use glidefs_kernels::trim_kernel::{Known, Run, Stored, trim_runs, whole_blocks};

const NOTHING: Known = Known { local: Phase::NotPresent, stored: Stored::Empty };

#[test]
fn only_whole_blocks_are_inside() {
    // Every range over four blocks of 8 bytes, against the bytes themselves.
    for offset in 0..32u64 {
        for len in 0..=32 - offset {
            let (first, end) = whole_blocks(offset, len, 8);
            assert!(first <= end);
            for b in 0..5u64 {
                let inside = (b * 8..(b + 1) * 8).all(|byte| offset <= byte && byte < offset + len);
                assert_eq!((first..end).contains(&b), inside, "block {b} of [{offset}, +{len})");
            }
        }
    }
    let (first, end) = whole_blocks(u64::MAX - 10, 10, 1);
    assert_eq!((first, end), (u64::MAX - 10, u64::MAX));
}

#[test]
fn a_block_that_may_hold_data_is_emptied() {
    for local in [Phase::NotPresent, Phase::Clean, Phase::Dirty, Phase::Syncing] {
        for stored in [Stored::Unknown, Stored::Data, Stored::Empty] {
            let runs = trim_runs(7, &[Known { local, stored }]);
            let known_empty = local == Phase::NotPresent && stored == Stored::Empty;
            assert_eq!(runs.is_empty(), known_empty, "{local:?} {stored:?}");
        }
    }
}

#[test]
fn neighbours_are_one_run() {
    let data = Known { local: Phase::Dirty, stored: Stored::Empty };
    let named = Known { local: Phase::NotPresent, stored: Stored::Data };
    let runs = trim_runs(100, &[NOTHING, data, named, NOTHING, NOTHING, named, data]);
    assert_eq!(runs, [Run { from: 101, to: 103 }, Run { from: 105, to: 107 }]);
    assert_eq!(trim_runs(0, &[]), []);
}

#[test]
fn what_takes_room_on_the_disk() {
    for whole in [false, true] {
        for brings in [Brings::Data, Brings::Zeros, Brings::Nothing] {
            assert!(!needs_room(brings, whole, true), "a block that is there takes no more");
        }
        assert!(needs_room(Brings::Data, whole, false));
        assert!(!needs_room(Brings::Nothing, whole, false));
    }
    assert!(!needs_room(Brings::Zeros, true, false), "a whole block of zeros is a hole");
    assert!(needs_room(Brings::Zeros, false, false), "the rest of the block is brought from the store");
}

#[test]
fn a_block_is_left_out_only_when_a_reader_finds_its_bytes() {
    for zero in [false, true] {
        assert!(already_stored(Some(true), zero));
        assert!(!already_stored(Some(false), zero), "an older pack's other bytes would be read");
        assert_eq!(already_stored(None, zero), zero, "a block no pack names reads zeros");
    }
}
