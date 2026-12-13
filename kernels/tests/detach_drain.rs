//! `detach_kernel`: a detach is reported, and the export leaves the router's map, only with nothing owed (a failed final manifest sync, or a
//! drain that ran out of passes, owes something). Red under `mut_detach_ignores_the_final_sync`, `mut_detach_reports_before_flush` and
//! `mut_export_leaves_before_the_final_sync`.
use glidefs_kernels::detach_kernel::{
    DrainEnd, detach_reported, leaves_the_map, remaining_after_drain,
};

const ENDS: [DrainEnd; 4] = [
    DrainEnd::Done,
    DrainEnd::Fenced,
    DrainEnd::Exhausted,
    DrainEnd::Held,
];

#[test]
fn a_done_drain_owes_the_final_sync() {
    assert_eq!(remaining_after_drain(DrainEnd::Done, 0, 0, true), 0);
    assert_eq!(
        remaining_after_drain(DrainEnd::Done, 0, 0, false),
        1,
        "a failed final manifest sync is owed"
    );
    assert!(!detach_reported(remaining_after_drain(
        DrainEnd::Done,
        0,
        0,
        false
    )));
}

#[test]
fn a_drain_that_ran_out_of_passes_always_owes_something() {
    for end in [DrainEnd::Exhausted, DrainEnd::Held] {
        for dirty in [0u64, 1, 5] {
            for syncing in [0u64, 1, 5] {
                for ok in [false, true] {
                    let r = remaining_after_drain(end, dirty, syncing, ok);
                    assert!(
                        r > 0,
                        "{end:?} dirty={dirty} syncing={syncing} ok={ok}: an unfinished drain is never reported"
                    );
                    let want = if dirty > 0 {
                        dirty
                    } else if syncing > 0 {
                        syncing
                    } else {
                        1
                    };
                    assert_eq!(r, want);
                }
            }
        }
    }
}

#[test]
fn a_fenced_drain_owes_what_is_still_dirty() {
    assert_eq!(
        remaining_after_drain(DrainEnd::Fenced, 0, 3, false),
        0,
        "a newer token owns the volume and nothing here is dirty"
    );
    assert_eq!(remaining_after_drain(DrainEnd::Fenced, 4, 0, true), 4);
}

#[test]
fn the_export_leaves_the_map_exactly_when_nothing_is_owed() {
    for end in ENDS {
        for dirty in [0u64, 2] {
            for syncing in [0u64, 2] {
                for ok in [false, true] {
                    let owed = remaining_after_drain(end, dirty, syncing, ok);
                    assert_eq!(
                        leaves_the_map(end, dirty, syncing, ok),
                        owed == 0,
                        "{end:?} {dirty} {syncing} {ok}"
                    );
                    assert_eq!(detach_reported(owed), owed == 0);
                }
            }
        }
    }
    assert!(
        !leaves_the_map(DrainEnd::Done, 0, 0, false),
        "the export stays until its final manifest sync holds"
    );
}
