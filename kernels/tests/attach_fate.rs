//! `attach_kernel`: an attach keeps an export only when it saved, its head is `Live` and, if it needs a device, a device is registered; a dropped
//! attach does not count a registration still running as one. Red under `mut_attach_keeps_deviceless`, `mut_attach_answers_before_live` and
//! `mut_drop_counts_inflight_registration`. One attach of a name at a time; red under `mut_attach_no_hold`.
//! A failed create deletes only the head it wrote; red under `mut_unwind_deletes_adopted`.
use glidefs_kernels::attach_kernel::{attach_admit, attach_fate, drop_fate, unwind_purge, Admit, Fate, Know, Purge};

const B: [bool; 2] = [false, true];

#[test]
fn an_export_that_needs_a_device_is_kept_only_with_one() {
    assert_eq!(attach_fate(true, false, true, true), Fate::Unwind, "saved and live, but the device it needs is not registered");
    assert_eq!(attach_fate(true, true, true, true), Fate::Keep);
    assert_eq!(attach_fate(false, false, true, true), Fate::Keep, "an export with no device needs none");
    for needs in B {
        for registered in B {
            for live in B {
                assert_eq!(attach_fate(needs, registered, false, live), Fate::Unwind, "an unsaved attach is unwound");
            }
        }
    }
}

#[test]
fn success_is_never_answered_before_the_head_is_live() {
    for needs in B {
        for registered in B {
            for saved in B {
                assert_eq!(attach_fate(needs, registered, saved, false), Fate::Unwind, "needs={needs} registered={registered} saved={saved}");
                assert_eq!(drop_fate(needs, registered, saved, false, false), Fate::Unwind);
            }
        }
    }
}

#[test]
fn a_dropped_attach_does_not_count_a_registration_still_running() {
    for needs in B {
        for registered in B {
            for saved in B {
                for live in B {
                    assert_eq!(drop_fate(needs, registered, saved, live, false), attach_fate(needs, registered, saved, live));
                    assert_eq!(
                        drop_fate(needs, registered, saved, live, true),
                        attach_fate(needs, registered, saved, live),
                        "registering is not registered: needs={needs} registered={registered} saved={saved} live={live}"
                    );
                }
            }
        }
    }
    assert_eq!(drop_fate(true, false, true, true, true), Fate::Unwind, "the in-flight registration is abandoned with the attach");
}

#[test]
fn a_held_name_admits_no_second_attach() {
    assert_eq!(attach_admit(true), Admit::Retry);
    assert_eq!(attach_admit(false), Admit::Admit, "a name no attach holds is admitted");
}

#[test]
fn an_unwind_deletes_only_a_head_its_create_wrote() {
    for admitted in [Know::Yes, Know::No, Know::Unknown] {
        assert_eq!(unwind_purge(false, admitted), Purge::Keep, "an adopted head is never deleted: {admitted:?}");
    }
    assert_eq!(unwind_purge(true, Know::Yes), Purge::Delete, "the head its create wrote goes with the failed create");
    assert_eq!(unwind_purge(true, Know::No), Purge::Keep);
    assert_eq!(unwind_purge(true, Know::Unknown), Purge::Retry);
}
