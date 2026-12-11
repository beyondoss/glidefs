//! `attach_kernel`: an attach keeps an export only when it saved and, if it needs a device, a device is registered; a dropped attach does not
//! count a registration still running as one. Red under `mut_attach_keeps_deviceless` and `mut_drop_counts_inflight_registration`.
use glidefs_kernels::attach_kernel::{attach_fate, drop_fate, Fate};

const B: [bool; 2] = [false, true];

#[test]
fn an_export_that_needs_a_device_is_kept_only_with_one() {
    assert_eq!(attach_fate(true, false, true), Fate::Unwind, "saved, but the device it needs is not registered");
    assert_eq!(attach_fate(true, true, true), Fate::Keep);
    assert_eq!(attach_fate(false, false, true), Fate::Keep, "an export with no device needs none");
    for needs in B {
        for registered in B {
            assert_eq!(attach_fate(needs, registered, false), Fate::Unwind, "an unsaved attach is unwound");
        }
    }
}

#[test]
fn a_dropped_attach_does_not_count_a_registration_still_running() {
    for needs in B {
        for registered in B {
            for saved in B {
                assert_eq!(drop_fate(needs, registered, saved, false), attach_fate(needs, registered, saved));
                assert_eq!(
                    drop_fate(needs, registered, saved, true),
                    attach_fate(needs, registered, saved),
                    "registering is not registered: needs={needs} registered={registered} saved={saved}"
                );
            }
        }
    }
    assert_eq!(drop_fate(true, false, true, true), Fate::Unwind, "the in-flight registration is abandoned with the attach");
}
