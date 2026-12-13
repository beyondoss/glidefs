//! `glidefs_kernels::marker_release` as `ContentStore::end_publish` calls it. Red under `mut_marker_released_unnamed` and
//! `mut_marker_retired_unconfirmed` (`cargo test -p glidefs-kernels --features mut_x --test marker_release`).

use glidefs_kernels::marker_release::{Fate, fate, should_delete};

/// A marker whose pack the published manifest does not name is not deleted by that publish.
#[test]
fn an_unnamed_marker_is_not_deleted() {
    assert!(!should_delete(false));
    assert!(should_delete(true));
}

/// A marker is retired only when named and confirmed deleted; every other pair keeps it on the pending list.
#[test]
fn a_marker_is_retired_only_if_named_and_deleted() {
    for named in [false, true] {
        for confirmed in [false, true] {
            let want = if named && confirmed {
                Fate::Retired
            } else {
                Fate::Kept
            };
            assert_eq!(
                fate(named, confirmed),
                want,
                "named {named}, confirmed {confirmed}"
            );
        }
    }
}
