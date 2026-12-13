//! `glidefs_kernels::pack_put` as `ContentStore::upload_pack` calls it. Red under `mut_alreadyexists_is_present` and
//! `mut_absent_after_conflict_is_ok` (`cargo test -p glidefs-kernels --features mut_x --test pack_put`).

use glidefs_kernels::attempts::{Site, bound};
use glidefs_kernels::pack_put::{Probe, Verdict, after_exists};

/// Only a key the HEAD saw at the pack's own size is a dedup hit; absent, another size and an unanswered HEAD never are.
#[test]
fn an_already_exists_is_stored_only_when_the_key_is_there_at_its_size() {
    for failed in 1..=bound(Site::PackCreate) + 1 {
        assert_eq!(
            after_exists(Probe::Present { size_matches: true }, failed),
            Verdict::Stored
        );
        assert_ne!(
            after_exists(
                Probe::Present {
                    size_matches: false
                },
                failed
            ),
            Verdict::Stored,
            "an object of another size is not this pack"
        );
        assert_ne!(
            after_exists(Probe::Absent, failed),
            Verdict::Stored,
            "an absent key is not a dedup hit"
        );
        assert_eq!(
            after_exists(Probe::Unknown, failed),
            Verdict::Fail,
            "a HEAD that did not answer is not proof"
        );
    }
}

/// An absent key is created again until the site's bound, then fails; the loop that always finds it absent makes exactly `bound` creates.
#[test]
fn an_absent_key_is_created_again_within_the_bound_then_fails() {
    let mut creates = 0;
    let mut failed = 0;
    loop {
        creates += 1;
        failed += 1;
        match after_exists(Probe::Absent, failed) {
            Verdict::Create => assert!(creates < 100, "never gives up"),
            Verdict::Fail => break,
            Verdict::Stored => panic!("an absent key reported stored"),
        }
    }
    assert_eq!(creates, bound(Site::PackCreate));
}
