use glidefs_kernels::purge_index::{ManifestState, Step, purge_steps, sweep_orphan};

#[test]
fn si1_the_sweep_deletes_only_an_aged_entry_whose_manifest_is_absent() {
    assert!(sweep_orphan(ManifestState::Absent, true));
    assert!(
        !sweep_orphan(ManifestState::Present, true),
        "a live entry is never swept"
    );
    assert!(!sweep_orphan(ManifestState::Present, false));
    assert!(
        !sweep_orphan(ManifestState::Unknown, true),
        "a read that failed is not an absent manifest"
    );
    assert!(
        !sweep_orphan(ManifestState::Absent, false),
        "a fresh entry waits out the grace period"
    );
    assert!(!sweep_orphan(ManifestState::Unknown, false));
}

#[test]
fn a_listed_manifest_takes_exactly_its_own_index_entry() {
    use glidefs_kernels::purge_index::index_to_delete;
    for seq in [0u64, 1, 41, u64::MAX - 1, u64::MAX] {
        assert_eq!(
            index_to_delete(seq),
            Some(seq),
            "the entry of sequence {seq}, no other and not none"
        );
    }
}

/// The order of a listed sequence's two deletes: the index entry first, then the manifest (a cut-short delete strands no entry nothing lists).
/// Red under `mut_purge_manifest_first`. A purge no longer issues these (it deletes no snapshot object: D13); the collector's sweep does.
#[test]
fn a_listed_sequences_entry_is_deleted_before_its_manifest() {
    assert!(purge_steps() == (Step::DeleteEntry, Step::DeleteManifest));
}
