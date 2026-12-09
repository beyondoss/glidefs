use glidefs_kernels::purge_index::{sweep_orphan, ManifestState};

#[test]
fn si1_the_sweep_deletes_only_an_aged_entry_whose_manifest_is_absent() {
    assert!(sweep_orphan(ManifestState::Absent, true));
    assert!(!sweep_orphan(ManifestState::Present, true), "a live entry is never swept");
    assert!(!sweep_orphan(ManifestState::Present, false));
    assert!(!sweep_orphan(ManifestState::Unknown, true), "a read that failed is not an absent manifest");
    assert!(!sweep_orphan(ManifestState::Absent, false), "a fresh entry waits out the grace period");
    assert!(!sweep_orphan(ManifestState::Unknown, false));
}
