//! The export-lifecycle kernels (`glidefs_kernels::export_lifecycle`, `detach_kernel::drained`) as the router calls them. Each test is red under
//! the `mut_*` feature named in its doc (`cargo test -p glidefs-kernels --features mut_x --test export_lifecycle`).

use glidefs_kernels::detach_kernel::{detach_reported, drained};
use glidefs_kernels::export_lifecycle::{
    DefRead, Fate, Gate, Lineage, Mutation, Recovery, Stored, bless_drained, boot_fate, detach_withheld, lineage_record, mutation_gate, owed_after_close,
    local_files_done, unwind_removes_local_files,
};

/// N1 (`mut_unwind_removes_recovered_wal`): a cache holding acked writes the store lacks keeps its local files; a drained one is cleaned.
#[test]
fn an_unwind_keeps_the_files_of_acked_writes() {
    assert!(!unwind_removes_local_files(3, 0), "a replayed WAL is dirty");
    assert!(!unwind_removes_local_files(0, 2), "a flush in flight is syncing");
    assert!(!unwind_removes_local_files(1, 1));
    assert!(unwind_removes_local_files(0, 0), "nothing owed: the files are cleaned");
}

/// N2 (`mut_bless_drain_claimed_only`): a pass that claimed nothing but left blocks dirty or syncing does not end the bless drain.
#[test]
fn a_bless_drain_ends_only_with_nothing_dirty_or_syncing() {
    assert!(!bless_drained(0, 5, 0), "claimed 0 while blocks are dirty (waiting for backfill)");
    assert!(!bless_drained(0, 0, 3), "claimed 0 while blocks are syncing");
    assert!(!bless_drained(2, 0, 0));
    assert!(bless_drained(0, 0, 0));
    assert!(!drained(0, 5, 0), "the detach's own drain");
}

/// N7 (`mut_purge_admits_stale`): a purge with a token below the store's is refused (nothing claimed); at or above, it claims; an unreadable
/// record refuses; a Purging record resumes.
#[test]
fn a_stale_holder_cannot_purge() {
    let held = Stored::Token { generation: 5, lease_revision: 2 };
    assert_eq!(mutation_gate(Mutation::Purge, held, 5, 1), Gate::Stale);
    assert_eq!(mutation_gate(Mutation::Purge, held, 4, 9), Gate::Stale);
    assert_eq!(mutation_gate(Mutation::Purge, held, 0, 0), Gate::Stale, "a caller without a token is the lowest");
    assert_eq!(mutation_gate(Mutation::Purge, held, 5, 2), Gate::Claim);
    assert_eq!(mutation_gate(Mutation::Purge, held, 6, 0), Gate::Claim);
    assert_eq!(mutation_gate(Mutation::Purge, Stored::Unfenced, 0, 0), Gate::Claim);
    assert_eq!(mutation_gate(Mutation::Purge, Stored::Unreadable, u64::MAX, u64::MAX), Gate::Unavailable);
    let sealed = Stored::Token { generation: u64::MAX, lease_revision: u64::MAX };
    assert_eq!(mutation_gate(Mutation::Purge, sealed, 1, 1), Gate::Resume);
}

/// N12 (`mut_promote_admits_stale`): the same for a promote; a Purging record refuses it.
#[test]
fn a_stale_holder_cannot_promote() {
    let held = Stored::Token { generation: 5, lease_revision: 2 };
    assert_eq!(mutation_gate(Mutation::Promote, held, 5, 1), Gate::Stale);
    assert_eq!(mutation_gate(Mutation::Promote, held, 4, 9), Gate::Stale);
    assert_eq!(mutation_gate(Mutation::Promote, held, 5, 2), Gate::Admit);
    assert_eq!(mutation_gate(Mutation::Promote, Stored::Unfenced, 0, 0), Gate::Admit);
    assert_eq!(mutation_gate(Mutation::Promote, Stored::Unreadable, u64::MAX, u64::MAX), Gate::Unavailable);
    let sealed = Stored::Token { generation: u64::MAX, lease_revision: u64::MAX };
    assert_eq!(mutation_gate(Mutation::Promote, sealed, 9, 9), Gate::Stale);
}

/// N14 (`mut_detach_forgives_failed_close`, `mut_detach_forgives_held_cache`): a cache whose metadata was not saved, or that another reference
/// still holds, is owed, and `detach_reported` does not report it.
#[test]
fn a_detach_whose_cache_is_not_closed_is_not_reported() {
    assert!(!detach_reported(owed_after_close(0, false, 0)), "metadata not saved");
    assert!(!detach_reported(owed_after_close(0, true, 1)), "another reference still holds the cache");
    assert!(detach_reported(owed_after_close(0, true, 0)));
    assert!(!detach_reported(owed_after_close(4, true, 0)));
}

/// N8 (`mut_lineage_failed_is_none`): a failed definition read refuses; it is never recorded as "no lineage".
#[test]
fn a_failed_lineage_read_is_refused_not_recorded_as_none() {
    assert_eq!(lineage_record(DefRead::Failed), Lineage::Refuse);
    assert_eq!(lineage_record(DefRead::Source), Lineage::WithSource);
    assert_eq!(lineage_record(DefRead::NoSource), Lineage::WithoutSource);
    assert_eq!(lineage_record(DefRead::Missing), Lineage::WithoutSource);
}

/// N15 (`mut_boot_serves_unrecovered`): an export serves only when recovered with its definition saved; a lost lineage answers 410, any other
/// failure 503.
#[test]
fn an_export_that_failed_recovery_does_not_serve() {
    assert_eq!(boot_fate(Recovery::Recovered, true), Fate::Serve);
    assert_eq!(boot_fate(Recovery::Recovered, false), Fate::Withhold503);
    assert_eq!(boot_fate(Recovery::Failed, true), Fate::Withhold503);
    assert_eq!(boot_fate(Recovery::LineageLost, true), Fate::Withhold410);
}

/// `mut_local_remove_forgiven`: a removal of an export's local files with any failed file is not done; with none failed it is.
#[test]
fn a_local_removal_is_done_only_with_every_file_gone() {
    assert!(!local_files_done(1), "one file could not be removed");
    assert!(!local_files_done(8));
    assert!(local_files_done(0), "every file gone: done");
}

/// `mut_detach_forgets_withheld`: a detach is refused while a retry can still serve the export; one that can never serve is detached.
#[test]
fn a_detach_gives_up_only_an_export_that_can_never_serve() {
    assert!(!detach_withheld(Fate::Withhold503, false));
    assert!(detach_withheld(Fate::Withhold503, true));
    assert!(detach_withheld(Fate::Withhold410, false));
}
