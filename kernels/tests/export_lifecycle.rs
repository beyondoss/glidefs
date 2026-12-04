//! The export-lifecycle kernels (`glidefs_kernels::export_lifecycle`, `detach_kernel::drained`) as the router calls them. Each test is red under
//! the `mut_*` feature named in its doc (`cargo test -p glidefs-kernels --features mut_x --test export_lifecycle`).

use glidefs_kernels::detach_kernel::{detach_reported, drained};
use glidefs_kernels::export_lifecycle::{
    Boot, DefRead, Gate, Lineage, Mutation, Stored, boot_verdict, lineage_record, mutation_gate, owed_after_close, unwind_removes_local_files,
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
    assert!(!drained(0, 5, 0), "claimed 0 while blocks are dirty (waiting for backfill)");
    assert!(!drained(0, 0, 3), "claimed 0 while blocks are syncing");
    assert!(!drained(2, 0, 0));
    assert!(drained(0, 0, 0));
}

/// N7 (`mut_purge_admits_stale`): a purge with a token below the store's is refused; at or above, or against an unfenced volume, admitted.
#[test]
fn a_stale_holder_cannot_purge() {
    let held = Stored::Token { generation: 5, lease_revision: 2 };
    assert_eq!(mutation_gate(Mutation::Purge, held, 5, 1), Gate::Stale);
    assert_eq!(mutation_gate(Mutation::Purge, held, 4, 9), Gate::Stale);
    assert_eq!(mutation_gate(Mutation::Purge, held, 0, 0), Gate::Stale, "a caller without a token is the lowest");
    assert_eq!(mutation_gate(Mutation::Purge, held, 5, 2), Gate::Admit);
    assert_eq!(mutation_gate(Mutation::Purge, held, 6, 0), Gate::Admit);
    assert_eq!(mutation_gate(Mutation::Purge, Stored::Unfenced, 0, 0), Gate::Admit);
    assert_eq!(mutation_gate(Mutation::Purge, Stored::Unreadable, u64::MAX, u64::MAX), Gate::Unavailable);
}

/// N12 (`mut_promote_admits_stale`): the same for a promote.
#[test]
fn a_stale_holder_cannot_promote() {
    let held = Stored::Token { generation: 5, lease_revision: 2 };
    assert_eq!(mutation_gate(Mutation::Promote, held, 5, 1), Gate::Stale);
    assert_eq!(mutation_gate(Mutation::Promote, held, 4, 9), Gate::Stale);
    assert_eq!(mutation_gate(Mutation::Promote, held, 5, 2), Gate::Admit);
    assert_eq!(mutation_gate(Mutation::Promote, Stored::Unfenced, 0, 0), Gate::Admit);
    assert_eq!(mutation_gate(Mutation::Promote, Stored::Unreadable, u64::MAX, u64::MAX), Gate::Unavailable);
}

/// N14 (`mut_detach_forgives_failed_close`): a cache that failed to close is owed, and `detach_reported` does not report it.
#[test]
fn a_detach_whose_cache_did_not_close_is_not_reported() {
    assert!(!detach_reported(owed_after_close(0, false)));
    assert!(detach_reported(owed_after_close(0, true)));
    assert!(!detach_reported(owed_after_close(4, true)));
    assert!(!detach_reported(owed_after_close(4, false)));
}

/// N8 (`mut_lineage_failed_is_none`): a failed definition read refuses; it is never recorded as "no lineage".
#[test]
fn a_failed_lineage_read_is_refused_not_recorded_as_none() {
    assert_eq!(lineage_record(DefRead::Failed), Lineage::Refuse);
    assert_eq!(lineage_record(DefRead::Source), Lineage::WithSource);
    assert_eq!(lineage_record(DefRead::NoSource), Lineage::WithoutSource);
    assert_eq!(lineage_record(DefRead::Missing), Lineage::WithoutSource);
}

/// N15 (`mut_boot_serves_with_failures`): any unreadable map, unreadable definition, failed recovery or unsaved definition refuses the boot.
#[test]
fn a_boot_with_a_failed_recovery_does_not_serve() {
    assert_eq!(boot_verdict(0, 0, 0, 0), Boot::Serve);
    assert_eq!(boot_verdict(1, 0, 0, 0), Boot::Refuse);
    assert_eq!(boot_verdict(0, 1, 0, 0), Boot::Refuse);
    assert_eq!(boot_verdict(0, 0, 1, 0), Boot::Refuse);
    assert_eq!(boot_verdict(0, 0, 0, 1), Boot::Refuse);
}
