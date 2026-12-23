//! `glidefs_kernels::local_debt` as the router calls it. Each test is red under the `mut_*` feature named in its doc
//! (`cargo test -p glidefs-kernels --features mut_x --test local_debt`).

use glidefs_kernels::cache_loss::Local;
use glidefs_kernels::head_kernel::{Class, Life, Manifest, create};
use glidefs_kernels::local_debt::{ClearAnswer, Debt, HeadSeen, Open, Step, debt, id_cleared, id_done, may_rollback, needs_head, open_step, step};

const ME: Option<u128> = Some(7);
const ID: Local = Local::Attached(9);

fn head(mark: u128) -> HeadSeen {
    HeadSeen::Read(*create(1, 1, 0, 5, Life::Live, 0, Manifest::Inline(0), 7, Class::Instance, mark).expect("a create").head())
}

/// `mut_debt_forgets_disk`: unpublished blocks on disk are owed whatever this process remembers.
#[test]
fn blocks_on_disk_are_owed() {
    assert_eq!(debt(Some(3), Some(ID), head(9), Some(1), ME, 5), Debt::Owed);
}

/// `mut_debt_ignores_mark`: a mark of this directory's with nothing unpublished is still owed: the detach has to clear it.
#[test]
fn a_standing_mark_is_owed() {
    assert_eq!(debt(Some(0), Some(ID), head(9), Some(1), ME, 5), Debt::Owed);
    assert_eq!(debt(Some(0), Some(ID), head(0), Some(1), ME, 5), Debt::Nothing);
}

/// `mut_debt_unknown_is_nothing`: an unreadable directory or head is never "nothing".
#[test]
fn what_cannot_be_read_is_not_nothing() {
    for d in [debt(None, Some(ID), head(9), None, ME, 5), debt(Some(1), None, head(9), None, ME, 5), debt(Some(1), Some(ID), HeadSeen::NotRead, None, ME, 5), debt(Some(1), Some(ID), HeadSeen::Absent, None, ME, 5)] {
        assert_eq!(step(d), Step::Refuse, "{d:?}");
    }
}

/// `mut_debt_never_taken_up` (liveness): what is owed and readable is taken up, never refused for ever.
#[test]
fn an_owed_volume_is_taken_up() {
    assert_eq!(step(Debt::Owed), Step::TakeUp);
}

/// `mut_dir_opens_as_any_volume`: a directory that records another pool is not opened as this volume.
#[test]
fn another_volumes_directory_is_refused_or_started_afresh() {
    assert_eq!(open_step(false, Debt::Owed), Open::Refuse);
    assert_eq!(open_step(false, Debt::Unknown), Open::Refuse);
    assert_eq!(open_step(false, Debt::Nothing), Open::Afresh);
    assert_eq!(open_step(true, Debt::Owed), Open::AsItIs);
}

/// `mut_rollback_over_owed`: no loss is accepted on the node that still holds the writes; a damaged directory's way out stays open.
#[test]
fn a_node_that_owes_takes_no_rollback() {
    assert!(!may_rollback(Debt::Owed, false));
    assert!(!may_rollback(Debt::Unknown, false));
    assert!(may_rollback(Debt::Unknown, true));
    assert!(may_rollback(Debt::Owed, true), "files that cannot be opened here are not held back");
    assert!(may_rollback(Debt::Nothing, false));
}

/// A clean detach asks the store nothing afterwards.
#[test]
fn nothing_owed_needs_no_head() {
    assert!(!needs_head(Some(0), Some(Local::Absent)));
    assert!(needs_head(Some(0), Some(ID)));
    assert_eq!(debt(Some(0), Some(Local::Absent), HeadSeen::NotRead, None, None, 0), Debt::Nothing);
}

/// `mut_id_gone_unacked`: the id stays until the clear is acknowledged, and goes for a directory that owes nothing.
#[test]
fn the_id_goes_only_after_an_acknowledged_clear() {
    assert!(id_cleared(ClearAnswer::Acked).is_some());
    assert!(id_cleared(ClearAnswer::Failed).is_none());
    // `mut_id_gone_unsent`: a clear that never reached the head answers nothing.
    assert!(id_cleared(ClearAnswer::Unsent).is_none());
    assert!(id_done(Debt::Nothing).is_some());
    assert!(id_done(Debt::Owed).is_none() && id_done(Debt::Unknown).is_none());
}
