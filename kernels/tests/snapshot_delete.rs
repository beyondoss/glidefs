//! `snapshot_delete::step`: a snapshot delete's requests, driven the way `ExportRouter::delete_export_snapshot` drives them. Red under
//! `mut_snapshot_delete_ix_before_tomb`, `mut_snapshot_delete_markers_before_ix`, `mut_snapshot_delete_error_is_done`, and the liveness partner
//! `mut_snapshot_delete_stops_after_the_tomb`.
use glidefs_kernels::snapshot_delete::{go_of, start, step, Fail, Next, Obs};

/// The requests of a delete whose every step answers `answers`, in order, ending at the first `Done` or `Fail`.
fn run(answers: &[Obs]) -> Vec<Next> {
    let (mut d, mut n) = start();
    let mut out = vec![n];
    for a in answers {
        if matches!(n, Next::Done | Next::Fail(_)) {
            break;
        }
        (d, n) = step(d, *a);
        out.push(n);
    }
    out
}

#[test]
fn the_tomb_comes_first_then_the_entry_then_the_markers() {
    assert_eq!(run(&[Obs::Ok, Obs::Ok, Obs::Ok]), vec![Next::PutTomb, Next::DeleteEntry, Next::DeleteMarkers, Next::Done]);
}

#[test]
fn a_failed_step_is_an_error_never_a_done() {
    for k in 0..3 {
        let mut answers = vec![Obs::Ok; k];
        answers.push(Obs::Err);
        let out = run(&answers);
        assert_eq!(*out.last().unwrap(), Next::Fail(Fail::Step), "a failure at step {k}");
        assert!(!out.contains(&Next::Done));
    }
}

#[test]
fn an_ended_delete_writes_nothing_more() {
    let (d, _) = start();
    let (d, _) = step(d, Obs::Err);
    assert_eq!(step(d, Obs::Ok).1, Next::Fail(Fail::Ended));
}

/// Red under `mut_snapshot_delete_go_any`: the go-ahead to delete is minted for the two deletes that follow the tomb, never for the tomb's own request
/// or a terminal one. Liveness partner: a delete whose steps land is handed it for both.
#[test]
fn the_go_ahead_is_minted_for_the_two_deletes_only() {
    assert!(go_of(Next::PutTomb).is_none());
    assert!(go_of(Next::Done).is_none());
    assert!(go_of(Next::Fail(Fail::Step)).is_none());
    assert!(go_of(Next::Fail(Fail::Ended)).is_none());
    let (d, n) = start();
    assert!(go_of(n).is_none(), "the first request is the tomb's");
    let (d, n) = step(d, Obs::Ok);
    assert!(go_of(n).is_some(), "the entry's delete follows the landed tomb");
    let (_d, n) = step(d, Obs::Ok);
    assert!(go_of(n).is_some(), "the markers' delete follows the entry");
}

/// Red under `mut_snapshot_delete_go_markers_is_entry`: the go-ahead names its delete, so the entry's performer refuses the markers' go-ahead and the
/// markers' performer the entry's. Liveness partner: each request is handed its own.
#[test]
fn the_go_ahead_names_its_delete() {
    assert!(go_of(Next::DeleteEntry).unwrap().is_entry(), "the entry's request is handed the entry's go-ahead");
    assert!(!go_of(Next::DeleteMarkers).unwrap().is_entry(), "the markers' request is not handed the entry's");
}
