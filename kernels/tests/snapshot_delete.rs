//! `snapshot_delete::step`: a snapshot delete's requests, driven the way `ExportRouter::delete_export_snapshot` drives them. Red under
//! `mut_snapshot_delete_ix_before_tomb`, `mut_snapshot_delete_markers_before_ix`, `mut_snapshot_delete_error_is_done`, and the liveness partner
//! `mut_snapshot_delete_stops_after_the_tomb`.
use glidefs_kernels::snapshot_delete::{Fail, Next, Obs, start, step};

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
    assert_eq!(
        run(&[Obs::Ok, Obs::Ok, Obs::Ok]),
        vec![
            Next::PutTomb,
            Next::DeleteEntry,
            Next::DeleteMarkers,
            Next::Done
        ]
    );
}

#[test]
fn a_failed_step_is_an_error_never_a_done() {
    for k in 0..3 {
        let mut answers = vec![Obs::Ok; k];
        answers.push(Obs::Err);
        let out = run(&answers);
        assert_eq!(
            *out.last().unwrap(),
            Next::Fail(Fail::Step),
            "a failure at step {k}"
        );
        assert!(!out.contains(&Next::Done));
    }
}

#[test]
fn an_ended_delete_writes_nothing_more() {
    let (d, _) = start();
    let (d, _) = step(d, Obs::Err);
    assert_eq!(step(d, Obs::Ok).1, Next::Fail(Fail::Ended));
}
