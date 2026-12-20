//! `snapshot_delete::step`: a snapshot delete's requests, driven the way `ExportRouter::delete_export_snapshot` drives them. Red under
//! `mut_snapshot_delete_ix_before_tomb`, `mut_snapshot_delete_markers_before_ix`, `mut_snapshot_delete_error_is_done`, and the liveness partner
//! `mut_snapshot_delete_stops_after_the_tomb`.
use glidefs_kernels::snapshot_delete::{start, start_go, step, step_go, AfterTomb, Del, Fail, Next, Obs, Phase};

/// The go-ahead the kernel hands the request that follows a step (`d`, `o`): only the step decides the request, so a test names the step.
fn go_after(d: Phase, o: Obs, inc: u128, sequence: u64) -> Option<AfterTomb> {
    step_go(Del { phase: d }, o, inc, sequence).1
}
/// The entry's go-ahead (the step after the landed tomb) and the markers' (after the landed entry delete).
fn entry_go(inc: u128, sequence: u64) -> AfterTomb {
    go_after(Phase::Tomb, Obs::Ok, inc, sequence).unwrap()
}
fn markers_go(inc: u128, sequence: u64) -> AfterTomb {
    go_after(Phase::Entry, Obs::Ok, inc, sequence).unwrap()
}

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
    assert!(go_after(Phase::Markers, Obs::Ok, 1, 7).is_none(), "Done");
    assert!(go_after(Phase::Tomb, Obs::Err, 1, 7).is_none(), "Fail(Step)");
    assert!(go_after(Phase::Ended, Obs::Ok, 1, 7).is_none(), "Fail(Ended)");
    assert!(start_go(1, 7).1.is_none(), "the first request is the tomb's");
    let ((d, _), _) = start_go(1, 7);
    let ((d, n), go) = step_go(d, Obs::Ok, 1, 7);
    assert!(go.is_some() && n == Next::DeleteEntry, "the entry's delete follows the landed tomb");
    let ((_, n), go) = step_go(d, Obs::Ok, 1, 7);
    assert!(go.is_some() && n == Next::DeleteMarkers, "the markers' delete follows the entry");
}

/// Red under `mut_snapshot_delete_go_markers_is_entry`: the go-ahead names its delete, so the entry's performer refuses the markers' go-ahead and the
/// markers' performer the entry's. Liveness partner: each request is handed its own.
#[test]
fn the_go_ahead_names_its_delete() {
    assert!(entry_go(1, 7).licenses_entry(1, 7), "the entry's request is handed the entry's go-ahead");
    assert!(!entry_go(1, 7).licenses_markers(1, 7), "and not the markers'");
    assert!(markers_go(1, 7).licenses_markers(1, 7), "the markers' request is handed the markers' go-ahead");
    assert!(!markers_go(1, 7).licenses_entry(1, 7), "and not the entry's");
}

/// Red under `mut_snapshot_delete_go_unbound`: the go-ahead is bound to the snapshot it was minted for, so another snapshot's delete is refused.
/// Liveness partner: the snapshot it names is licensed (`the_go_ahead_names_its_delete`).
#[test]
fn the_go_ahead_names_its_snapshot() {
    assert!(!entry_go(1, 7).licenses_entry(1, 8), "another sequence");
    assert!(!entry_go(1, 7).licenses_entry(2, 7), "another incarnation");
    assert!(!markers_go(1, 7).licenses_markers(1, 8), "another sequence");
    assert!(!markers_go(1, 7).licenses_markers(2, 7), "another incarnation");
}

/// The seeded pre-#389 behaviour, shown: with `mut_snapshot_delete_go_unbound` snapshot (1, 7)'s go-ahead licenses the delete of snapshot (2, 9).
#[cfg(feature = "mut_snapshot_delete_go_unbound")]
#[test]
fn bug_repro_an_unbound_go_ahead_licenses_another_snapshots_delete() {
    assert!(entry_go(1, 7).licenses_entry(2, 9), "another snapshot's entry delete is licensed");
    assert!(markers_go(1, 7).licenses_markers(2, 9), "another snapshot's markers delete is licensed");
}
