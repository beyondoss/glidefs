//! `snapshot_objects::snapshot_reported`: a cut is reported only with its manifest persisted and its index entry saved, and is reported then.
//! Red under `mut_report_without_index` and `mut_report_refuses_an_indexed_cut`.
use glidefs_kernels::snapshot_objects::snapshot_reported;

#[test]
fn a_cut_is_reported_exactly_when_persisted_and_indexed() {
    for persisted in [false, true] {
        for indexed in [false, true] {
            assert_eq!(
                snapshot_reported(persisted, indexed),
                persisted && indexed,
                "persisted={persisted} indexed={indexed}"
            );
        }
    }
    assert!(
        !snapshot_reported(true, false),
        "a cut whose index entry is not saved is not reported"
    );
    assert!(
        snapshot_reported(true, true),
        "the retry that saves the entry is reported"
    );
}
