//! `manifest_publish::json_fate` / `reread_after`: what a failed conditional PUT of a small JSON object (`put_json_guarded`) means once the key is
//! re-read. Red under `mut_json_foreign_refusal_done`, `mut_json_deleted_is_conflict`, `mut_json_definite_rereads` and `mut_ambiguous_not_landed`.
use glidefs_kernels::manifest_publish::{JsonFate, PutErr, json_fate, reread_after};

const OURS: &[u8] = b"{\"a\":1}";

#[test]
fn a_landed_put_is_done_whatever_the_client_reported() {
    for e in [PutErr::Refused, PutErr::Ambiguous] {
        assert!(reread_after(e));
        assert_eq!(json_fate(e, Some(OURS), OURS), JsonFate::Done, "{e:?}");
    }
}

#[test]
fn a_refusal_over_other_bytes_is_a_conflict() {
    assert_eq!(
        json_fate(PutErr::Refused, Some(b"{\"theirs\":1}"), OURS),
        JsonFate::Conflict
    );
}

#[test]
fn a_refusal_with_the_key_gone_is_a_delete() {
    assert_eq!(json_fate(PutErr::Refused, None, OURS), JsonFate::Deleted);
}

#[test]
fn an_error_with_nothing_landed_stands() {
    assert_eq!(
        json_fate(PutErr::Ambiguous, Some(b"other"), OURS),
        JsonFate::Failed
    );
    assert_eq!(json_fate(PutErr::Ambiguous, None, OURS), JsonFate::Failed);
}

#[test]
fn a_definite_error_is_not_read_back() {
    assert!(!reread_after(PutErr::Definite));
    assert_eq!(
        json_fate(PutErr::Definite, Some(OURS), OURS),
        JsonFate::Failed
    );
}
