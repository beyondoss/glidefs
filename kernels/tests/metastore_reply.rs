//! `metastore_reply`: what a store's answer to a create, conditional put or conditional delete means. Red under
//! `mut_metastore_other_is_rejected`.
use glidefs_kernels::metastore_reply::{Answer, Call, Readback, Verdict, refused_create, verdict};

const CALLS: [Call; 3] = [Call::Create, Call::PutIf, Call::DeleteIf];

#[test]
fn an_unknown_failure_is_ambiguous() {
    for c in CALLS {
        assert_eq!(verdict(c, Answer::Other), Verdict::Ambiguous, "{c:?}");
    }
}

#[test]
fn a_definite_answer_is_a_reply() {
    for c in CALLS {
        assert_eq!(verdict(c, Answer::Applied), Verdict::Applied, "{c:?}");
        assert_eq!(
            verdict(c, Answer::ConditionFailed),
            Verdict::Rejected,
            "{c:?}"
        );
    }
    assert_eq!(verdict(Call::PutIf, Answer::Absent), Verdict::Rejected);
    assert_eq!(verdict(Call::DeleteIf, Answer::Absent), Verdict::Applied);
    assert_eq!(verdict(Call::Create, Answer::Absent), Verdict::Ambiguous);
}

#[test]
fn a_create_deleted_concurrently_is_not_already_exists() {
    let v = |r| verdict(Call::Create, refused_create(r));
    assert_eq!(
        v(Readback::Absent),
        Verdict::DeletedConcurrently,
        "a refused create whose key reads absent: a delete won"
    );
    assert_eq!(
        v(Readback::Present),
        Verdict::Rejected,
        "a refused create with the key present is AlreadyExists"
    );
    assert_eq!(v(Readback::Unreadable), Verdict::Ambiguous);
    assert_eq!(verdict(Call::PutIf, Answer::Deleted), Verdict::Ambiguous);
}
