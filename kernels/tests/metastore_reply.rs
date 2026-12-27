//! `metastore_reply`: what a store's answer to a create, conditional put or conditional delete means. Red under
//! `mut_metastore_other_is_rejected`.
use glidefs_kernels::metastore_reply::{Answer, Call, Readback, Verdict, NO_GENERATION, after_throttle, generation_condition, refused_create, refused_delete, verdict};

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
        assert_eq!(verdict(c, Answer::ConditionFailed), Verdict::Rejected, "{c:?}");
    }
    assert_eq!(verdict(Call::PutIf, Answer::Absent), Verdict::Rejected);
    assert_eq!(verdict(Call::DeleteIf, Answer::Absent), Verdict::Applied);
    assert_eq!(verdict(Call::Create, Answer::Absent), Verdict::Ambiguous);
}

#[test]
fn a_create_deleted_concurrently_is_not_already_exists() {
    let v = |r| verdict(Call::Create, refused_create(r));
    assert_eq!(v(Readback::Absent), Verdict::DeletedConcurrently, "a refused create whose key reads absent: a delete won");
    assert_eq!(v(Readback::Present), Verdict::Rejected, "a refused create with the key present is AlreadyExists");
    assert_eq!(v(Readback::Unreadable), Verdict::Ambiguous);
    assert_eq!(verdict(Call::PutIf, Answer::Deleted), Verdict::Ambiguous);
}

#[test]
fn a_refused_delete_is_read_from_its_key() {
    let read = |r| verdict(Call::DeleteIf, refused_delete(r));
    assert_eq!(read(Readback::Present), Verdict::Rejected);
    assert_eq!(read(Readback::Absent), Verdict::Applied);
    assert_eq!(read(Readback::Unreadable), Verdict::Ambiguous);
}

#[test]
fn a_label_never_becomes_only_if_absent() {
    assert_eq!(generation_condition(Some(1_798_327_623_201_128)), 1_798_327_623_201_128);
    assert_eq!(generation_condition(Some(0)), NO_GENERATION);
    assert_eq!(generation_condition(None), NO_GENERATION);
}

#[test]
fn a_refused_repeat_after_a_throttle_is_no_answer() {
    for c in CALLS {
        for a in [Answer::ConditionFailed, Answer::Absent, Answer::Deleted, Answer::Other] {
            assert_eq!(verdict(c, after_throttle(true, a)), Verdict::Ambiguous, "{c:?} {a:?}");
            assert_eq!(after_throttle(false, a), a);
        }
        assert_eq!(verdict(c, after_throttle(true, Answer::Applied)), Verdict::Applied, "{c:?}");
    }
}
