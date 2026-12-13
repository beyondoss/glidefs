//! `snapshot_put::put_step`: a snapshot's manifest is written create-only; a retry that finds its own bytes acks, one that finds different bytes
//! is a conflict. Red under `mut_snapshot_refuses_identical` (and `mut_s2_snapshot_overwrites`).
use glidefs_kernels::snapshot_put::{PutAction, PutEvent, PutState, put_step};

#[test]
fn the_first_write_is_create_only() {
    assert_eq!(
        put_step(PutState::Start, PutEvent::Begin),
        (PutState::Putting, PutAction::PutCreate)
    );
}

#[test]
fn a_retry_over_identical_bytes_acks_and_over_different_bytes_conflicts() {
    assert_eq!(
        put_step(PutState::Putting, PutEvent::Exists),
        (PutState::Reading, PutAction::ReadExisting)
    );
    assert_eq!(
        put_step(PutState::Reading, PutEvent::Read { same: true }),
        (PutState::Done, PutAction::Ack),
        "the same snapshot again is acked"
    );
    assert_eq!(
        put_step(PutState::Reading, PutEvent::Read { same: false }),
        (PutState::Done, PutAction::Conflict)
    );
}

#[test]
fn a_write_acks_and_a_vanished_object_is_written_again() {
    assert_eq!(
        put_step(PutState::Putting, PutEvent::Wrote),
        (PutState::Done, PutAction::Ack)
    );
    assert_eq!(
        put_step(PutState::Reading, PutEvent::Gone),
        (PutState::Putting, PutAction::PutCreate)
    );
}
