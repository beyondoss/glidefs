//! `manifest_publish::absent_after_refusal` and the Gone arm of `publish_manifest`. Red under `mut_create_conflict_retries`.
//!
//! The S3 conditional-writes documentation: a create-only PUT gets 409 when a DELETE of the key succeeded before the PUT completed, and 412 when
//! the key exists. On a volume manifest the deleters are the purge and a fork rollback, so an absent re-read after either refusal is a delete
//! that happened: the writer is abandoned, never retried (a retry would re-create a purged volume).
use glidefs_kernels::manifest_publish::{
    AbsentVerdict, Ending, Failure, Refusal, Resolution, absent_after_refusal, ending_of,
    latches_fence, on_conflict,
};

/// The reviewer's schedule: X purges N (stamps token MAX, tears down, DELETEs N) while Y, holding no version, sends a create-only PUT. S3 refuses
/// Y with 409 because the DELETE won; Y re-reads the key and finds it absent.
#[test]
fn a_create_only_409_with_an_absent_object_is_a_purge_not_a_retry() {
    // The re-read is absent: `on_conflict` says Gone, and the 409 kind does not turn it into a retry.
    assert_eq!(on_conflict(None, b"ours", 0, 0), Resolution::Gone);
    assert_eq!(
        absent_after_refusal(Refusal::CreateConflict),
        AbsentVerdict::Purged
    );
    assert_eq!(
        ending_of(Failure::Gone),
        Ending::Abandon,
        "Y abandons: nothing re-creates the purged volume"
    );
}

/// The 412 variant: Y's create got 412 (the key existed), the purge then deleted it, Y re-reads None.
#[test]
fn a_412_with_an_absent_object_is_a_purge_too() {
    assert_eq!(
        absent_after_refusal(Refusal::KeyExisted),
        AbsentVerdict::Purged
    );
}

/// A publish that lost its rebase race for the whole bound halts: terminal, dirty blocks kept, never retried by the drain.
#[test]
fn a_raced_publish_halts() {
    assert_eq!(ending_of(Failure::Raced), Ending::Halt);
}

/// Every failure that ends the scheduler latches the fence, `Raced` included: a halted scheduler with the write path still acking is the NEW-5
/// bug. Red under `mut_halt_without_fence`.
#[test]
fn every_failure_latches_the_fence() {
    for f in [
        Failure::Fenced,
        Failure::Gone,
        Failure::Conflict,
        Failure::Unversioned,
        Failure::Raced,
    ] {
        assert!(
            latches_fence(f),
            "{f:?} ends the scheduler but leaves writes acked"
        );
    }
}
