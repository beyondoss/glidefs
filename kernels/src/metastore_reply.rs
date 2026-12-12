//! What a store's answer to a metadata-store call means (`glidefs::metastore::objects`): a pure decision proven with Verus and called
//! verbatim by the production backend, over every create, conditional put and conditional delete it issues.
//!
//! The store's answer is an [`Answer`]: it applied the call, refused it on its condition (412, 409), said the key is absent (404), or
//! failed in a way that does not say whether the call applied (a transport error, a timeout, a 5xx, a throttle). The verdict is the
//! contract's reply, or `Ambiguous` (clause C10: the call may or may not have applied, at any time after it returned).
//!
//! * [`thm_only_a_definite_answer_is_a_reply`]: a verdict other than `Ambiguous` follows only from `Applied`, `ConditionFailed` or `Absent`;
//!   an `Other` answer is `Ambiguous` for every call. A failure is never read as "not applied".
//! * [`thm_a_condition_failure_is_never_ambiguous`] (liveness partner): `Applied` and `ConditionFailed` always get a reply, so a caller
//!   that reads a refusal is never told the call is unknown. Ranking: none needed (a total, non-recursive function).
//! * [`thm_a_create_never_reads_absence`]: a create answered "absent" is `Ambiguous` (a 404 on a create-only write is not a reply S3
//!   gives), and a conditional put on an absent key is `Rejected` (clause C2: stale or absent is `Precondition`).
//!
//! * [`thm_a_concurrent_delete_is_never_a_refusal`]: a create the store refused as "exists" while the key reads back ABSENT is
//!   `DeletedConcurrently` (S3's create-only 409: a delete won the race), never `Rejected` (`AlreadyExists`). [`refused_create`] is the
//!   readback decision: present is `ConditionFailed`, absent is `Deleted`, unreadable is `Other`. The trait reports the fact; the caller's kernel
//!   decides whether to re-create (an inc tomb is; a snapshot must not be, D26 DIS-1).
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red): `mut_metastore_other_is_rejected` (an unknown failure is read as
//! "not applied": red on `thm_only_a_definite_answer_is_a_reply`), `mut_metastore_deleted_is_exists` (red on `thm_a_concurrent_delete_is_never_a_refusal`).

use vstd::prelude::*;

verus! {

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Call {
    /// Write iff the key is absent.
    Create,
    /// Write iff the key holds the named version.
    PutIf,
    /// Remove iff the key holds the named version.
    DeleteIf,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Answer {
    /// The store applied the call.
    Applied,
    /// The store refused it on its condition (412 or 409).
    ConditionFailed,
    /// The store says the key is absent (404).
    Absent,
    /// A create was refused as "exists" (a 409 or a 412) and the key was then read back ABSENT: a delete removed the key while the create
    /// was in flight (S3's create-only 409 means exactly that). The create did not apply and the key is absent now.
    Deleted,
    /// No usable answer: a transport error, a timeout, a 5xx, a throttle.
    Other,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    /// The call applied.
    Applied,
    /// The call did not apply, because its condition failed.
    Rejected,
    /// The call may or may not have applied.
    Ambiguous,
    /// A create did not apply because the key was removed while it was in flight; it is absent now. Not `AlreadyExists`. The caller's kernel
    /// decides whether to re-create.
    DeletedConcurrently,
}

#[cfg(not(any(feature = "mut_metastore_other_is_rejected", feature = "mut_metastore_deleted_is_exists")))]
pub open spec fn verdict_spec(c: Call, a: Answer) -> Verdict {
    match (c, a) {
        (_, Answer::Applied) => Verdict::Applied,
        (_, Answer::ConditionFailed) => Verdict::Rejected,
        // a conditional put on an absent key is refused (C2); a conditional delete of an absent key is done (C7: gone)
        (Call::PutIf, Answer::Absent) => Verdict::Rejected,
        (Call::DeleteIf, Answer::Absent) => Verdict::Applied,
        // a create-only write is never answered "absent"
        (Call::Create, Answer::Absent) => Verdict::Ambiguous,
        (Call::Create, Answer::Deleted) => Verdict::DeletedConcurrently,
        // a concurrent delete is read back for a create only
        (_, Answer::Deleted) => Verdict::Ambiguous,
        (_, Answer::Other) => Verdict::Ambiguous,
    }
}

/// Mutations: an answer that does not say whether the call applied is read as "not applied"; a create refused with the key absent is read
/// as "already exists".
#[cfg(any(feature = "mut_metastore_other_is_rejected", feature = "mut_metastore_deleted_is_exists"))]
pub open spec fn verdict_spec(c: Call, a: Answer) -> Verdict {
    match (c, a) {
        (_, Answer::Applied) => Verdict::Applied,
        (_, Answer::ConditionFailed) => Verdict::Rejected,
        (Call::PutIf, Answer::Absent) => Verdict::Rejected,
        (Call::DeleteIf, Answer::Absent) => Verdict::Applied,
        (Call::Create, Answer::Absent) => Verdict::Ambiguous,
        (Call::Create, Answer::Deleted) => if cfg!(feature = "mut_metastore_deleted_is_exists") { Verdict::Rejected } else { Verdict::DeletedConcurrently },
        (_, Answer::Deleted) => Verdict::Ambiguous,
        (_, Answer::Other) => if cfg!(feature = "mut_metastore_other_is_rejected") { Verdict::Rejected } else { Verdict::Ambiguous },
    }
}

pub fn verdict(c: Call, a: Answer) -> (v: Verdict)
    ensures
        v == verdict_spec(c, a),
{
    match (c, a) {
        (_, Answer::Applied) => Verdict::Applied,
        (_, Answer::ConditionFailed) => Verdict::Rejected,
        (Call::PutIf, Answer::Absent) => Verdict::Rejected,
        (Call::DeleteIf, Answer::Absent) => Verdict::Applied,
        (Call::Create, Answer::Absent) => Verdict::Ambiguous,
        (Call::Create, Answer::Deleted) => {
            #[cfg(not(feature = "mut_metastore_deleted_is_exists"))]
            { Verdict::DeletedConcurrently }
            #[cfg(feature = "mut_metastore_deleted_is_exists")]
            { Verdict::Rejected }
        },
        (_, Answer::Deleted) => Verdict::Ambiguous,
        (_, Answer::Other) => {
            #[cfg(not(feature = "mut_metastore_other_is_rejected"))]
            { Verdict::Ambiguous }
            #[cfg(feature = "mut_metastore_other_is_rejected")]
            { Verdict::Rejected }
        },
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Readback {
    /// The key exists.
    Present,
    /// The key does not exist (404).
    Absent,
    /// The read failed: no answer.
    Unreadable,
}

/// What a create refused as "exists" means once the key was read back: present, it exists; absent, a delete won; unreadable, no answer.
#[cfg(not(feature = "mut_metastore_deleted_is_exists"))]
pub open spec fn refused_create_spec(r: Readback) -> Answer {
    match r {
        Readback::Present => Answer::ConditionFailed,
        Readback::Absent => Answer::Deleted,
        Readback::Unreadable => Answer::Other,
    }
}

/// Mutation: an absent key after a refused create is read as "exists".
#[cfg(feature = "mut_metastore_deleted_is_exists")]
pub open spec fn refused_create_spec(r: Readback) -> Answer {
    match r {
        Readback::Present => Answer::ConditionFailed,
        Readback::Absent => Answer::ConditionFailed,
        Readback::Unreadable => Answer::Other,
    }
}

pub fn refused_create(r: Readback) -> (a: Answer)
    ensures
        a == refused_create_spec(r),
{
    match r {
        Readback::Present => Answer::ConditionFailed,
        Readback::Absent => {
            #[cfg(not(feature = "mut_metastore_deleted_is_exists"))]
            { Answer::Deleted }
            #[cfg(feature = "mut_metastore_deleted_is_exists")]
            { Answer::ConditionFailed }
        },
        Readback::Unreadable => Answer::Other,
    }
}

/// The row's whole text: a verdict other than `Ambiguous` follows only from a definite answer; an `Other` answer is `Ambiguous` for every call.
pub proof fn thm_only_a_definite_answer_is_a_reply(c: Call, a: Answer)
    ensures
        verdict_spec(c, a) != Verdict::Ambiguous ==> a != Answer::Other,
        a == Answer::Other ==> verdict_spec(c, a) == Verdict::Ambiguous,
{
}

/// Liveness partner: a refusal on the condition and an applied call always get a reply.
pub proof fn thm_a_condition_failure_is_never_ambiguous(c: Call)
    ensures
        verdict_spec(c, Answer::Applied) == Verdict::Applied,
        verdict_spec(c, Answer::ConditionFailed) == Verdict::Rejected,
{
}

/// A create refused with the key read back absent is a concurrent delete, never "already exists" (red under `mut_metastore_deleted_is_exists`).
pub proof fn thm_a_concurrent_delete_is_never_a_refusal()
    ensures
        verdict_spec(Call::Create, refused_create_spec(Readback::Absent)) == Verdict::DeletedConcurrently,
        verdict_spec(Call::Create, refused_create_spec(Readback::Absent)) != Verdict::Rejected,
        verdict_spec(Call::Create, refused_create_spec(Readback::Present)) == Verdict::Rejected,
        verdict_spec(Call::Create, refused_create_spec(Readback::Unreadable)) == Verdict::Ambiguous,
        verdict_spec(Call::PutIf, Answer::Deleted) == Verdict::Ambiguous,
{
}

pub proof fn thm_a_create_never_reads_absence()
    ensures
        verdict_spec(Call::Create, Answer::Absent) == Verdict::Ambiguous,
        verdict_spec(Call::PutIf, Answer::Absent) == Verdict::Rejected,
        verdict_spec(Call::DeleteIf, Answer::Absent) == Verdict::Applied,
{
}

} // verus!
