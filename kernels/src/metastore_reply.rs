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
//! * [`refused_delete`]: a conditional delete refused on its version while the key reads back absent is done (Azure and SeaweedFS answer 412 for
//!   an absent key where S3 answers 404); present, it is a refusal; unreadable, it is no answer, never "gone".
//! * [`after_throttle`]: a write sent again after a 429 that is then refused may have been refused by its own first landing: no answer.
//! * [`generation_condition`]: the condition a version label becomes on Google Cloud Storage. It is never 0, which there means "only if the
//!   object is absent": a label that is no generation becomes one no object has.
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

/// What a create refused as "exists" means once the key was read back. The ensures is the property (the verdict each readback must yield),
/// not a second copy of the body: present is a refusal, absent is a concurrent delete (never a refusal), unreadable is no answer.
pub fn refused_create(r: Readback) -> (a: Answer)
    ensures
        r == Readback::Present ==> verdict_spec(Call::Create, a) == Verdict::Rejected,
        r == Readback::Absent ==> verdict_spec(Call::Create, a) == Verdict::DeletedConcurrently,
        r == Readback::Unreadable ==> verdict_spec(Call::Create, a) == Verdict::Ambiguous,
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

/// What the answer to a write means when the same write was `resent` after a throttle (429). A throttle is taken as no answer: whatever the store
/// says of it, the first send may have applied, and its own landing then refuses the repeat. So a repeat that applied is a reply, and a repeat that
/// was refused, or found the key absent, is not: the caller reads back.
pub fn after_throttle(resent: bool, a: Answer) -> (r: Answer)
    ensures
        !resent ==> r == a,
        resent ==> forall|c: Call| #[trigger] verdict_spec(c, r) == Verdict::Applied || verdict_spec(c, r) == Verdict::Ambiguous,
        resent && a == Answer::Applied ==> r == a,
{
    if resent && !matches!(a, Answer::Applied) {
        #[cfg(not(feature = "mut_throttled_repeat_believed"))]
        { Answer::Other }
        #[cfg(feature = "mut_throttled_repeat_believed")]
        { a }
    } else {
        a
    }
}

/// What a conditional delete refused on its version means once the key was read back.
pub fn refused_delete(r: Readback) -> (a: Answer)
    ensures
        r == Readback::Present ==> verdict_spec(Call::DeleteIf, a) == Verdict::Rejected,
        r == Readback::Absent ==> verdict_spec(Call::DeleteIf, a) == Verdict::Applied,
        r == Readback::Unreadable ==> verdict_spec(Call::DeleteIf, a) == Verdict::Ambiguous,
{
    match r {
        Readback::Present => Answer::ConditionFailed,
        Readback::Absent => Answer::Absent,
        Readback::Unreadable => {
            #[cfg(not(feature = "mut_refused_delete_unread_is_gone"))]
            { Answer::Other }
            #[cfg(feature = "mut_refused_delete_unread_is_gone")]
            { Answer::Absent }
        },
    }
}

/// A generation no object has: Google's are microsecond timestamps.
pub const NO_GENERATION: u64 = 1;

/// The generation to condition on for a version label (`None`: the label is no number).
pub fn generation_condition(label: Option<u64>) -> (g: u64)
    ensures
        g != 0,
        g == (match label { Some(n) => if n != 0 { n } else { NO_GENERATION }, None => NO_GENERATION }),
{
    match label {
        Some(n) => {
            #[cfg(not(feature = "mut_generation_zero_kept"))]
            { if n != 0 { n } else { NO_GENERATION } }
            #[cfg(feature = "mut_generation_zero_kept")]
            { n }
        },
        None => NO_GENERATION,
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

/// A create refused with the key read back absent is a concurrent delete, never "already exists": `refused_create`'s ensures carries it (red under
/// `mut_metastore_deleted_is_exists`); here, the verdicts a refusal's answers map to.
pub proof fn thm_a_concurrent_delete_is_never_a_refusal()
    ensures
        verdict_spec(Call::Create, Answer::Deleted) == Verdict::DeletedConcurrently,
        verdict_spec(Call::Create, Answer::Deleted) != Verdict::Rejected,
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
