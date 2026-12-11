//! The end of an S3 multipart upload, as two decisions proven with Verus and driven verbatim by `block::pack::BoundedMultipart`.
//!
//! Axiom `E-s3-mpu`: an upload that was created (`CreateMultipartUpload`) and not completed holds its uploaded parts, which the store bills
//! as storage until the upload is aborted, and which no object listing shows. A `complete` that returns an error may or may not have landed;
//! an abort of an upload that is already complete or already gone is answered "no such upload" and changes nothing.
//!
//! An upload is [`Phase::Open`] from its creation, [`Phase::Completing`] from the moment `complete` is issued (until it answers),
//! [`Phase::Completed`] once `complete` answered `Ok`, [`Phase::Aborted`] once an abort was acknowledged (or the store said the upload no longer
//! exists). Every way an upload can end (a failed part, a failed stream, a failed or cancelled `complete`, the future dropped, a panic) leaves
//! it in one of those phases; [`needs_abort`] says which of them still hold parts. After a failed abort, [`abort_next`] says whether to retry
//! or to give up (counted, never silent).
//!
//! * [`thm_an_ended_upload_is_completed_or_aborted`]: for every phase, an upload that [`needs_abort`] says is finished is `Completed` or `Aborted`;
//!   no other phase ends without an abort.
//! * [`thm_a_failed_abort_is_never_forgotten`]: a failed abort is `Retry` or `GiveUp`, never `Done`.
//! * Liveness partners: [`thm_an_acknowledged_abort_is_done`] (an abort the store acknowledged, or answered "no such upload", ends the work),
//!   [`thm_a_failed_abort_ends_within_the_bound`] (ranking: `MAX_ABORT_ATTEMPTS - attempt`, which each `Retry` lowers by one; the last attempt
//!   gives up, so the abort loop ends under any store), [`thm_a_completed_upload_is_not_aborted`] (a finished upload is left alone).
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red): `mut_mp_open_not_aborted` (today: a failed stream or a dropped
//! future leaves the upload; red on `thm_an_ended_upload_is_completed_or_aborted`), `mut_mp_completing_not_aborted` (today: a failed
//! `complete` leaves the upload; same theorem), `mut_mp_failed_abort_is_done` (today's `let _ = abort()`; red on
//! `thm_a_failed_abort_is_never_forgotten`), `mut_mp_abort_never_gives_up` (the liveness partner: red on
//! `thm_a_failed_abort_ends_within_the_bound`).

use vstd::prelude::*;

verus! {

/// Failed aborts retried before the upload is given up on (counted, and left to the bucket's `AbortIncompleteMultipartUpload` rule).
pub const MAX_ABORT_ATTEMPTS: u32 = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    /// Created; parts may be in flight or uploaded.
    Open,
    /// `complete` was issued and has not answered (or answered an error).
    Completing,
    /// `complete` answered `Ok`: the object exists, no parts are held.
    Completed,
    /// An abort was acknowledged, or the store said the upload no longer exists.
    Aborted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reply {
    /// The store acknowledged the abort.
    Aborted,
    /// The store says no such upload (already completed or aborted).
    Gone,
    /// The abort did not get an answer or the store refused it.
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Next {
    /// The upload holds nothing.
    Done,
    /// Abort again.
    Retry,
    /// The bound is spent: count it loudly and leave it to the bucket's lifecycle rule.
    GiveUp,
}

#[cfg(not(any(feature = "mut_mp_open_not_aborted", feature = "mut_mp_completing_not_aborted")))]
pub open spec fn needs_abort_spec(p: Phase) -> bool {
    match p {
        Phase::Open => true,
        Phase::Completing => true,
        Phase::Completed => false,
        Phase::Aborted => false,
    }
}

/// Mutations: today's code aborts only after a failed part (the `Open` phase of every other end is left), and never after a failed `complete`.
#[cfg(any(feature = "mut_mp_open_not_aborted", feature = "mut_mp_completing_not_aborted"))]
pub open spec fn needs_abort_spec(p: Phase) -> bool {
    match p {
        Phase::Open => !cfg!(feature = "mut_mp_open_not_aborted"),
        Phase::Completing => !cfg!(feature = "mut_mp_completing_not_aborted"),
        Phase::Completed => false,
        Phase::Aborted => false,
    }
}

/// Does an upload that ended in phase `p` still hold parts the store bills for?
pub fn needs_abort(p: Phase) -> (b: bool)
    ensures
        b == needs_abort_spec(p),
{
    match p {
        Phase::Open => {
            #[cfg(not(feature = "mut_mp_open_not_aborted"))]
            { true }
            #[cfg(feature = "mut_mp_open_not_aborted")]
            { false }
        },
        Phase::Completing => {
            #[cfg(not(feature = "mut_mp_completing_not_aborted"))]
            { true }
            #[cfg(feature = "mut_mp_completing_not_aborted")]
            { false }
        },
        Phase::Completed => false,
        Phase::Aborted => false,
    }
}

#[cfg(not(any(feature = "mut_mp_failed_abort_is_done", feature = "mut_mp_abort_never_gives_up")))]
pub open spec fn abort_next_spec(attempt: u32, r: Reply) -> Next {
    match r {
        Reply::Aborted => Next::Done,
        Reply::Gone => Next::Done,
        Reply::Failed => if attempt + 1 < MAX_ABORT_ATTEMPTS { Next::Retry } else { Next::GiveUp },
    }
}

/// Mutations: today's `let _ = abort()` (a failed abort is done); an abort that retries for ever.
#[cfg(any(feature = "mut_mp_failed_abort_is_done", feature = "mut_mp_abort_never_gives_up"))]
pub open spec fn abort_next_spec(attempt: u32, r: Reply) -> Next {
    match r {
        Reply::Aborted => Next::Done,
        Reply::Gone => Next::Done,
        Reply::Failed => if cfg!(feature = "mut_mp_failed_abort_is_done") {
            Next::Done
        } else {
            Next::Retry
        },
    }
}

/// After abort number `attempt` (from 0) answered `r`: is the work done, retried, or given up?
pub fn abort_next(attempt: u32, r: Reply) -> (n: Next)
    ensures
        n == abort_next_spec(attempt, r),
{
    match r {
        Reply::Aborted => Next::Done,
        Reply::Gone => Next::Done,
        Reply::Failed => {
            #[cfg(feature = "mut_mp_failed_abort_is_done")]
            { Next::Done }
            #[cfg(feature = "mut_mp_abort_never_gives_up")]
            { Next::Retry }
            #[cfg(not(any(feature = "mut_mp_failed_abort_is_done", feature = "mut_mp_abort_never_gives_up")))]
            {
                if attempt < MAX_ABORT_ATTEMPTS - 1 { Next::Retry } else { Next::GiveUp }
            }
        },
    }
}

/// The row's whole text: an upload ends without an abort only when `complete` answered `Ok` or an abort was acknowledged.
pub proof fn thm_an_ended_upload_is_completed_or_aborted(p: Phase)
    requires
        !needs_abort_spec(p),
    ensures
        p == Phase::Completed || p == Phase::Aborted,
{
}

pub proof fn thm_a_failed_abort_is_never_forgotten(attempt: u32)
    ensures
        !(abort_next_spec(attempt, Reply::Failed) is Done),
{
}

pub proof fn thm_an_acknowledged_abort_is_done(attempt: u32)
    ensures
        abort_next_spec(attempt, Reply::Aborted) is Done,
        abort_next_spec(attempt, Reply::Gone) is Done,
{
}

/// Each `Retry` is at attempt `a < MAX - 1`, so the next attempt `a + 1` ranks `MAX - (a + 1)` below `MAX - a`; the attempt at
/// `MAX - 1` gives up. The abort loop therefore makes at most `MAX_ABORT_ATTEMPTS` requests.
pub proof fn thm_a_failed_abort_ends_within_the_bound(attempt: u32)
    ensures
        attempt + 1 < MAX_ABORT_ATTEMPTS ==> abort_next_spec(attempt, Reply::Failed) is Retry,
        attempt + 1 >= MAX_ABORT_ATTEMPTS ==> abort_next_spec(attempt, Reply::Failed) is GiveUp,
{
}

pub proof fn thm_a_completed_upload_is_not_aborted()
    ensures
        !needs_abort_spec(Phase::Completed),
        !needs_abort_spec(Phase::Aborted),
{
}

} // verus!
