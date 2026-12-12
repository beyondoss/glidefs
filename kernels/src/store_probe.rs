//! The startup probe of the object store's conditional writes, as a state machine proven with Verus and driven verbatim by
//! `storage_compatibility::check_once`.
//!
//! Axiom `E-s3-cond`: the store enforces both conditional writes GlideFS's fences use. A PUT whose `If-None-Match` (create-only) condition
//! fails, or whose `If-Match` (update at an ETag) condition fails, is rejected and changes nothing; one whose condition holds is applied.
//! The manifest fence is an `If-Match` update (`ContentStore::put_manifest`), the snapshot and marker writes are create-only. The probe
//! checks the axiom at startup against the store it will run on, in three steps on one scratch object:
//!
//! 1. a create-only PUT over the existing object must be rejected;
//! 2. an update at a stale ETag must be rejected;
//! 3. an update at the object's current ETag must be applied.
//!
//! A reply is [`Reply::Rejected`], [`Reply::Accepted`], [`Reply::NotImplemented`] or [`Reply::Unreachable`] (the network, not the store,
//! failed to answer).
//!
//! * [`thm_a_pass_saw_both_conditions_enforced`]: for every sequence of replies, the probe passes only when the first three replies were
//!   exactly `Rejected`, `Rejected`, `Accepted` (the create condition enforced, the update condition enforced, a matching update applied).
//! * Liveness partners: [`thm_an_enforcing_store_passes`] (those three replies pass), [`thm_an_unreachable_store_is_waited_out`] (an
//!   unreachable reply is never a permanent refusal and never a pass: the caller retries from the start, so a store that answers
//!   eventually under axiom `E-s3-available` is reached; ranking: the probe step, which never goes back without a retry).
//!
//! A rejected matching update is not yet a verdict: the object client re-sends a write after a 5xx, and when the first attempt had landed
//! the re-send meets its own write (`If-Match` at the old ETag is refused). The caller re-reads the scratch key ([`Scratch`]) and
//! [`match_rejected`] decides: the key holds the update's bytes (`Ours`) -> `Accepted` (the update was applied once); other bytes
//! (`Other`) -> `Rejected` (the store refused a write it should have applied); a read that failed (`Unread`) -> `Unreachable` (no verdict,
//! retry with a fresh scratch key).
//!
//! * [`thm_only_the_stores_own_update_is_accepted_after_a_rejection`]: `Accepted` comes from a re-read only when the key holds the update.
//! * Liveness partners: [`thm_a_landed_update_whose_response_was_lost_passes`] (a store that applied the update passes the probe),
//!   [`thm_an_unreadable_scratch_key_is_waited_out`].
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red): `mut_s11_probe_create_only` (today: a rejected create passes;
//! red on `thm_a_pass_saw_both_conditions_enforced`), `mut_probe_unreachable_is_unsupported` (the liveness partner),
//! `mut_probe_landed_match_rejected` (today: a landed update reads as a rejection; red on `thm_a_landed_update_whose_response_was_lost_passes`),
//! `mut_probe_foreign_match_accepted` (red on `thm_only_the_stores_own_update_is_accepted_after_a_rejection`).

use vstd::prelude::*;

verus! {

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProbeState {
    /// Next: a create-only PUT over the existing object.
    NeedCreate,
    /// Next: an update at a stale ETag.
    NeedStale,
    /// Next: an update at the current ETag.
    NeedMatch,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reply {
    /// The store rejected the write on its condition.
    Rejected,
    /// The store applied the write.
    Accepted,
    /// The store does not implement the condition.
    NotImplemented,
    /// No usable answer: the network, DNS, or a transport fault.
    Unreachable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    /// Run the next probe.
    Continue(ProbeState),
    /// The store enforces both conditions.
    Pass,
    /// The store answered and does not enforce a condition: no retry fixes it.
    Unsupported,
    /// No answer: wait and retry from the start.
    Retry,
}

#[cfg(not(any(feature = "mut_s11_probe_create_only", feature = "mut_probe_unreachable_is_unsupported")))]
pub open spec fn step_spec(s: ProbeState, r: Reply) -> Step {
    match (s, r) {
        (_, Reply::Unreachable) => Step::Retry,
        (ProbeState::NeedCreate, Reply::Rejected) => Step::Continue(ProbeState::NeedStale),
        (ProbeState::NeedStale, Reply::Rejected) => Step::Continue(ProbeState::NeedMatch),
        (ProbeState::NeedMatch, Reply::Accepted) => Step::Pass,
        _ => Step::Unsupported,
    }
}

/// Mutations: today's probe passes at the first rejected create; a store that does not answer is called unsupported.
#[cfg(any(feature = "mut_s11_probe_create_only", feature = "mut_probe_unreachable_is_unsupported"))]
pub open spec fn step_spec(s: ProbeState, r: Reply) -> Step {
    match (s, r) {
        (_, Reply::Unreachable) => if cfg!(feature = "mut_probe_unreachable_is_unsupported") { Step::Unsupported } else { Step::Retry },
        (ProbeState::NeedCreate, Reply::Rejected) => if cfg!(feature = "mut_s11_probe_create_only") {
            Step::Pass
        } else {
            Step::Continue(ProbeState::NeedStale)
        },
        (ProbeState::NeedStale, Reply::Rejected) => Step::Continue(ProbeState::NeedMatch),
        (ProbeState::NeedMatch, Reply::Accepted) => Step::Pass,
        _ => Step::Unsupported,
    }
}

pub fn probe_step(s: ProbeState, r: Reply) -> (out: Step)
    ensures
        out == step_spec(s, r),
{
    match (s, r) {
        (_, Reply::Unreachable) => {
            #[cfg(not(feature = "mut_probe_unreachable_is_unsupported"))]
            { Step::Retry }
            #[cfg(feature = "mut_probe_unreachable_is_unsupported")]
            { Step::Unsupported }
        },
        (ProbeState::NeedCreate, Reply::Rejected) => {
            #[cfg(not(feature = "mut_s11_probe_create_only"))]
            { Step::Continue(ProbeState::NeedStale) }
            #[cfg(feature = "mut_s11_probe_create_only")]
            { Step::Pass }
        },
        (ProbeState::NeedStale, Reply::Rejected) => Step::Continue(ProbeState::NeedMatch),
        (ProbeState::NeedMatch, Reply::Accepted) => Step::Pass,
        _ => Step::Unsupported,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scratch {
    /// The scratch key holds the bytes of the matching update: it was applied.
    Ours,
    /// The scratch key holds other bytes: the update was not applied.
    Other,
    /// The re-read failed.
    Unread,
}

/// The reply for a matching update the store rejected, from a re-read of the scratch key.
pub open spec fn match_rejected_spec(scratch: Scratch) -> Reply {
    match scratch {
        Scratch::Ours => if cfg!(feature = "mut_probe_landed_match_rejected") { Reply::Rejected } else { Reply::Accepted },
        Scratch::Other => if cfg!(feature = "mut_probe_foreign_match_accepted") { Reply::Accepted } else { Reply::Rejected },
        Scratch::Unread => Reply::Unreachable,
    }
}

pub fn match_rejected(scratch: Scratch) -> (r: Reply)
    ensures
        r == match_rejected_spec(scratch),
{
    match scratch {
        Scratch::Ours => if cfg!(feature = "mut_probe_landed_match_rejected") { Reply::Rejected } else { Reply::Accepted },
        Scratch::Other => if cfg!(feature = "mut_probe_foreign_match_accepted") { Reply::Accepted } else { Reply::Rejected },
        Scratch::Unread => Reply::Unreachable,
    }
}

/// A rejection is turned into `Accepted` only when the key holds the update the probe sent.
pub proof fn thm_only_the_stores_own_update_is_accepted_after_a_rejection(scratch: Scratch)
    ensures
        match_rejected_spec(scratch) is Accepted ==> scratch is Ours,
{
}

/// Liveness partner: an update that landed with its response lost (the re-send got a rejection) passes the probe at the match step.
pub proof fn thm_a_landed_update_whose_response_was_lost_passes()
    ensures
        step_spec(ProbeState::NeedMatch, match_rejected_spec(Scratch::Ours)) is Pass,
{
}

/// Liveness partner: a scratch key that cannot be read gives no verdict: the probe retries, it never calls the store unsupported.
pub proof fn thm_an_unreadable_scratch_key_is_waited_out()
    ensures
        step_spec(ProbeState::NeedMatch, match_rejected_spec(Scratch::Unread)) is Retry,
{
}

/// The probe run from `s` over `replies`: the first terminal step, or `Continue` if the replies ran out.
pub open spec fn run_from(s: ProbeState, replies: Seq<Reply>) -> Step
    decreases replies.len(),
{
    if replies.len() == 0 {
        Step::Continue(s)
    } else {
        match step_spec(s, replies[0]) {
            Step::Continue(n) => run_from(n, replies.drop_first()),
            t => t,
        }
    }
}

/// The row's whole text: the probe passes only when the store rejected a create-only write over an existing object, rejected an update at
/// a stale ETag, and applied an update at the current ETag.
pub proof fn thm_a_pass_saw_both_conditions_enforced(replies: Seq<Reply>)
    requires
        run_from(ProbeState::NeedCreate, replies) is Pass,
    ensures
        replies.len() >= 3,
        replies[0] == Reply::Rejected,
        replies[1] == Reply::Rejected,
        replies[2] == Reply::Accepted,
{
    reveal_with_fuel(run_from, 4);
    let r1 = replies.drop_first();
    let r2 = r1.drop_first();
    assert(r1[0] == replies[1]);
    assert(r2[0] == replies[2]);
}

pub proof fn thm_an_enforcing_store_passes(replies: Seq<Reply>)
    requires
        replies.len() >= 3,
        replies[0] == Reply::Rejected,
        replies[1] == Reply::Rejected,
        replies[2] == Reply::Accepted,
    ensures
        run_from(ProbeState::NeedCreate, replies) is Pass,
{
    reveal_with_fuel(run_from, 4);
    let r1 = replies.drop_first();
    let r2 = r1.drop_first();
    assert(r1[0] == replies[1]);
    assert(r2[0] == replies[2]);
}

pub proof fn thm_an_unreachable_store_is_waited_out(s: ProbeState)
    ensures
        step_spec(s, Reply::Unreachable) is Retry,
{
}

} // verus!
