//! The startup probe of the object store's conditional writes and conditional delete, as a state machine proven with Verus and driven
//! verbatim by `storage_compatibility::check_once`.
//!
//! Axiom `E-s3-cond`: the store enforces both conditional writes GlideFS's fences use. A PUT whose `If-None-Match` (create-only) condition
//! fails, or whose `If-Match` (update at an ETag) condition fails, is rejected and changes nothing; one whose condition holds is applied.
//! The manifest fence is an `If-Match` update (`ContentStore::put_manifest`), the snapshot and marker writes are create-only. The probe
//! checks the axiom at startup against the store it will run on, in three steps on one scratch object:
//!
//! 1. a create-only PUT over the existing object must be rejected;
//! 2. an update at a stale ETag must be rejected;
//! 3. an update at the object's current ETag must be applied;
//! 4. when the store has a conditional DELETE (`delete`: S3, where `If-Match` on DELETE is what the sweeps and the metastore's
//!    `delete_if` rely on, axiom `E-s3-cond-delete`): a delete at a stale ETag must be rejected (the object stays);
//! 5. a delete at the current ETag must be applied;
//! 6. when the store takes the multipart packs (`multipart`: S3 Standard, DESIGN-v5.1 s3.4, clause `C1-mp`), a multipart upload completed
//!    with `If-None-Match: *` over an absent key must be applied, and a second completion over the now-present key must be rejected
//!    (a late or duplicate completion changes nothing). A store that takes the header and ignores it is refused: the flush path would
//!    then complete unconditionally, so no multipart flush may start.
//!
//! A reply is [`Reply::Rejected`], [`Reply::Accepted`], [`Reply::NotImplemented`] or [`Reply::Unreachable`] (the network, not the store,
//! failed to answer).
//!
//! * [`thm_a_pass_saw_both_conditions_enforced`]: for every sequence of replies, the probe passes only when the first three replies were
//!   exactly `Rejected`, `Rejected`, `Accepted` (the create condition enforced, the update condition enforced, a matching update applied)
//!   and, for a store with a conditional DELETE, the next two were `Rejected`, `Accepted` (the delete condition enforced, a matching delete
//!   applied), and, for a store with multipart packs, the last two were `Accepted`, `Rejected` (the create-only completion landed, the
//!   duplicate was refused). [`thm_a_pass_probed_the_conditional_delete`] and [`thm_a_pass_probed_c1mp`] are the halves alone.
//! * Liveness partners: [`thm_an_enforcing_store_passes`] (those replies pass), [`thm_an_unreachable_store_is_waited_out`] (an
//!   unreachable reply is never a permanent refusal and never a pass: the caller retries from the start, so a store that answers
//!   eventually under axiom `E-s3-available` is reached; ranking: the probe step, which never goes back without a retry).
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red), one per clause: `mut_s11_probe_create_only` (C1: a rejected create
//! passes; red on `thm_a_pass_saw_both_conditions_enforced`), `mut_probe_skips_stale_update` (C2: the stale update is never probed; same
//! theorem), `mut_probe_skips_conditional_delete` (C3: a store with a conditional DELETE passes without it being probed: red on
//! `thm_a_pass_probed_the_conditional_delete`), `mut_probe_skips_c1mp` (C1-mp: a store with multipart packs passes without the completions
//! being probed: red on `thm_a_pass_probed_c1mp`), `mut_probe_c1mp_duplicate_unprobed` (C1-mp: the duplicate completion is never asked: same
//! theorem), `mut_probe_unreachable_is_unsupported` (the liveness partner).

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
    /// Next: a conditional DELETE at a stale ETag.
    NeedDeleteStale,
    /// Next: a conditional DELETE at the current ETag.
    NeedDeleteMatch,
    /// Next: a multipart completion with `If-None-Match: *` over an absent key.
    NeedMpCreate,
    /// Next: a second such completion over the key the first created.
    NeedMpDuplicate,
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
    /// The store enforces every condition it was asked about.
    Pass,
    /// The store answered and does not enforce a condition: no retry fixes it.
    Unsupported,
    /// No answer: wait and retry from the start.
    Retry,
}

/// What follows the delete probes (or, for a store with none, the update): the multipart probes when the store takes multipart packs.
pub open spec fn after_delete(multipart: bool) -> Step {
    if multipart && !cfg!(feature = "mut_probe_skips_c1mp") { Step::Continue(ProbeState::NeedMpCreate) } else { Step::Pass }
}

pub open spec fn step_spec(s: ProbeState, r: Reply, delete: bool, multipart: bool) -> Step {
    match (s, r) {
        (_, Reply::Unreachable) => if cfg!(feature = "mut_probe_unreachable_is_unsupported") { Step::Unsupported } else { Step::Retry },
        (ProbeState::NeedCreate, Reply::Rejected) => if cfg!(feature = "mut_s11_probe_create_only") {
            Step::Pass
        } else if cfg!(feature = "mut_probe_skips_stale_update") {
            Step::Continue(ProbeState::NeedMatch)
        } else {
            Step::Continue(ProbeState::NeedStale)
        },
        (ProbeState::NeedStale, Reply::Rejected) => Step::Continue(ProbeState::NeedMatch),
        (ProbeState::NeedMatch, Reply::Accepted) => if delete && !cfg!(feature = "mut_probe_skips_conditional_delete") {
            Step::Continue(ProbeState::NeedDeleteStale)
        } else {
            after_delete(multipart)
        },
        (ProbeState::NeedDeleteStale, Reply::Rejected) => Step::Continue(ProbeState::NeedDeleteMatch),
        (ProbeState::NeedDeleteMatch, Reply::Accepted) => after_delete(multipart),
        (ProbeState::NeedMpCreate, Reply::Accepted) => if cfg!(feature = "mut_probe_c1mp_duplicate_unprobed") {
            Step::Pass
        } else {
            Step::Continue(ProbeState::NeedMpDuplicate)
        },
        (ProbeState::NeedMpDuplicate, Reply::Rejected) => Step::Pass,
        _ => Step::Unsupported,
    }
}

pub fn probe_step(s: ProbeState, r: Reply, delete: bool, multipart: bool) -> (out: Step)
    ensures
        out == step_spec(s, r, delete, multipart),
{
    let after = if multipart && !cfg!(feature = "mut_probe_skips_c1mp") { Step::Continue(ProbeState::NeedMpCreate) } else { Step::Pass };
    match (s, r) {
        (_, Reply::Unreachable) => {
            if cfg!(feature = "mut_probe_unreachable_is_unsupported") { Step::Unsupported } else { Step::Retry }
        },
        (ProbeState::NeedCreate, Reply::Rejected) => {
            if cfg!(feature = "mut_s11_probe_create_only") {
                Step::Pass
            } else if cfg!(feature = "mut_probe_skips_stale_update") {
                Step::Continue(ProbeState::NeedMatch)
            } else {
                Step::Continue(ProbeState::NeedStale)
            }
        },
        (ProbeState::NeedStale, Reply::Rejected) => Step::Continue(ProbeState::NeedMatch),
        (ProbeState::NeedMatch, Reply::Accepted) => {
            if delete && !cfg!(feature = "mut_probe_skips_conditional_delete") { Step::Continue(ProbeState::NeedDeleteStale) } else { after }
        },
        (ProbeState::NeedDeleteStale, Reply::Rejected) => Step::Continue(ProbeState::NeedDeleteMatch),
        (ProbeState::NeedDeleteMatch, Reply::Accepted) => after,
        (ProbeState::NeedMpCreate, Reply::Accepted) => {
            if cfg!(feature = "mut_probe_c1mp_duplicate_unprobed") { Step::Pass } else { Step::Continue(ProbeState::NeedMpDuplicate) }
        },
        (ProbeState::NeedMpDuplicate, Reply::Rejected) => Step::Pass,
        _ => Step::Unsupported,
    }
}

/// The probe run from `s` over `replies`: the first terminal step, or `Continue` if the replies ran out.
pub open spec fn run_from(s: ProbeState, replies: Seq<Reply>, delete: bool, multipart: bool) -> Step
    decreases replies.len(),
{
    if replies.len() == 0 {
        Step::Continue(s)
    } else {
        match step_spec(s, replies[0], delete, multipart) {
            Step::Continue(n) => run_from(n, replies.drop_first(), delete, multipart),
            t => t,
        }
    }
}

/// Where the multipart replies start: after the update's three, and the delete's two when the store has a conditional DELETE.
pub open spec fn mp_at(delete: bool) -> int {
    if delete { 5 } else { 3 }
}

/// The row's whole text: the probe passes only when the store rejected a create-only write over an existing object, rejected an update at
/// a stale ETag, applied an update at the current ETag, for a store with a conditional DELETE rejected a delete at a stale ETag and applied
/// one at the current ETag, and for a store with multipart packs applied a create-only multipart completion over an absent key and rejected
/// a second over the present one.
pub proof fn thm_a_pass_saw_both_conditions_enforced(replies: Seq<Reply>, delete: bool, multipart: bool)
    requires
        run_from(ProbeState::NeedCreate, replies, delete, multipart) is Pass,
    ensures
        replies.len() >= 3,
        replies[0] == Reply::Rejected,
        replies[1] == Reply::Rejected,
        replies[2] == Reply::Accepted,
        delete ==> replies.len() >= 5 && replies[3] == Reply::Rejected && replies[4] == Reply::Accepted,
        multipart ==> replies.len() >= mp_at(delete) + 2 && replies[mp_at(delete)] == Reply::Accepted
            && replies[mp_at(delete) + 1] == Reply::Rejected,
{
    reveal_with_fuel(run_from, 8);
    let r1 = replies.drop_first();
    let r2 = r1.drop_first();
    let r3 = r2.drop_first();
    let r4 = r3.drop_first();
    let r5 = r4.drop_first();
    let r6 = r5.drop_first();
    if replies.len() > 1 {
        assert(r1[0] == replies[1]);
    }
    if replies.len() > 2 {
        assert(r2[0] == replies[2]);
    }
    if replies.len() > 3 {
        assert(r3[0] == replies[3]);
    }
    if replies.len() > 4 {
        assert(r4[0] == replies[4]);
    }
    if replies.len() > 5 {
        assert(r5[0] == replies[5]);
    }
    if replies.len() > 6 {
        assert(r6[0] == replies[6]);
    }
}

/// The delete half alone: a store that has a conditional DELETE does not pass unless a delete at a stale ETag was rejected and one at the
/// current ETag applied (the mutation `mut_probe_skips_conditional_delete` passes after the update).
pub proof fn thm_a_pass_probed_the_conditional_delete(replies: Seq<Reply>, multipart: bool)
    requires
        run_from(ProbeState::NeedCreate, replies, true, multipart) is Pass,
    ensures
        replies.len() >= 5,
        replies[3] == Reply::Rejected,
        replies[4] == Reply::Accepted,
{
    thm_a_pass_saw_both_conditions_enforced(replies, true, multipart);
}

/// The C1-mp half alone: a store with multipart packs does not pass unless a create-only completion over an absent key was applied and a
/// duplicate completion over the present key was rejected (the mutation `mut_probe_skips_c1mp` passes after the delete, and
/// `mut_probe_c1mp_duplicate_unprobed` after the first completion).
pub proof fn thm_a_pass_probed_c1mp(replies: Seq<Reply>, delete: bool)
    requires
        run_from(ProbeState::NeedCreate, replies, delete, true) is Pass,
    ensures
        replies.len() >= mp_at(delete) + 2,
        replies[mp_at(delete)] == Reply::Accepted,
        replies[mp_at(delete) + 1] == Reply::Rejected,
{
    thm_a_pass_saw_both_conditions_enforced(replies, delete, true);
}

/// Liveness partner: the replies of a store that enforces every condition pass.
pub proof fn thm_an_enforcing_store_passes(replies: Seq<Reply>, delete: bool, multipart: bool)
    requires
        replies.len() >= 3,
        replies[0] == Reply::Rejected,
        replies[1] == Reply::Rejected,
        replies[2] == Reply::Accepted,
        delete ==> replies.len() >= 5 && replies[3] == Reply::Rejected && replies[4] == Reply::Accepted,
        multipart ==> replies.len() >= mp_at(delete) + 2 && replies[mp_at(delete)] == Reply::Accepted
            && replies[mp_at(delete) + 1] == Reply::Rejected,
    ensures
        run_from(ProbeState::NeedCreate, replies, delete, multipart) is Pass,
{
    reveal_with_fuel(run_from, 8);
    let r1 = replies.drop_first();
    let r2 = r1.drop_first();
    let r3 = r2.drop_first();
    let r4 = r3.drop_first();
    let r5 = r4.drop_first();
    let r6 = r5.drop_first();
    if replies.len() > 1 {
        assert(r1[0] == replies[1]);
    }
    if replies.len() > 2 {
        assert(r2[0] == replies[2]);
    }
    if replies.len() > 3 {
        assert(r3[0] == replies[3]);
    }
    if replies.len() > 4 {
        assert(r4[0] == replies[4]);
    }
    if replies.len() > 5 {
        assert(r5[0] == replies[5]);
    }
    if replies.len() > 6 {
        assert(r6[0] == replies[6]);
    }
}

pub proof fn thm_an_unreachable_store_is_waited_out(s: ProbeState, delete: bool, multipart: bool)
    ensures
        step_spec(s, Reply::Unreachable, delete, multipart) is Retry,
{
}

} // verus!
