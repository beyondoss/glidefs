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
//! A rejection is not yet a verdict: the object client re-sends a write after a 5xx, and when the first attempt had landed the re-send
//! meets its own write (an `If-Match` at the old ETag is refused, an `If-None-Match` finds the key). So every rejected write is checked
//! against the scratch key ([`Scratch`], read back by the caller) and [`after_rejection`] decides: the key shows the write's body
//! ([`applied_spec`]) -> `Accepted` (the store applied it, whatever it answered); otherwise `Rejected`. A store that applies every write
//! and answers 412 therefore fails at the create step, and a matching update that landed with its response lost passes the match step.
//! A key that cannot be read gives no verdict: `Gone` (another node's cleanup removed it) and `Transient` (5xx, transport) -> `Unreachable`
//! (the caller re-reads at most [`reread_verdict`] times, then retries the whole probe on a fresh scratch key under axiom `E-s3-available`);
//! `Unreadable` (a definite refusal such as a 403, or a transient failure that outlasted the re-read bound) -> `Unverifiable`, which ends the
//! probe at once with the read's own cause: a store the probe cannot check is refused, never waited on.
//!
//! * [`thm_a_write_is_accepted_iff_the_key_shows_it_applied`]: after a rejection, `Accepted` exactly when the key holds the write's body.
//! * [`thm_an_applied_create_or_stale_write_is_unsupported`]: a store that applies a create-only or stale write fails the probe, whatever it
//!   answered.
//! * Liveness partners: [`thm_a_landed_update_whose_response_was_lost_passes`] (a store that applied the update passes the probe),
//!   [`thm_an_unreadable_scratch_key_refuses_at_once`], [`thm_a_gone_or_transient_key_is_retried`], and the re-read bound
//!   [`thm_a_failing_reread_gives_up_after_its_bound`] (ranking `bound - failed`, `attempts::Site::ProbeReread`; no fairness axiom needed).
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red), one per clause: `mut_s11_probe_create_only` (C1: a rejected create
//! passes; red on `thm_a_pass_saw_both_conditions_enforced`), `mut_probe_skips_stale_update` (C2: the stale update is never probed; same
//! theorem), `mut_probe_skips_conditional_delete` (C3: a store with a conditional DELETE passes without it being probed: red on
//! `thm_a_pass_probed_the_conditional_delete`), `mut_probe_skips_c1mp` (C1-mp: a store with multipart packs passes without the completions
//! being probed: red on `thm_a_pass_probed_c1mp`), `mut_probe_c1mp_duplicate_unprobed` (C1-mp: the duplicate completion is never asked: same
//! theorem), `mut_probe_unreachable_is_unsupported` (the liveness partner),
//! `mut_probe_landed_match_rejected` (a landed update reads as a rejection), `mut_probe_applied_write_rejected` (an applied create or stale
//! write reads as a rejection), `mut_probe_foreign_match_accepted` (any readable key at the match step is accepted): red on
//! `thm_a_write_is_accepted_iff_the_key_shows_it_applied`; `mut_probe_unreadable_retries` (a refused read is waited out) and
//! `mut_probe_reread_unbounded` (the re-read never gives up): red on their liveness theorems.

use vstd::prelude::*;

verus! {

use crate::attempts::{Next, Site, next_try};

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
    /// The scratch key cannot be read for good: a definite refusal, or a failure that outlasted the re-read bound.
    Unreadable,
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
    /// The store cannot be checked (its scratch key cannot be read): refuse at once, with the read's cause.
    Unverifiable,
}

/// What follows the delete probes (or, for a store with none, the update): the multipart probes when the store takes multipart packs.
pub open spec fn after_delete(multipart: bool) -> Step {
    if multipart && !cfg!(feature = "mut_probe_skips_c1mp") { Step::Continue(ProbeState::NeedMpCreate) } else { Step::Pass }
}

pub open spec fn step_spec(s: ProbeState, r: Reply, delete: bool, multipart: bool) -> Step {
    match (s, r) {
        (_, Reply::Unreadable) => if cfg!(feature = "mut_probe_unreadable_retries") { Step::Retry } else { Step::Unverifiable },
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
        (_, Reply::Unreadable) => {
            #[cfg(not(feature = "mut_probe_unreadable_retries"))]
            { Step::Unverifiable }
            #[cfg(feature = "mut_probe_unreadable_retries")]
            { Step::Retry }
        },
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

/// What the caller read back of the scratch key after a write was rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scratch {
    /// The key holds the bytes it was created with: no write took effect.
    Initial,
    /// The key holds the body of the create-only and stale writes.
    ShouldFail,
    /// The key holds the body of the matching update.
    Updated,
    /// The key holds other bytes.
    Foreign,
    /// The key is not there (another node's cleanup removed it).
    Gone,
    /// The read failed in a way a retry can cure (5xx, transport).
    Transient,
    /// The read is refused for good (403, a definite 4xx), or kept failing past [`reread_verdict`]'s bound.
    Unreadable,
}

/// The write took effect: the key holds that probe step's body.
pub open spec fn applied_spec(s: ProbeState, k: Scratch) -> bool {
    match s {
        ProbeState::NeedMatch => k is Updated,
        _ => k is ShouldFail,
    }
}

pub open spec fn readable_spec(k: Scratch) -> bool {
    k is Initial || k is ShouldFail || k is Updated || k is Foreign
}

/// Whether a rejected write is checked against the scratch key: the three conditional writes on it (create-only, stale update, matching update).
/// A conditional DELETE is checked by what the delete probes ask (the stale one leaves the key, the matching one removes it), and a multipart
/// completion writes another key; their rejections are believed as answered.
pub open spec fn reads_back_spec(s: ProbeState) -> bool {
    s is NeedCreate || s is NeedStale || s is NeedMatch
}

#[allow(clippy::match_like_matches_macro)] // verus! code: the form the proof needs
pub fn reads_back(s: ProbeState) -> (r: bool)
    ensures
        r == reads_back_spec(s),
{
    match s {
        ProbeState::NeedCreate | ProbeState::NeedStale | ProbeState::NeedMatch => true,
        _ => false,
    }
}

/// The reply for a write the store rejected, from a read-back of the scratch key (a rejection of a probe that reads nothing back is a rejection).
pub open spec fn after_rejection_spec(s: ProbeState, k: Scratch) -> Reply {
    if !reads_back_spec(s) {
        Reply::Rejected
    } else {
    match k {
        Scratch::Unreadable => Reply::Unreadable,
        Scratch::Gone | Scratch::Transient => Reply::Unreachable,
        _ => {
            let applied = if cfg!(feature = "mut_probe_landed_match_rejected") && s is NeedMatch {
                false
            } else if cfg!(feature = "mut_probe_applied_write_rejected") && !(s is NeedMatch) {
                false
            } else if cfg!(feature = "mut_probe_foreign_match_accepted") && s is NeedMatch {
                true
            } else {
                applied_spec(s, k)
            };
            if applied { Reply::Accepted } else { Reply::Rejected }
        },
    }
    }
}

#[allow(clippy::if_same_then_else)] // verus! exec code: branches kept separate to mirror the spec
#[allow(clippy::match_like_matches_macro)] // verus! exec code: keep the match form Verus verifies
pub fn after_rejection(s: ProbeState, k: Scratch) -> (r: Reply)
    ensures
        r == after_rejection_spec(s, k),
{
    if !reads_back(s) {
        return Reply::Rejected;
    }
    match k {
        Scratch::Unreadable => Reply::Unreadable,
        Scratch::Gone | Scratch::Transient => Reply::Unreachable,
        _ => {
            let is_match = match s {
                ProbeState::NeedMatch => true,
                _ => false,
            };
            let shows = match s {
                ProbeState::NeedMatch => match k {
                    Scratch::Updated => true,
                    _ => false,
                },
                _ => match k {
                    Scratch::ShouldFail => true,
                    _ => false,
                },
            };
            let applied = if cfg!(feature = "mut_probe_landed_match_rejected") && is_match {
                false
            } else if cfg!(feature = "mut_probe_applied_write_rejected") && !is_match {
                false
            } else if cfg!(feature = "mut_probe_foreign_match_accepted") && is_match {
                true
            } else {
                shows
            };
            if applied { Reply::Accepted } else { Reply::Rejected }
        },
    }
}

/// The read-back of the scratch key may fail transiently: whether to read again after `failed` failed reads.
pub open spec fn reread_spec(failed: u32) -> Next {
    if cfg!(feature = "mut_probe_reread_unbounded") { Next::Again } else { crate::attempts::next_spec(Site::ProbeReread, failed, true) }
}

pub fn reread_verdict(failed: u32) -> (n: Next)
    ensures
        n == reread_spec(failed),
{
    if cfg!(feature = "mut_probe_reread_unbounded") { Next::Again } else { next_try(Site::ProbeReread, failed, true) }
}

/// The spec rule: after a rejection, the probe believes a write took effect exactly when the key shows it.
pub proof fn thm_a_write_is_accepted_iff_the_key_shows_it_applied(s: ProbeState, k: Scratch)
    requires
        reads_back_spec(s),
        readable_spec(k),
    ensures
        (after_rejection_spec(s, k) is Accepted) <==> applied_spec(s, k),
        (after_rejection_spec(s, k) is Rejected) <==> !applied_spec(s, k),
{
}

/// A store that applies a create-only or stale write and answers with a rejection is `Unsupported` at that step: the rejection is not believed.
pub proof fn thm_an_applied_create_or_stale_write_is_unsupported(s: ProbeState, delete: bool, multipart: bool)
    requires
        reads_back_spec(s),
        !(s is NeedMatch),
    ensures
        step_spec(s, after_rejection_spec(s, Scratch::ShouldFail), delete, multipart) is Unsupported,
{
}

/// Liveness partner: a matching update that landed with its response lost (the re-send was rejected) passes the probe at the match step.
/// (For a store with neither a conditional DELETE nor multipart packs; the later probes follow the same way.)
pub proof fn thm_a_landed_update_whose_response_was_lost_passes()
    ensures
        step_spec(ProbeState::NeedMatch, after_rejection_spec(ProbeState::NeedMatch, Scratch::Updated), false, false) is Pass,
{
}

/// Liveness partner: a scratch key that cannot be read for good ends the probe at once, with its cause: never a wait.
pub proof fn thm_an_unreadable_scratch_key_refuses_at_once(s: ProbeState, delete: bool, multipart: bool)
    requires
        reads_back_spec(s),
    ensures
        step_spec(s, after_rejection_spec(s, Scratch::Unreadable), delete, multipart) is Unverifiable,
{
}

/// Liveness partner: a key another node removed, or a read that failed once, gives no verdict and the probe starts over on a fresh key.
pub proof fn thm_a_gone_or_transient_key_is_retried(s: ProbeState, delete: bool, multipart: bool)
    requires
        reads_back_spec(s),
    ensures
        step_spec(s, after_rejection_spec(s, Scratch::Gone), delete, multipart) is Retry,
        step_spec(s, after_rejection_spec(s, Scratch::Transient), delete, multipart) is Retry,
{
}

/// Liveness partner: a rejected conditional DELETE or multipart completion reads nothing back, so the key it leaves (the scratch key is gone
/// after the matching delete, and the completion wrote another key) never turns an expected rejection into a retry for ever.
pub proof fn thm_a_rejected_delete_or_completion_needs_no_readback(s: ProbeState, k: Scratch)
    requires
        !reads_back_spec(s),
    ensures
        after_rejection_spec(s, k) is Rejected,
{
}

/// Liveness (ranking `bound - failed`): a read that fails every time is read exactly `bound` times, then given up on: the probe's wait on an
/// unreadable key is bounded by its own count, not by an availability axiom.
pub proof fn thm_a_failing_reread_gives_up_after_its_bound(failed: u32)
    requires
        failed >= crate::attempts::bound_spec(Site::ProbeReread),
    ensures
        reread_spec(failed) is GiveUp,
{
}

pub proof fn lemma_a_failing_reread_is_read_bound_times()
    ensures
        crate::attempts::tries_from(Site::ProbeReread, 0) == crate::attempts::bound_spec(Site::ProbeReread),
{
    crate::attempts::lemma_a_failing_loop_gives_up_after_exactly_its_bound(Site::ProbeReread, 0);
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
