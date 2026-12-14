//! The life of a base is the kind of its image-index entry (DESIGN-v5.2 T1.1, T1.9): Free (no entry), Promoting (a bless or promote claim),
//! Abandoning (an expired claim), Base (live, immutable), Retired (forks refused, never deleted). Pure and proven with Verus.
//!
//! * [`write_plan`]: the one decision for a write to the entry. `Claim` (create-only) over Free; over our own Promoting it adopts (a retry), over a
//!   Base carrying our nonce it is `AlreadyThere`, over anything else it refuses. `Stage` and `Live` are conditional on the claim the writer read
//!   (ours, and staged for `Live`). `Abandon` writes Abandoning only over a Promoting. `Retire` writes Retired only over a Base. A write the claim
//!   no longer holds is `Refuse`: a stalled promoter writes nothing.
//! * [`abandon_plan`]: A1 (Promoting -> Abandoning) only for a claim past [`PROMOTE_REAP_MS`] first-seen, one the operator named, or a bless claim
//!   whose scratch is reapable; A3 (delete the entry) only over an Abandoning. A Base, a Retired entry and a fresh Promoting are never touched.
//! * [`serves_fork`]: only a Base entry is forked; Retired answers "image retired", every other kind is not forkable.
//!
//! Theorems (no bound): [`thm_a_live_entry_is_forever`] (Base changes only to Retired, Retired never changes, neither is deleted),
//! [`thm_every_entry_write_is_conditioned_on_its_read`], [`thm_only_an_abandoning_entry_is_deleted`], [`thm_a_fork_reads_only_a_base`].
//! Liveness partners: [`lemma_a_claim_is_live_or_abandoned`] (an expired claim is abandoned, then deleted, then the name is free),
//! [`lemma_a_free_name_is_claimed`], [`lemma_our_own_claim_stages_and_goes_live`].
//!
//! Mutations (Verus red and `kernels/tests/base_entry.rs` red): `mut_entry_base_deletable` (an Abandon-delete reaches a Base),
//! `mut_stage_unconditioned` (Stage over an entry the claim does not hold), `mut_promote_over_claim` (a Claim over another's Promoting adopts it).

use vstd::prelude::*;

verus! {

/// A claim is first-seen this long before it may be abandoned (T1.9 A1): 24 h.
pub const PROMOTE_REAP_MS: u64 = 86_400_000;

/// What the entry at the image name holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Entry {
    /// A claim. `ours`: the claim's nonce is the writer's. `staged`: it carries the manifest.
    Promoting { ours: bool, staged: bool },
    Abandoning,
    /// A live base. `ours`: its trailer nonce is the writer's (a retry after the Live write landed).
    Base { ours: bool },
    Retired,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Op {
    /// T1.9 (0): create-only Promoting.
    Claim,
    /// T1.9 (2): the manifest rides into the entry, conditional on our claim.
    Stage,
    /// T1.9 (4): Promoting(staged) -> Base, conditional on the staged ETag.
    Live,
    /// A1 / T1.9 (5-fail): Promoting -> Abandoning.
    Abandon,
    /// Base -> Retired.
    Retire,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Plan {
    /// PUT create-only.
    Create,
    /// PUT conditional on the ETag read.
    PutIf,
    /// Our own claim stands: go on from its state (a retry).
    Adopt,
    /// Our own base stands: done.
    AlreadyThere,
    /// Nothing is written; the caller reports (409, or "the claim was taken").
    Refuse,
}

pub open spec fn write_plan_spec(op: Op, entry: Option<Entry>) -> Plan {
    match op {
        Op::Claim => match entry {
            None => Plan::Create,
            Some(Entry::Promoting { ours, staged }) => if ours || cfg!(feature = "mut_promote_over_claim") { Plan::Adopt } else { Plan::Refuse },
            Some(Entry::Base { ours }) => if ours { Plan::AlreadyThere } else { Plan::Refuse },
            _ => Plan::Refuse,
        },
        Op::Stage => match entry {
            Some(Entry::Promoting { ours, staged }) => if ours && !staged { Plan::PutIf } else { Plan::Refuse },
            _ => if cfg!(feature = "mut_stage_unconditioned") { Plan::PutIf } else { Plan::Refuse },
        },
        Op::Live => match entry {
            Some(Entry::Promoting { ours, staged }) => if ours && staged { Plan::PutIf } else { Plan::Refuse },
            _ => Plan::Refuse,
        },
        Op::Abandon => match entry {
            Some(Entry::Promoting { ours, staged }) => Plan::PutIf,
            _ => Plan::Refuse,
        },
        Op::Retire => match entry {
            Some(Entry::Base { ours }) => Plan::PutIf,
            _ => Plan::Refuse,
        },
    }
}

#[allow(unused_variables)] // verus! code: the form the proof needs
pub fn write_plan(op: Op, entry: Option<Entry>) -> (p: Plan)
    ensures
        p == write_plan_spec(op, entry),
{
    match op {
        Op::Claim => match entry {
            None => Plan::Create,
            Some(Entry::Promoting { ours, staged }) => if ours || cfg!(feature = "mut_promote_over_claim") { Plan::Adopt } else { Plan::Refuse },
            Some(Entry::Base { ours }) => if ours { Plan::AlreadyThere } else { Plan::Refuse },
            _ => Plan::Refuse,
        },
        Op::Stage => match entry {
            Some(Entry::Promoting { ours, staged }) => if ours && !staged { Plan::PutIf } else { Plan::Refuse },
            _ => if cfg!(feature = "mut_stage_unconditioned") { Plan::PutIf } else { Plan::Refuse },
        },
        Op::Live => match entry {
            Some(Entry::Promoting { ours, staged }) => if ours && staged { Plan::PutIf } else { Plan::Refuse },
            _ => Plan::Refuse,
        },
        Op::Abandon => match entry {
            Some(Entry::Promoting { ours, staged }) => Plan::PutIf,
            _ => Plan::Refuse,
        },
        Op::Retire => match entry {
            Some(Entry::Base { ours }) => Plan::PutIf,
            _ => Plan::Refuse,
        },
    }
}

/// The entry after a write the store applied.
pub open spec fn after_spec(op: Op, entry: Option<Entry>) -> Option<Entry> {
    match op {
        Op::Claim => Some(Entry::Promoting { ours: true, staged: false }),
        Op::Stage => Some(Entry::Promoting { ours: true, staged: true }),
        Op::Live => Some(Entry::Base { ours: true }),
        Op::Abandon => Some(Entry::Abandoning),
        Op::Retire => Some(Entry::Retired),
    }
}

/// Why the reaper may abandon a claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Why {
    /// First seen at least [`PROMOTE_REAP_MS`] ago.
    Aged,
    /// The operator named it (`glidefs gc --abandon NAME`).
    Named,
    /// A bless claim whose scratch is reapable (`gc_liveness::claim_reapable`).
    ScratchReapable,
    /// None of these.
    Fresh,
}

pub open spec fn why_spec(first_seen_age_ms: u64, named: bool, bless_reapable: bool) -> Why {
    if named { Why::Named } else if bless_reapable { Why::ScratchReapable } else if first_seen_age_ms >= PROMOTE_REAP_MS { Why::Aged } else { Why::Fresh }
}

pub fn why(first_seen_age_ms: u64, named: bool, bless_reapable: bool) -> (w: Why)
    ensures
        w == why_spec(first_seen_age_ms, named, bless_reapable),
{
    if named { Why::Named } else if bless_reapable { Why::ScratchReapable } else if first_seen_age_ms >= PROMOTE_REAP_MS { Why::Aged } else { Why::Fresh }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reap {
    /// A1: PUT-if Promoting -> Abandoning.
    Abandon,
    /// A3: DELETE-if the Abandoning entry.
    Delete,
    Leave,
}

pub open spec fn abandon_plan_spec(entry: Entry, why: Why) -> Reap {
    match entry {
        Entry::Promoting { ours, staged } => if why is Fresh { Reap::Leave } else { Reap::Abandon },
        Entry::Abandoning => Reap::Delete,
        Entry::Base { ours } => if cfg!(feature = "mut_entry_base_deletable") { Reap::Delete } else { Reap::Leave },
        Entry::Retired => Reap::Leave,
    }
}

#[allow(unused_variables)] // verus! code: the form the proof needs
pub fn abandon_plan(entry: Entry, why: Why) -> (r: Reap)
    ensures
        r == abandon_plan_spec(entry, why),
{
    match entry {
        Entry::Promoting { ours, staged } => if matches!(why, Why::Fresh) { Reap::Leave } else { Reap::Abandon },
        Entry::Abandoning => Reap::Delete,
        Entry::Base { ours } => if cfg!(feature = "mut_entry_base_deletable") { Reap::Delete } else { Reap::Leave },
        Entry::Retired => Reap::Leave,
    }
}

/// Whether a fork of `image:<n>` may use the entry: only a Base.
pub open spec fn serves_fork_spec(entry: Option<Entry>) -> bool {
    match entry {
        Some(Entry::Base { ours }) => true,
        _ => false,
    }
}

#[allow(unused_variables)] // verus! code: the form the proof needs
#[allow(clippy::match_like_matches_macro)] // verus! code: the form the proof needs
pub fn serves_fork(entry: Option<Entry>) -> (b: bool)
    ensures
        b == serves_fork_spec(entry),
{
    match entry {
        Some(Entry::Base { ours }) => true,
        _ => false,
    }
}

// ---- Theorems ----

/// A Base is changed only to Retired, a Retired entry never, and neither is deleted: no write plan other than Retire touches a Base, none touches
/// Retired, and the reaper leaves both.
pub proof fn thm_a_live_entry_is_forever(op: Op, ours: bool, why: Why)
    ensures
        write_plan_spec(op, Some(Entry::Base { ours })) is PutIf ==> op == Op::Retire,
        write_plan_spec(op, Some(Entry::Base { ours })) is Create == false,
        !(write_plan_spec(op, Some(Entry::Retired)) is PutIf),
        !(write_plan_spec(op, Some(Entry::Retired)) is Create),
        abandon_plan_spec(Entry::Retired, why) is Leave,
        abandon_plan_spec(Entry::Base { ours }, why) is Leave,
{
}

/// A write over an existing entry is conditional on the read; a create-only write is only over no entry.
pub proof fn thm_every_entry_write_is_conditioned_on_its_read(op: Op, entry: Option<Entry>)
    ensures
        write_plan_spec(op, entry) is Create ==> entry is None,
        write_plan_spec(op, entry) is PutIf ==> entry is Some,
{
}

/// A claim never adopts or writes over another writer's Promoting (T1.5: a promote meeting a bless claim answers 409).
pub proof fn thm_a_claim_never_adopts_a_foreign_claim(staged: bool)
    ensures
        write_plan_spec(Op::Claim, Some(Entry::Promoting { ours: false, staged })) is Refuse,
{
}

/// The reaper deletes only an Abandoning entry.
pub proof fn thm_only_an_abandoning_entry_is_deleted(entry: Entry, why: Why)
    ensures
        abandon_plan_spec(entry, why) is Delete ==> entry is Abandoning,
{
}

/// A fork reads only a Base.
pub proof fn thm_a_fork_reads_only_a_base(entry: Option<Entry>)
    ensures
        serves_fork_spec(entry) ==> entry is Some && entry->Some_0 is Base,
{
}

// ---- Liveness partners ----

/// An expired claim is abandoned, an abandoned one deleted, and the name is free again.
pub proof fn lemma_a_claim_is_live_or_abandoned(ours: bool, staged: bool, age: u64)
    requires
        age >= PROMOTE_REAP_MS,
    ensures
        abandon_plan_spec(Entry::Promoting { ours, staged }, why_spec(age, false, false)) is Abandon,
        abandon_plan_spec(Entry::Abandoning, Why::Aged) is Delete,
        write_plan_spec(Op::Claim, None) is Create,
{
}

/// A free name is claimed.
pub proof fn lemma_a_free_name_is_claimed()
    ensures
        write_plan_spec(Op::Claim, None) is Create,
{
}

/// Our own claim stages, and our own staged claim goes live (the only road to a Base).
pub proof fn lemma_our_own_claim_stages_and_goes_live()
    ensures
        write_plan_spec(Op::Stage, Some(Entry::Promoting { ours: true, staged: false })) is PutIf,
        write_plan_spec(Op::Live, Some(Entry::Promoting { ours: true, staged: true })) is PutIf,
        after_spec(Op::Live, Some(Entry::Promoting { ours: true, staged: true })) == Some(Entry::Base { ours: true }),
{
}

/// Liveness partner of the `Live` refusal: a claim that is ours but unstaged is refused `Live`; it is staged first, and then goes live.
pub proof fn lemma_an_unstaged_claim_is_staged_then_live()
    ensures
        write_plan_spec(Op::Live, Some(Entry::Promoting { ours: true, staged: false })) is Refuse,
        write_plan_spec(Op::Stage, Some(Entry::Promoting { ours: true, staged: false })) is PutIf,
        after_spec(Op::Stage, Some(Entry::Promoting { ours: true, staged: false })) == Some(Entry::Promoting { ours: true, staged: true }),
        write_plan_spec(Op::Live, after_spec(Op::Stage, Some(Entry::Promoting { ours: true, staged: false }))) is PutIf,
{
}

/// Liveness partner of the `Abandon` refusal (anything but a Promoting): every Promoting claim, ours or not, staged or not, is abandoned by a
/// conditional write, and an Abandoning entry is then deleted by the reaper, which frees the name.
pub proof fn lemma_every_claim_is_abandonable(ours: bool, staged: bool, why: Why)
    ensures
        write_plan_spec(Op::Abandon, Some(Entry::Promoting { ours, staged })) is PutIf,
        after_spec(Op::Abandon, Some(Entry::Promoting { ours, staged })) == Some(Entry::Abandoning),
        abandon_plan_spec(Entry::Abandoning, why) is Delete,
{
}

/// Liveness partner of the `Retire` refusal (anything but a Base): a Base is retired by a conditional write, and a Retired entry answers
/// "image retired" (it is never forked, never deleted).
pub proof fn lemma_a_base_is_retired(ours: bool)
    ensures
        write_plan_spec(Op::Retire, Some(Entry::Base { ours })) is PutIf,
        after_spec(Op::Retire, Some(Entry::Base { ours })) == Some(Entry::Retired),
        serves_fork_spec(Some(Entry::Base { ours })),
        !serves_fork_spec(after_spec(Op::Retire, Some(Entry::Base { ours }))),
{
}

/// Liveness partner of the `Claim` refusals (a foreign claim, an Abandoning or Retired entry, a foreign Base): the retry that follows an abandon
/// and a delete finds the name free; our own Base answers `AlreadyThere` and our own claim is adopted.
pub proof fn lemma_a_refused_claim_is_retried_to_a_create_or_adopt(staged: bool)
    ensures
        write_plan_spec(Op::Claim, Some(Entry::Promoting { ours: false, staged })) is Refuse,
        write_plan_spec(Op::Claim, Some(Entry::Promoting { ours: true, staged })) is Adopt,
        write_plan_spec(Op::Claim, Some(Entry::Base { ours: true })) is AlreadyThere,
        write_plan_spec(Op::Claim, None) is Create,
{
}

} // verus!
