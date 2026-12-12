//! Promote of a snapshot to a base as a pure kernel proven with Verus (metastore design v5.1, s6.6, K5). A base object is the snapshot's manifest bytes
//! plus an attempt nonce; it is CREATING while no image-index entry names it (a GC root no fork can reach) and LIVE, immortal, once one does. Only the
//! attempt whose nonce the base carries may index it or delete it.
//!
//! [`step`] is one attempt's transition, `(phase, event) -> (phase, action)`:
//!   (1) the source read ([`copy_verdict`] `First`), (3) PUT the base create-only, an ambiguous or refused PUT reads the base at the name,
//!   (4) the recheck ([`copy_verdict`] `Recheck`, a fresh read), (5) the index entry, create-only. A refused recheck, or an index entry held by another
//!   kind or another base, deletes the base this attempt wrote (a delete-if at the ETag of its PUT) and reports; nothing else is ever deleted.
//!   The base found at the name: another manifest is a `Conflict`; the same manifest and indexed is `AlreadyThere`; the same manifest, unindexed
//!   and carrying our nonce (a retry after a crash) resumes at the recheck; unindexed with a foreign nonce is `Held` (409): never indexed (its writer may
//!   be about to roll it back) and never deleted (its writer may be about to index it).
//! * [`pick_nonce`]: the attempt nonce is derived from the caller's request id, so a retry after a crash finds "our nonce"; a caller with no stable
//!   request id gets a fresh one per attempt. The hash is the caller's (`blake3("promote" || pool || n || request_id)`).
//! * [`index_plan`]: the image-index write for a base or a tag: create-only; an entry never changes kind (CE-7a); a base entry is immortal.
//!
//! Theorems (no bound on events): [`thm_a_base_is_indexed_only_after_its_recheck`], [`thm_only_the_writing_attempt_indexes_or_deletes_a_creating_base`],
//! [`thm_a_promote_rollback_deletes_only_its_own_base`], [`thm_a_refused_index_cas_leaves_no_creating_base`], [`thm_an_index_entry_never_changes_kind`],
//! [`thm_the_nonce_is_a_function_of_the_request`]. Liveness partners: [`lemma_a_promote_of_a_live_source_is_indexed`],
//! [`lemma_a_retry_with_the_same_request_resumes`], [`lemma_a_refused_promote_leaves_no_base`], [`lemma_an_absent_entry_is_created`].
//!
//! Mutations (Verus red and `kernels/tests/promote_plan.rs` red): `mut_promote_indexes_before_recheck`, `mut_promote_rollback_ignores_etag`,
//! `mut_existing_base_indexed_unchecked` (today's AlreadyThere-then-index on an unindexed base), `mut_index_refusal_keeps_base`,
//! `mut_tag_replaces_base_entry`, `mut_promote_nonce_random` (a retry after a crash is refused for ever: liveness).

#[cfg(verus_only)]
use crate::copy_verdict::copy_spec;
use crate::copy_verdict::{copy_verdict, Phase, SourceRead, Verdict, Via, Why};
use vstd::prelude::*;

verus! {

/// Whose nonce the base at the name carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Nonce {
    Ours,
    Foreign,
}

/// What the image-index entry of the base's name holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Idx {
    Absent,
    /// A base entry naming this base.
    Base,
    /// Another kind (a tag's snapshot entry) or another base.
    Other,
}

/// The base found at the name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Found {
    /// Its manifest part equals the snapshot's (the trailer differs per attempt and is not compared).
    pub same_manifest: bool,
    pub nonce: Nonce,
    pub idx: Idx,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PutOut {
    Landed,
    /// Create-only refused: something is at the name.
    Refused,
    Ambiguous,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IxOut {
    Created,
    /// Create-only refused; the entry as read.
    Held(Idx),
    Ambiguous,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// The base is Live: indexed.
    Promoted,
    AlreadyThere,
    /// A base holds another manifest (409).
    Conflict,
    /// An unindexed base with a foreign nonce holds the name (409).
    Held,
    /// The index entry is held by another kind or base (409); the base this attempt wrote is deleted.
    IndexHeld,
    /// The source refused (before the base, or at the recheck, in which case the base is deleted).
    SourceRefused(Why),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ph {
    Start,
    /// Our base is in the store, unindexed (CREATING).
    Based { w: Witness },
    Finished,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Witness {
    None,
    Committed(SourceRead),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ev {
    Source(SourceRead),
    Put(PutOut),
    /// The base at the name, read after a refused or ambiguous PUT (`None`: nothing there).
    Read(Option<Found>),
    Recheck(SourceRead),
    Ix(IxOut),
    /// The entry read after an ambiguous index write.
    IxRead(Idx),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Guard {
    /// DELETE-if at the ETag of this attempt's PUT.
    IfEtag,
    /// (mutation only) a delete of whatever is at the name.
    Unguarded,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Act {
    PutBase,
    ReadBase,
    ReadSource,
    IndexCas,
    ReadIndex,
    /// Delete the base this attempt wrote, then report the outcome.
    Delete(Outcome, Guard),
    Done(Outcome),
    Stay,
}

pub open spec fn witness_ok(w: Witness) -> bool {
    match w {
        Witness::None => true,
        Witness::Committed(r) => copy_spec(Via::Promote, Phase::Recheck, r) == Verdict::Commit,
    }
}

pub open spec fn inv(ph: Ph) -> bool {
    match ph {
        Ph::Based { w } => witness_ok(w),
        _ => true,
    }
}

pub open spec fn guard() -> Guard {
    if cfg!(feature = "mut_promote_rollback_ignores_etag") { Guard::Unguarded } else { Guard::IfEtag }
}

pub open spec fn committed(w: Witness) -> bool {
    w is Committed
}

/// The index outcome at a committed base: written, or held (as read).
pub open spec fn held_spec(ph: Ph, i: Idx) -> (Ph, Act) {
    if i == Idx::Base {
        (Ph::Finished, Act::Done(Outcome::Promoted))
    } else if i == Idx::Absent {
        (ph, Act::ReadIndex)
    } else if cfg!(feature = "mut_index_refusal_keeps_base") {
        (Ph::Finished, Act::Done(Outcome::IndexHeld))
    } else {
        (Ph::Finished, Act::Delete(Outcome::IndexHeld, guard()))
    }
}

pub open spec fn found_spec(f: Found) -> (Ph, Act) {
    if !f.same_manifest {
        (Ph::Finished, Act::Done(Outcome::Conflict))
    } else if f.idx == Idx::Base {
        (Ph::Finished, Act::Done(Outcome::AlreadyThere))
    } else if f.nonce == Nonce::Ours {
        if cfg!(feature = "mut_existing_base_indexed_unchecked") {
            (Ph::Based { w: Witness::None }, Act::IndexCas)
        } else {
            (Ph::Based { w: Witness::None }, Act::ReadSource)
        }
    } else {
        (Ph::Finished, Act::Done(Outcome::Held))
    }
}

pub open spec fn step_spec(ph: Ph, ev: Ev) -> (Ph, Act) {
    match ph {
        Ph::Start => match ev {
            Ev::Source(r) => match copy_spec(Via::Promote, Phase::First, r) {
                Verdict::Commit => (Ph::Start, Act::PutBase),
                Verdict::Refuse(w) => (Ph::Finished, Act::Done(Outcome::SourceRefused(w))),
            },
            Ev::Put(p) => if p == PutOut::Landed {
                if cfg!(feature = "mut_promote_indexes_before_recheck") {
                    (Ph::Based { w: Witness::None }, Act::IndexCas)
                } else {
                    (Ph::Based { w: Witness::None }, Act::ReadSource)
                }
            } else {
                (Ph::Start, Act::ReadBase)
            },
            Ev::Read(None) => (Ph::Start, Act::PutBase),
            Ev::Read(Some(f)) => found_spec(f),
            _ => (ph, Act::Stay),
        },
        Ph::Based { w } => match ev {
            Ev::Recheck(r) => match copy_spec(Via::Promote, Phase::Recheck, r) {
                Verdict::Commit => (Ph::Based { w: Witness::Committed(r) }, Act::IndexCas),
                Verdict::Refuse(why) => (Ph::Finished, Act::Delete(Outcome::SourceRefused(why), guard())),
            },
            Ev::Ix(o) => if !committed(w) {
                (ph, Act::Stay)
            } else {
                match o {
                    IxOut::Created => (Ph::Finished, Act::Done(Outcome::Promoted)),
                    IxOut::Held(i) => held_spec(ph, i),
                    IxOut::Ambiguous => (ph, Act::ReadIndex),
                }
            },
            Ev::IxRead(i) => if !committed(w) {
                (ph, Act::Stay)
            } else if i == Idx::Absent {
                (ph, Act::IndexCas)
            } else {
                held_spec(ph, i)
            },
            _ => (ph, Act::Stay),
        },
        Ph::Finished => (ph, Act::Stay),
    }
}

fn held(ph: Ph, i: Idx) -> (r: (Ph, Act))
    ensures
        r == held_spec(ph, i),
{
    let g = if cfg!(feature = "mut_promote_rollback_ignores_etag") { Guard::Unguarded } else { Guard::IfEtag };
    match i {
        Idx::Base => (Ph::Finished, Act::Done(Outcome::Promoted)),
        Idx::Absent => (ph, Act::ReadIndex),
        Idx::Other => if cfg!(feature = "mut_index_refusal_keeps_base") {
            (Ph::Finished, Act::Done(Outcome::IndexHeld))
        } else {
            (Ph::Finished, Act::Delete(Outcome::IndexHeld, g))
        },
    }
}

fn found(f: Found) -> (r: (Ph, Act))
    ensures
        r == found_spec(f),
{
    if !f.same_manifest {
        (Ph::Finished, Act::Done(Outcome::Conflict))
    } else if matches!(f.idx, Idx::Base) {
        (Ph::Finished, Act::Done(Outcome::AlreadyThere))
    } else if matches!(f.nonce, Nonce::Ours) {
        if cfg!(feature = "mut_existing_base_indexed_unchecked") {
            (Ph::Based { w: Witness::None }, Act::IndexCas)
        } else {
            (Ph::Based { w: Witness::None }, Act::ReadSource)
        }
    } else {
        (Ph::Finished, Act::Done(Outcome::Held))
    }
}

pub fn step(ph: Ph, ev: Ev) -> (r: (Ph, Act))
    ensures
        r == step_spec(ph, ev),
{
    match ph {
        Ph::Start => match ev {
            Ev::Source(r) => match copy_verdict(Via::Promote, Phase::First, r) {
                Verdict::Commit => (Ph::Start, Act::PutBase),
                Verdict::Refuse(w) => (Ph::Finished, Act::Done(Outcome::SourceRefused(w))),
            },
            Ev::Put(p) => if matches!(p, PutOut::Landed) {
                if cfg!(feature = "mut_promote_indexes_before_recheck") {
                    (Ph::Based { w: Witness::None }, Act::IndexCas)
                } else {
                    (Ph::Based { w: Witness::None }, Act::ReadSource)
                }
            } else {
                (Ph::Start, Act::ReadBase)
            },
            Ev::Read(None) => (Ph::Start, Act::PutBase),
            Ev::Read(Some(f)) => found(f),
            _ => (ph, Act::Stay),
        },
        Ph::Based { w } => match ev {
            Ev::Recheck(r) => match copy_verdict(Via::Promote, Phase::Recheck, r) {
                Verdict::Commit => (Ph::Based { w: Witness::Committed(r) }, Act::IndexCas),
                Verdict::Refuse(why) => {
                    let g = if cfg!(feature = "mut_promote_rollback_ignores_etag") { Guard::Unguarded } else { Guard::IfEtag };
                    (Ph::Finished, Act::Delete(Outcome::SourceRefused(why), g))
                },
            },
            Ev::Ix(o) => if !matches!(w, Witness::Committed(_)) {
                (ph, Act::Stay)
            } else {
                match o {
                    IxOut::Created => (Ph::Finished, Act::Done(Outcome::Promoted)),
                    IxOut::Held(i) => held(ph, i),
                    IxOut::Ambiguous => (ph, Act::ReadIndex),
                }
            },
            Ev::IxRead(i) => if !matches!(w, Witness::Committed(_)) {
                (ph, Act::Stay)
            } else if matches!(i, Idx::Absent) {
                (ph, Act::IndexCas)
            } else {
                held(ph, i)
            },
            _ => (ph, Act::Stay),
        },
        Ph::Finished => (ph, Act::Stay),
    }
}

// ---- The attempt nonce ----

/// The attempt nonce: `derived` (the caller's hash of pool, name and request id) when the caller has a stable request id, else `fresh`.
pub open spec fn pick_spec(request_id: Option<u128>, derived: u128, fresh: u128) -> u128 {
    match request_id {
        Some(_) => if cfg!(feature = "mut_promote_nonce_random") { fresh } else { derived },
        None => fresh,
    }
}

pub fn pick_nonce(request_id: Option<u128>, derived: u128, fresh: u128) -> (n: u128)
    ensures
        n == pick_spec(request_id, derived, fresh),
{
    match request_id {
        Some(_) => if cfg!(feature = "mut_promote_nonce_random") { fresh } else { derived },
        None => fresh,
    }
}

/// Whose a base is, from the nonce in its trailer.
pub fn owner_of(trailer: u128, ours: u128) -> (n: Nonce)
    ensures
        (n == Nonce::Ours) == (trailer == ours),
{
    if trailer == ours { Nonce::Ours } else { Nonce::Foreign }
}

// ---- The index entry ----

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Base,
    Tag,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IxPlan {
    /// Create-only: nothing is there.
    Create,
    /// The entry already is this one.
    Same,
    /// A tag moves to another snapshot (a version-conditional write; the kind is unchanged).
    Replace,
    Refuse,
}

/// `existing`: the kind of the entry at the name; `same_target`: it names what the write names.
pub open spec fn index_plan_spec(new: Kind, same_target: bool, existing: Option<Kind>) -> IxPlan {
    match existing {
        None => IxPlan::Create,
        Some(k) => if k != new {
            if cfg!(feature = "mut_tag_replaces_base_entry") && new == Kind::Tag { IxPlan::Replace } else { IxPlan::Refuse }
        } else if same_target {
            IxPlan::Same
        } else if new == Kind::Tag {
            IxPlan::Replace
        } else {
            IxPlan::Refuse
        },
    }
}

pub fn index_plan(new: Kind, same_target: bool, existing: Option<Kind>) -> (p: IxPlan)
    ensures
        p == index_plan_spec(new, same_target, existing),
{
    match existing {
        None => IxPlan::Create,
        Some(k) => {
            let same_kind = match (k, new) {
                (Kind::Base, Kind::Base) => true,
                (Kind::Tag, Kind::Tag) => true,
                _ => false,
            };
            if !same_kind {
                if cfg!(feature = "mut_tag_replaces_base_entry") && matches!(new, Kind::Tag) { IxPlan::Replace } else { IxPlan::Refuse }
            } else if same_target {
                IxPlan::Same
            } else if matches!(new, Kind::Tag) {
                IxPlan::Replace
            } else {
                IxPlan::Refuse
            }
        },
    }
}

// ---- Theorems ----

/// Every step keeps the invariant (a Committed witness is a committed recheck), and the index is written, or a base reported Promoted, only from a
/// committed phase: the `IndexCas` action comes with a witness that the recheck committed.
pub proof fn thm_a_base_is_indexed_only_after_its_recheck(ph: Ph, ev: Ev)
    requires
        inv(ph),
    ensures
        inv(step_spec(ph, ev).0),
        step_spec(ph, ev).1 == Act::IndexCas ==> (step_spec(ph, ev).0 is Based && step_spec(ph, ev).0->Based_w is Committed),
        step_spec(ph, ev).1 == Act::Done(Outcome::Promoted) ==> (ph is Based && ph->Based_w is Committed),
{
}

/// A base is indexed or deleted only by the attempt that wrote it: the actions that write the index or delete the base come only from the phase
/// `Based`, which is entered only by this attempt's own landed PUT, or by finding an unindexed base of the same manifest that carries its nonce.
pub proof fn thm_only_the_writing_attempt_indexes_or_deletes_a_creating_base(ph: Ph, ev: Ev)
    ensures
        (step_spec(ph, ev).1 == Act::IndexCas || step_spec(ph, ev).1 is Delete) ==> (ph is Based || step_spec(ph, ev).0 is Based),
        (ph is Start && step_spec(ph, ev).0 is Based) ==> (ev == Ev::Put(PutOut::Landed) || (ev is Read && ev->Read_0 is Some && ev->Read_0->Some_0.same_manifest
            && ev->Read_0->Some_0.nonce == Nonce::Ours && ev->Read_0->Some_0.idx != Idx::Base)),
{
}

/// The delete of a rollback is a delete-if at the ETag of this attempt's PUT, and only from `Based` (our base).
pub proof fn thm_a_promote_rollback_deletes_only_its_own_base(ph: Ph, ev: Ev)
    ensures
        step_spec(ph, ev).1 is Delete ==> (ph is Based && step_spec(ph, ev).1->Delete_1 == Guard::IfEtag),
{
}

/// A refused index write (the name held by another kind or base) deletes the base this attempt wrote, so no CREATING base outlives its refusal.
pub proof fn thm_a_refused_index_cas_leaves_no_creating_base(ph: Ph, ev: Ev, i: Idx)
    requires
        ph is Based && ph->Based_w is Committed,
        ev == Ev::Ix(IxOut::Held(i)) || ev == Ev::IxRead(i),
        i == Idx::Other,
    ensures
        step_spec(ph, ev).1 == Act::Delete(Outcome::IndexHeld, Guard::IfEtag),
{
}

/// An index entry never changes kind, and a base entry is never replaced.
pub proof fn thm_an_index_entry_never_changes_kind(new: Kind, same_target: bool, existing: Option<Kind>)
    ensures
        (index_plan_spec(new, same_target, existing) == IxPlan::Create) ==> existing is None,
        (index_plan_spec(new, same_target, existing) == IxPlan::Replace) ==> (existing == Some(Kind::Tag) && new == Kind::Tag),
        existing == Some(Kind::Base) ==> (index_plan_spec(new, same_target, existing) == IxPlan::Same || index_plan_spec(new, same_target, existing)
            == IxPlan::Refuse),
{
}

/// The nonce of a request with a stable id does not depend on the attempt's fresh randomness.
pub proof fn thm_the_nonce_is_a_function_of_the_request(id: u128, derived: u128, f1: u128, f2: u128)
    ensures
        pick_spec(Some(id), derived, f1) == pick_spec(Some(id), derived, f2),
{
}

// ---- Liveness partners ----

/// A promote of a source that still names, whose index name is free, reaches `Promoted`.
pub proof fn lemma_a_promote_of_a_live_source_is_indexed(r1: SourceRead, r2: SourceRead)
    requires
        copy_spec(Via::Promote, Phase::First, r1) == Verdict::Commit,
        copy_spec(Via::Promote, Phase::Recheck, r2) == Verdict::Commit,
    ensures
        step_spec(Ph::Start, Ev::Source(r1)).1 == Act::PutBase,
        step_spec(Ph::Start, Ev::Put(PutOut::Landed)).1 == Act::ReadSource,
        step_spec(step_spec(Ph::Start, Ev::Put(PutOut::Landed)).0, Ev::Recheck(r2)).1 == Act::IndexCas,
        step_spec(step_spec(Ph::Start, Ev::Put(PutOut::Landed)).0, Ev::Recheck(r2)).0 is Based,
        step_spec(step_spec(step_spec(Ph::Start, Ev::Put(PutOut::Landed)).0, Ev::Recheck(r2)).0, Ev::Ix(IxOut::Created)).1 == Act::Done(Outcome::Promoted),
{
}

/// A retry with the same request id derives the same nonce, so it finds its own base and resumes at the recheck (CE-7c).
pub proof fn lemma_a_retry_with_the_same_request_resumes(id: u128, derived: u128, f1: u128, f2: u128, idx: Idx)
    requires
        idx != Idx::Base,
    ensures
        pick_spec(Some(id), derived, f1) == pick_spec(Some(id), derived, f2),
        step_spec(Ph::Start, Ev::Read(Some(Found { same_manifest: true, nonce: Nonce::Ours, idx }))).1 == Act::ReadSource,
{
}

/// The refused recheck's base is deleted: nothing unindexed outlives a refused promote of ours.
pub proof fn lemma_a_refused_promote_leaves_no_base(r: SourceRead, w: Witness)
    requires
        copy_spec(Via::Promote, Phase::Recheck, r) != Verdict::Commit,
    ensures
        step_spec(Ph::Based { w }, Ev::Recheck(r)).1 is Delete,
{
}

/// A name with no entry is created.
pub proof fn lemma_an_absent_entry_is_created(new: Kind, same_target: bool)
    ensures
        index_plan_spec(new, same_target, None) == IxPlan::Create,
{
}

} // verus!
