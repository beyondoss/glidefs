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
//! * [`trailer_source`]: the source a base's trailer names (CT 3.11): the snapshot the promote read, refused when the volume's incarnation moved since.
//! * [`index_plan`]: the image-index write for a base or a tag: create-only; an entry never changes kind (CE-7a); a base entry is immortal.
//!
//! Theorems (no bound on events): [`thm_a_base_is_indexed_only_after_its_recheck`], [`thm_only_the_writing_attempt_indexes_or_deletes_a_creating_base`],
//! [`thm_a_promote_rollback_deletes_only_its_own_base`], [`thm_a_refused_index_cas_leaves_no_creating_base`], [`thm_an_index_entry_never_changes_kind`],
//! [`thm_the_nonce_is_a_function_of_the_request`]. Liveness partners: [`lemma_a_promote_of_a_live_source_is_indexed`],
//! [`lemma_a_retry_with_the_same_request_resumes`], [`lemma_a_refused_promote_leaves_no_base`], [`lemma_an_absent_entry_is_created`].
//!
//! Retry loops: a refused or ambiguous PUT (`ReadBase`), an absent base (`PutBase`), an ambiguous index write (`ReadIndex`) and an entry read as absent
//! (`IndexCas`) each spend one of [`TRIES`] rounds; with none left the attempt ends `Done(Exhausted)` and the caller fails visibly
//! ([`thm_a_every_retry_spends_a_try`], [`lemma_a_every_retry_loop_ends_in_the_next_round_or_exhausted`]). The bound is the kernel's: no fairness axiom.
//!
//! Typestate: [`step`] `requires inv(ph)`; a phase is legal only as [`start`] or as a phase [`step`] returned (all satisfy `inv`), so no caller starts at a
//! `Based` phase whose witness no recheck committed.
//!
//! Mutations (Verus red and `kernels/tests/promote_plan.rs` red): `mut_promote_retries_forever` (liveness), `mut_promote_indexes_before_recheck`, `mut_promote_rollback_ignores_etag`,
//! `mut_existing_base_indexed_unchecked` (today's AlreadyThere-then-index on an unindexed base), `mut_index_refusal_keeps_base`,
//! `mut_tag_replaces_base_entry`, `mut_promote_trailer_source_inc_zero`, `mut_promote_trailer_source_ignores_move`, `mut_promote_nonce_random` (a retry after a crash is refused for ever: liveness).

#[cfg(verus_only)]
use crate::copy_verdict::copy_spec;
use crate::copy_verdict::{Phase, SourceRead, Verdict, Via, Why, copy_verdict};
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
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
    /// The store answered ambiguously or with nothing for [`TRIES`] rounds of one loop: the attempt gives up and reports (never a silent retry).
    Exhausted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Ph {
    /// `left`: the tries the put/read loop has left.
    Start { left: u32 },
    /// Our base is in the store, unindexed (CREATING). `left`: the tries the index loop has left.
    Based { w: Witness, left: u32 },
    Finished,
}

/// The rounds each retry loop may spend before the attempt gives up with [`Outcome::Exhausted`]: the put/read loop (`Start`) and the index loop (`Based`) have
/// one budget each, and every retrying event spends one ([`thm_a_every_retry_spends_a_try`]).
pub const TRIES: u32 = 5;

/// The phase an attempt starts in.
pub fn start() -> (p: Ph)
    ensures
        p == (Ph::Start { left: TRIES }),
{
    Ph::Start { left: TRIES }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Guard {
    /// DELETE-if at the ETag of this attempt's PUT.
    IfEtag,
    /// (mutation only) a delete of whatever is at the name.
    Unguarded,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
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
        Ph::Start { left } => left <= TRIES,
        Ph::Based { w, left } => witness_ok(w) && left <= TRIES,
        Ph::Finished => true,
    }
}

/// Whether the loops never give up (mutation only: the liveness mutant).
pub open spec fn retries_forever() -> bool {
    cfg!(feature = "mut_promote_retries_forever")
}

/// A retrying event spends one try of the phase's loop; with none left the attempt gives up and reports.
pub open spec fn retry_spec(ph: Ph, act: Act) -> (Ph, Act) {
    match ph {
        Ph::Start { left } => if left == 0 && !retries_forever() {
            (Ph::Finished, Act::Done(Outcome::Exhausted))
        } else if left == 0 {
            (ph, act)
        } else {
            (Ph::Start { left: (left - 1) as u32 }, act)
        },
        Ph::Based { w, left } => if left == 0 && !retries_forever() {
            (Ph::Finished, Act::Done(Outcome::Exhausted))
        } else if left == 0 {
            (ph, act)
        } else {
            (Ph::Based { w, left: (left - 1) as u32 }, act)
        },
        Ph::Finished => (ph, Act::Stay),
    }
}

fn retry(ph: Ph, act: Act) -> (r: (Ph, Act))
    ensures
        r == retry_spec(ph, act),
{
    match ph {
        Ph::Start { left } => if left == 0 && !cfg!(feature = "mut_promote_retries_forever") {
            (Ph::Finished, Act::Done(Outcome::Exhausted))
        } else if left == 0 {
            (ph, act)
        } else {
            (Ph::Start { left: left - 1 }, act)
        },
        Ph::Based { w, left } => if left == 0 && !cfg!(feature = "mut_promote_retries_forever") {
            (Ph::Finished, Act::Done(Outcome::Exhausted))
        } else if left == 0 {
            (ph, act)
        } else {
            (Ph::Based { w, left: left - 1 }, act)
        },
        Ph::Finished => (ph, Act::Stay),
    }
}

/// The rank of a phase: no event raises it, every retrying event lowers it.
pub open spec fn rank(ph: Ph) -> int {
    match ph {
        Ph::Start { left } => TRIES + 2 + left,
        Ph::Based { left, .. } => left + 1,
        Ph::Finished => 0,
    }
}

pub open spec fn guard() -> Guard {
    if cfg!(feature = "mut_promote_rollback_ignores_etag") { Guard::Unguarded } else { Guard::IfEtag }
}

pub open spec fn committed(w: Witness) -> bool {
    w is Committed
}

/// The index outcome at a committed base: written, or held (as read). An entry read as absent is a retry of the index write.
pub open spec fn held_spec(ph: Ph, i: Idx) -> (Ph, Act) {
    if i == Idx::Base {
        (Ph::Finished, Act::Done(Outcome::Promoted))
    } else if i == Idx::Absent {
        retry_spec(ph, Act::ReadIndex)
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
            (Ph::Based { w: Witness::None, left: TRIES }, Act::IndexCas)
        } else {
            (Ph::Based { w: Witness::None, left: TRIES }, Act::ReadSource)
        }
    } else {
        (Ph::Finished, Act::Done(Outcome::Held))
    }
}

pub open spec fn step_spec(ph: Ph, ev: Ev) -> (Ph, Act) {
    match ph {
        Ph::Start { .. } => match ev {
            Ev::Source(r) => match copy_spec(Via::Promote, Phase::First, r) {
                Verdict::Commit => (ph, Act::PutBase),
                Verdict::Refuse(w) => (Ph::Finished, Act::Done(Outcome::SourceRefused(w))),
            },
            Ev::Put(p) => if p == PutOut::Landed {
                if cfg!(feature = "mut_promote_indexes_before_recheck") {
                    (Ph::Based { w: Witness::None, left: TRIES }, Act::IndexCas)
                } else {
                    (Ph::Based { w: Witness::None, left: TRIES }, Act::ReadSource)
                }
            } else {
                retry_spec(ph, Act::ReadBase)
            },
            Ev::Read(None) => retry_spec(ph, Act::PutBase),
            Ev::Read(Some(f)) => found_spec(f),
            _ => (ph, Act::Stay),
        },
        Ph::Based { w, left } => match ev {
            Ev::Recheck(r) => match copy_spec(Via::Promote, Phase::Recheck, r) {
                Verdict::Commit => (Ph::Based { w: Witness::Committed(r), left }, Act::IndexCas),
                Verdict::Refuse(why) => (Ph::Finished, Act::Delete(Outcome::SourceRefused(why), guard())),
            },
            Ev::Ix(o) => if !committed(w) {
                (ph, Act::Stay)
            } else {
                match o {
                    IxOut::Created => (Ph::Finished, Act::Done(Outcome::Promoted)),
                    IxOut::Held(i) => held_spec(ph, i),
                    IxOut::Ambiguous => retry_spec(ph, Act::ReadIndex),
                }
            },
            Ev::IxRead(i) => if !committed(w) {
                (ph, Act::Stay)
            } else if i == Idx::Absent {
                retry_spec(ph, Act::IndexCas)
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
        Idx::Absent => retry(ph, Act::ReadIndex),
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
            (Ph::Based { w: Witness::None, left: TRIES }, Act::IndexCas)
        } else {
            (Ph::Based { w: Witness::None, left: TRIES }, Act::ReadSource)
        }
    } else {
        (Ph::Finished, Act::Done(Outcome::Held))
    }
}

/// One attempt's transition. `requires inv(ph)`: a phase is legal only as [`start`] or as a phase this function returned (every one satisfies `inv`,
/// [`thm_a_base_is_indexed_only_after_its_recheck`]), so no caller starts at a `Based` phase with a witness that no recheck committed.
pub fn step(ph: Ph, ev: Ev) -> (r: (Ph, Act))
    requires
        inv(ph),
    ensures
        r == step_spec(ph, ev),
{
    match ph {
        Ph::Start { .. } => match ev {
            Ev::Source(r) => match copy_verdict(Via::Promote, Phase::First, r) {
                Verdict::Commit => (ph, Act::PutBase),
                Verdict::Refuse(w) => (Ph::Finished, Act::Done(Outcome::SourceRefused(w))),
            },
            Ev::Put(p) => if matches!(p, PutOut::Landed) {
                if cfg!(feature = "mut_promote_indexes_before_recheck") {
                    (Ph::Based { w: Witness::None, left: TRIES }, Act::IndexCas)
                } else {
                    (Ph::Based { w: Witness::None, left: TRIES }, Act::ReadSource)
                }
            } else {
                retry(ph, Act::ReadBase)
            },
            Ev::Read(None) => retry(ph, Act::PutBase),
            Ev::Read(Some(f)) => found(f),
            _ => (ph, Act::Stay),
        },
        Ph::Based { w, left } => match ev {
            Ev::Recheck(r) => match copy_verdict(Via::Promote, Phase::Recheck, r) {
                Verdict::Commit => (Ph::Based { w: Witness::Committed(r), left }, Act::IndexCas),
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
                    IxOut::Ambiguous => retry(ph, Act::ReadIndex),
                }
            },
            Ev::IxRead(i) => if !matches!(w, Witness::Committed(_)) {
                (ph, Act::Stay)
            } else if matches!(i, Idx::Absent) {
                retry(ph, Act::IndexCas)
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

#[allow(clippy::match_like_matches_macro)] // verus! exec code: keep the match form Verus verifies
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

// ---- The base trailer's source (CT 3.11) ----

/// The snapshot a base was promoted from: its incarnation and its sequence (the volume is the promote's own).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapId {
    pub inc: u128,
    pub seq: u64,
}

/// The source a base's trailer names: the snapshot the promote read (`read`), provided the volume's incarnation is still the one that read named when
/// the trailer is written (`now_inc`). A volume that was purged and re-created between the read and the PUT has a new incarnation; the manifest in hand
/// is the old one's, so a trailer naming the new one would name a snapshot the base is not a copy of. `None` refuses (the promote fails visibly, nothing
/// is written). The incarnation is never the head's, never `0`: it is the one in the snapshot's own key.
pub open spec fn trailer_source_spec(read: SnapId, now_inc: u128) -> Option<SnapId> {
    if cfg!(feature = "mut_promote_trailer_source_ignores_move") {
        Some(read)
    } else if now_inc != read.inc {
        None
    } else if cfg!(feature = "mut_promote_trailer_source_inc_zero") {
        Some(SnapId { inc: 0, seq: read.seq })
    } else {
        Some(read)
    }
}

pub fn trailer_source(read: SnapId, now_inc: u128) -> (r: Option<SnapId>)
    ensures
        r == trailer_source_spec(read, now_inc),
{
    if cfg!(feature = "mut_promote_trailer_source_ignores_move") {
        Some(read)
    } else if now_inc != read.inc {
        None
    } else if cfg!(feature = "mut_promote_trailer_source_inc_zero") {
        Some(SnapId { inc: 0, seq: read.seq })
    } else {
        Some(read)
    }
}

/// A trailer names the snapshot that was read, or nothing: never another incarnation's, never another sequence.
pub proof fn thm_a_trailer_names_the_snapshot_that_was_read(read: SnapId, now_inc: u128)
    ensures
        trailer_source_spec(read, now_inc) is Some ==> trailer_source_spec(read, now_inc) == Some(read),
        now_inc != read.inc ==> trailer_source_spec(read, now_inc) is None,
{
}

/// Liveness partner of the refusal: a volume whose incarnation did not move gets the trailer of the snapshot it read.
pub proof fn lemma_an_unmoved_volume_gets_its_trailer(read: SnapId)
    ensures
        trailer_source_spec(read, read.inc) == Some(read),
{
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
        step_spec(Ph::Start { left: TRIES }, Ev::Source(r1)).1 == Act::PutBase,
        step_spec(Ph::Start { left: TRIES }, Ev::Put(PutOut::Landed)).1 == Act::ReadSource,
        step_spec(step_spec(Ph::Start { left: TRIES }, Ev::Put(PutOut::Landed)).0, Ev::Recheck(r2)).1 == Act::IndexCas,
        step_spec(step_spec(Ph::Start { left: TRIES }, Ev::Put(PutOut::Landed)).0, Ev::Recheck(r2)).0 is Based,
        step_spec(step_spec(step_spec(Ph::Start { left: TRIES }, Ev::Put(PutOut::Landed)).0, Ev::Recheck(r2)).0, Ev::Ix(IxOut::Created)).1 == Act::Done(Outcome::Promoted),
{
}

/// A retry with the same request id derives the same nonce, so it finds its own base and resumes at the recheck (CE-7c).
pub proof fn lemma_a_retry_with_the_same_request_resumes(id: u128, derived: u128, f1: u128, f2: u128, idx: Idx)
    requires
        idx != Idx::Base,
    ensures
        pick_spec(Some(id), derived, f1) == pick_spec(Some(id), derived, f2),
        step_spec(Ph::Start { left: TRIES }, Ev::Read(Some(Found { same_manifest: true, nonce: Nonce::Ours, idx }))).1 == Act::ReadSource,
{
}

/// The refused recheck's base is deleted: nothing unindexed outlives a refused promote of ours.
pub proof fn lemma_a_refused_promote_leaves_no_base(r: SourceRead, w: Witness, left: u32)
    requires
        copy_spec(Via::Promote, Phase::Recheck, r) != Verdict::Commit,
    ensures
        step_spec(Ph::Based { w, left }, Ev::Recheck(r)).1 is Delete,
{
}

/// A name with no entry is created.
pub proof fn lemma_an_absent_entry_is_created(new: Kind, same_target: bool)
    ensures
        index_plan_spec(new, same_target, None) == IxPlan::Create,
{
}

/// The retry loops end. Four events send an attempt round a loop: a refused or ambiguous base PUT (`Put` then `ReadBase`), an absent base (`Read(None)` then
/// `PutBase`), an ambiguous index write or a held entry read as absent (`Ix` then `ReadIndex`) and an absent index entry (`IxRead(Absent)` then `IndexCas`).
/// Each one spends one try of its phase's budget and, with none left, ends the attempt with `Done(Exhausted)` (the caller reports it: the attempt fails
/// visibly and no loop is silent). No event raises the rank of a phase, every retrying event lowers it, so no run of events around any loop is longer than
/// [`TRIES`] rounds. No fairness axiom is needed: the bound is the kernel's.
pub proof fn thm_a_every_retry_spends_a_try(ph: Ph, ev: Ev)
    requires
        inv(ph),
    ensures
        rank(step_spec(ph, ev).0) <= rank(ph),
        (ph is Start && (ev == Ev::Put(PutOut::Refused) || ev == Ev::Put(PutOut::Ambiguous) || ev == Ev::Read(None::<Found>))) ==> (step_spec(ph, ev).1
            == Act::Done(Outcome::Exhausted) || rank(step_spec(ph, ev).0) < rank(ph)),
        (ph is Based && committed(ph->Based_w) && (ev == Ev::Ix(IxOut::Ambiguous) || ev == Ev::Ix(IxOut::Held(Idx::Absent)) || ev == Ev::IxRead(Idx::Absent)))
            ==> (step_spec(ph, ev).1 == Act::Done(Outcome::Exhausted) || rank(step_spec(ph, ev).0) < rank(ph)),
        inv(step_spec(ph, ev).0),
{
}

/// A loop with no tries left gives up and reports; with tries left it takes the next round of its loop with one fewer.
pub proof fn lemma_a_every_retry_loop_ends_in_the_next_round_or_exhausted(w: Witness, left: u32, p: PutOut)
    requires
        p != PutOut::Landed,
        left <= TRIES,
    ensures
        step_spec(Ph::Start { left }, Ev::Put(p)) == (if left == 0 { (Ph::Finished, Act::Done(Outcome::Exhausted)) } else { (Ph::Start { left: (left - 1) as u32 }, Act::ReadBase) }),
        step_spec(Ph::Start { left }, Ev::Read(None)) == (if left == 0 { (Ph::Finished, Act::Done(Outcome::Exhausted)) } else { (Ph::Start { left: (left - 1) as u32 }, Act::PutBase) }),
        committed(w) ==> step_spec(Ph::Based { w, left }, Ev::Ix(IxOut::Ambiguous)) == (if left == 0 { (Ph::Finished, Act::Done(Outcome::Exhausted)) } else { (Ph::Based { w, left: (left - 1) as u32 }, Act::ReadIndex) }),
        committed(w) ==> step_spec(Ph::Based { w, left }, Ev::IxRead(Idx::Absent)) == (if left == 0 { (Ph::Finished, Act::Done(Outcome::Exhausted)) } else { (Ph::Based { w, left: (left - 1) as u32 }, Act::IndexCas) }),
{
}

/// The loops are worth entering: the put/read loop is left by a landed PUT or a base found, the index loop by a created entry or one read as held. A
/// run of refusals that ends (a landed PUT after one ambiguous answer) is not cut short by the bound.
pub proof fn lemma_a_one_ambiguous_answer_does_not_end_the_attempt()
    ensures
        step_spec(Ph::Start { left: TRIES }, Ev::Put(PutOut::Ambiguous)).1 == Act::ReadBase,
        step_spec(step_spec(Ph::Start { left: TRIES }, Ev::Put(PutOut::Ambiguous)).0, Ev::Put(PutOut::Landed)).1 == Act::ReadSource,
{
}

} // verus!
