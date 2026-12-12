//! Create and fork of a volume as a pure kernel proven with Verus (metastore design v5.1, s6, K4). A create writes the child's head as `Creating`,
//! rechecks its source, and only then makes it `Live`; a head that is still `Creating` is never served. Whoever reads a `Creating` head (a redelivered
//! create, an attach by name) completes it or rolls it back by the same decision.
//!
//! The head interface here is [`HeadView`]: the incarnation, the life (`Creating | Live | Purging`) and the request the head's definition records.
//! `head_kernel::Head` (K1, glidefs PR 232) is being realigned to v5 and has no `Creating` life yet; this view is the data this kernel reads of
//! it, and it becomes a `From<head_kernel::Head>` when K1 lands. Nothing here reads or writes a store.
//!
//! * [`step`]: one attempt's transition, from `(request, phase, event)` to `(phase, action)`. A blank create or a create from a base (indexed bases are
//!   immortal: no recheck, s6.1) puts the head and goes live. A create from a snapshot or a tag reads the source ([`copy_verdict`] `First`), puts the
//!   `Creating` head, rechecks ([`copy_verdict`] `Recheck`, a fresh read) and goes live only if the recheck commits; a refused recheck is a rollback.
//!   A refused create-only put means a head exists: the caller reads it and asks [`creating_on_attach`].
//! * [`creating_on_attach`]: what a reader of the head does (s6.3, s6.3b): `Serve` a Live head, answer `Gone` to a Purging one, `Complete` or
//!   `Rollback` a Creating one (needing the fresh source read first: `NeedSource`).
//! * [`rollback_plan`]: the conditional delete of a refused child: only a `Creating` head of the incarnation this attempt minted.
//! * [`retry_of`]: a create-only put refused because a head stands: the head is this create's own (a retry, a redelivery, a crash after the put) only when it records
//!   the same definition and is not being purged; anything else is another writer's volume and is refused.
//!
//! Theorems (no bound on events): [`thm_a_child_is_live_only_after_its_recheck`] (an inductive invariant over [`step`]: a `GoLive` carries a witness that
//! the request needs no recheck or that its recheck committed), [`thm_a_creating_head_is_never_served`], [`thm_attach_completes_only_after_the_recheck`],
//! [`thm_a_rollback_deletes_only_its_own_incarnation`]. Liveness partners: [`lemma_a_snapshot_create_goes_live`] (a source that still names reaches `GoLive`),
//! [`lemma_a_creating_head_is_completed_or_rolled_back`] (with the fresh read, never `NeedSource`), [`lemma_a_refused_child_is_deleted`].
//!
//! [`lemma_a_an_existing_head_is_adopted_and_decided`] is the liveness partner of the `Put::Exists` branch (`Adopt`): the put is not retried and the head found
//! is decided.
//!
//! Typestate: [`step`] `requires inv(req, ph)`: a phase that carries a witness is legal only with the witness the request needs (a `Created` phase of a
//! snapshot with a `NotNeeded` witness is not a state of any attempt). Every phase [`step`] returns satisfies
//! it ([`thm_a_child_is_live_only_after_its_recheck`]), so a caller that starts at `Ph::Start` and feeds back the phase it was given is always legal.
//!
//! Mutations (Verus red and `kernels/tests/create_kernel.rs` red): `mut_child_live_before_recheck`, `mut_rollback_ignores_inc`, `mut_attach_serves_creating`,
//! `mut_exists_retries_put` (liveness: a head at the name is adopted, not put again), `mut_create_retry_adopts_other`.

#[cfg(verus_only)]
use crate::copy_verdict::copy_spec;
use crate::copy_verdict::{copy_verdict, Phase, SourceRead, Verdict, Via, Why};
use vstd::prelude::*;

verus! {

/// What the create is of. A tag resolves to its snapshot first (s7.3) and keeps its own `Via`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Req {
    Blank,
    Base,
    Snapshot,
    Tag,
}

pub open spec fn needs_recheck(req: Req) -> bool {
    req == Req::Snapshot || req == Req::Tag
}

pub open spec fn via_spec(req: Req) -> Via {
    if req == Req::Tag { Via::Tag } else { Via::Snapshot }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HLife {
    Creating,
    Live,
    Purging,
}

/// The head as this kernel reads it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HeadView {
    pub inc: u128,
    pub life: HLife,
    /// What the head's definition records as the create's source.
    pub req: Req,
}

/// Why this attempt may go live.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Witness {
    None,
    NotNeeded,
    Committed(SourceRead),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ph {
    Start,
    /// The `Creating` head is in the store.
    Created { w: Witness },
    Live,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Put {
    Created,
    /// A head exists at the name.
    Exists,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ev {
    Start,
    /// The fresh source read before the put (s6.2 step 2).
    First(SourceRead),
    Put(Put),
    /// The fresh source read after the put (step 4).
    Recheck(SourceRead),
    /// The CAS to `Live` landed.
    LiveDone,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Act {
    /// Read the source freshly for [`Ev::First`].
    ReadSource,
    PutCreate,
    /// Read the source freshly for [`Ev::Recheck`].
    ReadRecheck,
    GoLive,
    /// The recheck refused: delete the child ([`rollback_plan`]).
    Rollback(Why),
    /// The source refused before anything was written.
    Refuse(Why),
    /// A head exists: read it and ask [`creating_on_attach`].
    Adopt,
    Done,
    /// The event is not one this phase takes.
    Stay,
}

pub open spec fn witness_ok(req: Req, w: Witness) -> bool {
    match w {
        Witness::None => true,
        Witness::NotNeeded => !needs_recheck(req),
        Witness::Committed(r) => needs_recheck(req) && copy_spec(via_spec(req), Phase::Recheck, r) == Verdict::Commit,
    }
}

pub open spec fn inv(req: Req, ph: Ph) -> bool {
    match ph {
        Ph::Created { w } => witness_ok(req, w),
        _ => true,
    }
}

pub open spec fn step_spec(req: Req, ph: Ph, ev: Ev) -> (Ph, Act) {
    match (ph, ev) {
        (Ph::Start, Ev::Start) => if needs_recheck(req) { (Ph::Start, Act::ReadSource) } else { (Ph::Start, Act::PutCreate) },
        (Ph::Start, Ev::First(r)) => if !needs_recheck(req) {
            (Ph::Start, Act::PutCreate)
        } else {
            match copy_spec(via_spec(req), Phase::First, r) {
                Verdict::Commit => (Ph::Start, Act::PutCreate),
                Verdict::Refuse(w) => (Ph::Start, Act::Refuse(w)),
            }
        },
        (Ph::Start, Ev::Put(Put::Created)) => if needs_recheck(req) && !cfg!(feature = "mut_child_live_before_recheck") {
            (Ph::Created { w: Witness::None }, Act::ReadRecheck)
        } else {
            (Ph::Created { w: Witness::NotNeeded }, Act::GoLive)
        },
        (Ph::Start, Ev::Put(Put::Exists)) => if cfg!(feature = "mut_exists_retries_put") { (Ph::Start, Act::PutCreate) } else { (Ph::Start, Act::Adopt) },
        (Ph::Created { .. }, Ev::Recheck(r)) => if !needs_recheck(req) {
            (ph, Act::Stay)
        } else {
            match copy_spec(via_spec(req), Phase::Recheck, r) {
                Verdict::Commit => (Ph::Created { w: Witness::Committed(r) }, Act::GoLive),
                Verdict::Refuse(why) => (ph, Act::Rollback(why)),
            }
        },
        (Ph::Created { w }, Ev::LiveDone) => if w == Witness::None { (ph, Act::Stay) } else { (Ph::Live, Act::Done) },
        (Ph::Live, Ev::LiveDone) => (Ph::Live, Act::Done),
        _ => (ph, Act::Stay),
    }
}

pub fn step(req: Req, ph: Ph, ev: Ev) -> (r: (Ph, Act))
    requires
        inv(req, ph),
    ensures
        r == step_spec(req, ph, ev),
{
    let need = matches!(req, Req::Snapshot | Req::Tag);
    let via = if matches!(req, Req::Tag) { Via::Tag } else { Via::Snapshot };
    match (ph, ev) {
        (Ph::Start, Ev::Start) => if need { (Ph::Start, Act::ReadSource) } else { (Ph::Start, Act::PutCreate) },
        (Ph::Start, Ev::First(r)) => if !need {
            (Ph::Start, Act::PutCreate)
        } else {
            match copy_verdict(via, Phase::First, r) {
                Verdict::Commit => (Ph::Start, Act::PutCreate),
                Verdict::Refuse(w) => (Ph::Start, Act::Refuse(w)),
            }
        },
        (Ph::Start, Ev::Put(Put::Created)) => if need && !cfg!(feature = "mut_child_live_before_recheck") {
            (Ph::Created { w: Witness::None }, Act::ReadRecheck)
        } else {
            (Ph::Created { w: Witness::NotNeeded }, Act::GoLive)
        },
        (Ph::Start, Ev::Put(Put::Exists)) => if cfg!(feature = "mut_exists_retries_put") { (Ph::Start, Act::PutCreate) } else { (Ph::Start, Act::Adopt) },
        (Ph::Created { .. }, Ev::Recheck(r)) => if !need {
            (ph, Act::Stay)
        } else {
            match copy_verdict(via, Phase::Recheck, r) {
                Verdict::Commit => (Ph::Created { w: Witness::Committed(r) }, Act::GoLive),
                Verdict::Refuse(why) => (ph, Act::Rollback(why)),
            }
        },
        (Ph::Created { w }, Ev::LiveDone) => if matches!(w, Witness::None) { (ph, Act::Stay) } else { (Ph::Live, Act::Done) },
        (Ph::Live, Ev::LiveDone) => (Ph::Live, Act::Done),
        _ => (ph, Act::Stay),
    }
}

// ---- A head that is read ----

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Attach {
    /// The head is Live: serve it.
    Serve,
    /// A Creating head: the recheck committed (or none is needed): CAS it Live.
    Complete,
    /// A Creating head whose recheck refused: delete it.
    Rollback(Why),
    /// A Creating head that needs the fresh source read first.
    NeedSource,
    /// The head is Purging.
    Gone,
}

pub open spec fn attach_spec(head: HeadView, read: Option<SourceRead>) -> Attach {
    match head.life {
        HLife::Live => Attach::Serve,
        HLife::Purging => Attach::Gone,
        HLife::Creating => if cfg!(feature = "mut_attach_serves_creating") {
            Attach::Serve
        } else if !needs_recheck(head.req) {
            Attach::Complete
        } else {
            match read {
                None => Attach::NeedSource,
                Some(r) => match copy_spec(via_spec(head.req), Phase::Recheck, r) {
                    Verdict::Commit => Attach::Complete,
                    Verdict::Refuse(w) => Attach::Rollback(w),
                },
            }
        },
    }
}

pub fn creating_on_attach(head: HeadView, read: Option<SourceRead>) -> (a: Attach)
    ensures
        a == attach_spec(head, read),
{
    match head.life {
        HLife::Live => Attach::Serve,
        HLife::Purging => Attach::Gone,
        HLife::Creating => {
            if cfg!(feature = "mut_attach_serves_creating") {
                return Attach::Serve;
            }
            if matches!(head.req, Req::Blank | Req::Base) {
                return Attach::Complete;
            }
            let via = if matches!(head.req, Req::Tag) { Via::Tag } else { Via::Snapshot };
            match read {
                None => Attach::NeedSource,
                Some(r) => match copy_verdict(via, Phase::Recheck, r) {
                    Verdict::Commit => Attach::Complete,
                    Verdict::Refuse(w) => Attach::Rollback(w),
                },
            }
        },
    }
}

// ---- Rollback ----

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rb {
    Delete,
    Keep,
}

/// What a refused attempt (which minted `ours`) does with the head it finds at the name: delete a Creating head of its own incarnation, at the version
/// it wrote (the caller's conditional delete), and nothing else. A Live head of the same incarnation was completed by another reader whose own recheck
/// committed; a head of another incarnation is another create's.
pub open spec fn rollback_spec(found: Option<HeadView>, ours: u128) -> Rb {
    match found {
        None => Rb::Keep,
        Some(h) => if (h.inc == ours || cfg!(feature = "mut_rollback_ignores_inc")) && h.life == HLife::Creating {
            Rb::Delete
        } else {
            Rb::Keep
        },
    }
}

pub fn rollback_plan(found: Option<HeadView>, ours: u128) -> (r: Rb)
    ensures
        r == rollback_spec(found, ours),
{
    match found {
        None => Rb::Keep,
        Some(h) => if (h.inc == ours || cfg!(feature = "mut_rollback_ignores_inc")) && matches!(h.life, HLife::Creating) {
            Rb::Delete
        } else {
            Rb::Keep
        },
    }
}

// ---- Retry identity ----

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Retry {
    /// The head is this create's own: complete it (recheck, then `Live`) or serve it.
    Own,
    /// Another writer's volume, or one being purged: the create is refused.
    Other,
}

/// A create whose create-only put found a head at the name. The create's identity is its definition (the request): the head that records the same one
/// is the create's own, whichever process wrote it. A head with another definition is another writer's, and a `Purging` head is going away.
pub open spec fn retry_spec(life: HLife, same_def: bool) -> Retry {
    if (same_def || cfg!(feature = "mut_create_retry_adopts_other")) && life != HLife::Purging {
        Retry::Own
    } else {
        Retry::Other
    }
}

pub fn retry_of(life: HLife, same_def: bool) -> (r: Retry)
    ensures
        r == retry_spec(life, same_def),
{
    if (same_def || cfg!(feature = "mut_create_retry_adopts_other")) && !matches!(life, HLife::Purging) {
        Retry::Own
    } else {
        Retry::Other
    }
}

// ---- Theorems ----

/// The invariant holds from the start, is kept by every event, and a `GoLive` is only ever given with a witness that the request needs no recheck
/// or that its recheck committed.
pub proof fn thm_a_child_is_live_only_after_its_recheck(req: Req, ph: Ph, ev: Ev)
    requires
        inv(req, ph),
    ensures
        inv(req, step_spec(req, ph, ev).0),
        step_spec(req, ph, ev).1 == Act::GoLive ==> (step_spec(req, ph, ev).0 is Created && (step_spec(req, ph, ev).0->Created_w is NotNeeded || step_spec(
            req,
            ph,
            ev,
        ).0->Created_w is Committed) && witness_ok(req, step_spec(req, ph, ev).0->Created_w)),
        step_spec(req, ph, ev).1 == Act::GoLive && needs_recheck(req) ==> step_spec(req, ph, ev).0->Created_w is Committed,
{
}

/// A head that is not Live is never served.
pub proof fn thm_a_creating_head_is_never_served(head: HeadView, read: Option<SourceRead>)
    ensures
        attach_spec(head, read) == Attach::Serve ==> head.life == HLife::Live,
{
}

/// The attach path completes a Creating head only if its request needs no recheck or the fresh recheck committed.
pub proof fn thm_attach_completes_only_after_the_recheck(head: HeadView, read: Option<SourceRead>)
    requires
        head.life == HLife::Creating,
    ensures
        attach_spec(head, read) == Attach::Complete ==> (!needs_recheck(head.req) || (read is Some && copy_spec(via_spec(head.req), Phase::Recheck, read->Some_0)
            == Verdict::Commit)),
{
}

/// A rollback deletes only a Creating head of the incarnation this attempt minted.
pub proof fn thm_a_rollback_deletes_only_its_own_incarnation(found: Option<HeadView>, ours: u128)
    ensures
        rollback_spec(found, ours) == Rb::Delete ==> (found is Some && found->Some_0.inc == ours && found->Some_0.life == HLife::Creating),
{
}

/// A head is adopted as the create's own only if it records the create's definition and is not being purged.
pub proof fn thm_a_retry_adopts_only_its_own_definition(life: HLife, same_def: bool)
    ensures
        retry_spec(life, same_def) == Retry::Own ==> (same_def && life != HLife::Purging),
{
}

// ---- Liveness partners ----

/// The same definition at a head that is not being purged is adopted: a retry completes.
pub proof fn lemma_a_retry_of_its_own_head_is_adopted(life: HLife)
    requires
        life != HLife::Purging,
    ensures
        retry_spec(life, true) == Retry::Own,
{
}

/// A snapshot create whose source still names, run through every step, reaches `GoLive`.
pub proof fn lemma_a_snapshot_create_goes_live(r: SourceRead, r2: SourceRead)
    requires
        copy_spec(Via::Snapshot, Phase::First, r) == Verdict::Commit,
        copy_spec(Via::Snapshot, Phase::Recheck, r2) == Verdict::Commit,
    ensures
        step_spec(Req::Snapshot, Ph::Start, Ev::First(r)).1 == Act::PutCreate,
        step_spec(Req::Snapshot, Ph::Start, Ev::Put(Put::Created)).1 == Act::ReadRecheck,
        step_spec(Req::Snapshot, step_spec(Req::Snapshot, Ph::Start, Ev::Put(Put::Created)).0, Ev::Recheck(r2)).1 == Act::GoLive,
{
}

/// A create whose put found a head at the name (`Put::Exists`) takes no further put: the machine answers `Adopt` and leaves the phase at `Start`, and the
/// head it adopts is decided by `creating_on_attach` with the fresh read, never left undecided: Live is served, Purging is `Gone`, a Creating head is
/// completed or rolled back (never `NeedSource` once the read is in hand, never served). So the `Exists` branch ends: one read of the head, one decision.
pub proof fn lemma_a_an_existing_head_is_adopted_and_decided(req: Req, head: HeadView, r: SourceRead)
    ensures
        step_spec(req, Ph::Start, Ev::Put(Put::Exists)) == (Ph::Start, Act::Adopt),
        !(attach_spec(head, Some(r)) is NeedSource),
        head.life == HLife::Creating ==> (attach_spec(head, Some(r)) is Complete || attach_spec(head, Some(r)) is Rollback),
        head.life == HLife::Live ==> attach_spec(head, Some(r)) == Attach::Serve,
        head.life == HLife::Purging ==> attach_spec(head, Some(r)) == Attach::Gone,
{
}

/// A blank create and a create from a base go live right after the put.
pub proof fn lemma_a_blank_create_goes_live(req: Req)
    requires
        !needs_recheck(req),
    ensures
        step_spec(req, Ph::Start, Ev::Start).1 == Act::PutCreate,
        step_spec(req, Ph::Start, Ev::Put(Put::Created)).1 == Act::GoLive,
{
}

/// A Creating head read with the fresh source is completed or rolled back: it never stays `Creating` for want of a decision.
pub proof fn lemma_a_creating_head_is_completed_or_rolled_back(head: HeadView, r: SourceRead)
    requires
        head.life == HLife::Creating,
    ensures
        attach_spec(head, Some(r)) is Complete || attach_spec(head, Some(r)) is Rollback,
{
}

/// The refused child of this attempt is deleted.
pub proof fn lemma_a_refused_child_is_deleted(h: HeadView, ours: u128)
    requires
        h.inc == ours,
        h.life == HLife::Creating,
    ensures
        rollback_spec(Some(h), ours) == Rb::Delete,
{
}

} // verus!
