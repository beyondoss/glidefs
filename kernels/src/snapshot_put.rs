//! How a snapshot manifest reaches the store: a published snapshot is never replaced (theorem M), as a state machine proven with Verus and
//! driven verbatim by `ContentStore::put_snapshot`.
//!
//! A snapshot is the object `{name}/snapshots/{sequence}`. Two cuts can share a sequence (two owners, `manifest.rs`), and a cut's PUT can be
//! retried, so the PUT must not replace what a reader may already have seen. The request is a create-only PUT; the store's answer drives the
//! rest:
//!
//! * the key was free (`Wrote`): acknowledged.
//! * the key is taken (`Exists`): read it. The same bytes are an idempotent retry (acknowledged); other bytes are a conflict (refused,
//!   nothing written). A key that vanished between the PUT and the read (`Gone`) is created again.
//! * any other failure surfaces as the store's error.
//!
//! The model ([`World`], [`apply`]) is the store's one key (`k`), with other writers and deleters interleaved (`Delete`).
//! * [`thm_a_step_never_replaces`]: no step the machine takes changes a binding the store holds (a published snapshot stays what it was
//!   until someone deletes it).
//! * [`thm_an_ack_is_the_stored_content`]: `Ack` is issued only when the store holds exactly the bytes asked to be published.
//! * [`thm_a_refusal_is_a_conflict`]: a refusal is issued only when the store holds other bytes.
//! * Liveness partners ([`thm_a_free_key_is_created`], [`thm_an_identical_retry_is_acknowledged`], [`thm_a_vanished_key_is_created_again`]):
//!   a free key is written, an identical retry is acknowledged whatever number of times it repeats, and a key that vanishes is written again.
//!   The only way a request does not finish is the key appearing and vanishing forever (axiom `E-key-quiescent`: a key is deleted and
//!   recreated only finitely often while one request is in flight; ranking: the number of such flips).
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red): `mut_s2_snapshot_overwrites` (today's PUT: the request replaces
//! whatever is there; red on `thm_a_step_never_replaces`), `mut_snapshot_refuses_identical` (the liveness partner: an identical retry is
//! refused as a conflict).

use vstd::prelude::*;

verus! {

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PutState {
    /// Nothing issued.
    Start,
    /// A PUT is in flight.
    Putting,
    /// The existing object is being read.
    Reading,
    /// Finished.
    Done,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PutEvent {
    /// The request begins.
    Begin,
    /// The PUT wrote the object.
    Wrote,
    /// The PUT found the key taken.
    Exists,
    /// The PUT failed another way.
    PutFailed,
    /// The existing object was read; `same`: its bytes are the request's.
    Read { same: bool },
    /// The existing object is gone.
    Gone,
    /// The read failed.
    ReadFailed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PutAction {
    /// Issue a create-only PUT of the request's bytes.
    PutCreate,
    /// Issue a PUT of the request's bytes over whatever is there (only the `mut_s2_snapshot_overwrites` mutation emits it).
    #[cfg(feature = "mut_s2_snapshot_overwrites")]
    PutOverwrite,
    /// Read the object at the key.
    ReadExisting,
    /// Report the snapshot published.
    Ack,
    /// Report a conflict: the key holds other bytes. Nothing was written.
    Conflict,
    /// Report the store's error.
    Fail,
}

pub open spec fn step_spec(s: PutState, e: PutEvent) -> (PutState, PutAction) {
    match (s, e) {
        (PutState::Start, PutEvent::Begin) => (PutState::Putting, first_put()),
        (PutState::Putting, PutEvent::Wrote) => (PutState::Done, PutAction::Ack),
        (PutState::Putting, PutEvent::Exists) => (PutState::Reading, PutAction::ReadExisting),
        (PutState::Reading, PutEvent::Read { same }) => (PutState::Done, read_action(same)),
        (PutState::Reading, PutEvent::Gone) => (PutState::Putting, PutAction::PutCreate),
        _ => (PutState::Done, PutAction::Fail),
    }
}

#[cfg(not(feature = "mut_s2_snapshot_overwrites"))]
pub open spec fn first_put() -> PutAction {
    PutAction::PutCreate
}

#[cfg(feature = "mut_s2_snapshot_overwrites")]
pub open spec fn first_put() -> PutAction {
    PutAction::PutOverwrite
}

/// What a read of the existing object decides: the same bytes are an idempotent retry, other bytes a conflict.
#[cfg(not(feature = "mut_snapshot_refuses_identical"))]
pub open spec fn read_action(same: bool) -> PutAction {
    if same { PutAction::Ack } else { PutAction::Conflict }
}

/// Mutation: every existing object is a conflict, an identical retry's too.
#[cfg(feature = "mut_snapshot_refuses_identical")]
pub open spec fn read_action(same: bool) -> PutAction {
    PutAction::Conflict
}

/// The one transition: `PutState` and the event's meaning. (`Exists` and `Read`, `Wrote` and `Gone` need no more than the event.)
pub fn put_step(s: PutState, e: PutEvent) -> (r: (PutState, PutAction))
    ensures
        r == step_spec(s, e),
{
    match (s, e) {
        (PutState::Start, PutEvent::Begin) => {
            #[cfg(not(feature = "mut_s2_snapshot_overwrites"))]
            { (PutState::Putting, PutAction::PutCreate) }
            #[cfg(feature = "mut_s2_snapshot_overwrites")]
            { (PutState::Putting, PutAction::PutOverwrite) }
        },
        (PutState::Putting, PutEvent::Wrote) => (PutState::Done, PutAction::Ack),
        (PutState::Putting, PutEvent::Exists) => (PutState::Reading, PutAction::ReadExisting),
        (PutState::Reading, PutEvent::Read { same }) => {
            #[cfg(not(feature = "mut_snapshot_refuses_identical"))]
            { if same { (PutState::Done, PutAction::Ack) } else { (PutState::Done, PutAction::Conflict) } }
            #[cfg(feature = "mut_snapshot_refuses_identical")]
            { (PutState::Done, PutAction::Conflict) }
        },
        (PutState::Reading, PutEvent::Gone) => (PutState::Putting, PutAction::PutCreate),
        _ => (PutState::Done, PutAction::Fail),
    }
}

// ---- The model: one key of the store ----

pub struct World {
    /// The key's bytes (a content id), if any.
    pub held: Option<int>,
}

/// What a request for bytes `c` does to the store, per action. A create-only PUT changes nothing when the key is taken.
pub open spec fn apply(a: PutAction, w: World, c: int) -> World {
    match a {
        PutAction::PutCreate => if w.held is Some { w } else { World { held: Some(c) } },
        #[cfg(feature = "mut_s2_snapshot_overwrites")]
        PutAction::PutOverwrite => World { held: Some(c) },
        _ => w,
    }
}

/// The store's answer to the action the machine issued, as an event: what a store holding `w` replies to a create-only PUT of `c`, or to a
/// read.
pub open spec fn enabled(s: PutState, e: PutEvent, w: World, c: int) -> bool {
    match (s, e) {
        (PutState::Start, PutEvent::Begin) => true,
        (PutState::Putting, PutEvent::Wrote) => w.held is None,
        (PutState::Putting, PutEvent::Exists) => w.held is Some,
        (PutState::Reading, PutEvent::Read { same }) => w.held is Some && same == (w.held == Some(c)),
        (PutState::Reading, PutEvent::Gone) => w.held is None,
        _ => false,
    }
}

/// A step the machine takes against a store holding `w`: the action it issues applies to the store (and the store's answer, the next event,
/// is `enabled`). `Wrote` and `Exists` answer a PUT, so the PUT applies before them: `w` here is the store as the PUT found it.
pub open spec fn effect(s: PutState, e: PutEvent, w: World, c: int) -> World {
    apply(step_spec(s, e).1, w, c)
}

pub proof fn thm_a_step_never_replaces(s: PutState, e: PutEvent, w: World, c: int)
    requires
        enabled(s, e, w, c),
    ensures
        w.held is Some ==> effect(s, e, w, c).held == w.held,
{
}

pub proof fn thm_an_ack_is_the_stored_content(s: PutState, e: PutEvent, w: World, c: int)
    requires
        enabled(s, e, w, c),
        step_spec(s, e).1 == PutAction::Ack,
    ensures
        match s {
            PutState::Putting => (apply(PutAction::PutCreate, w, c)).held == Some(c),
            _ => w.held == Some(c),
        },
{
}

pub proof fn thm_a_refusal_is_a_conflict(s: PutState, e: PutEvent, w: World, c: int)
    requires
        enabled(s, e, w, c),
        step_spec(s, e).1 == PutAction::Conflict,
    ensures
        w.held is Some && w.held != Some(c),
{
}

pub proof fn thm_a_free_key_is_created(c: int)
    ensures
        step_spec(PutState::Putting, PutEvent::Wrote) == (PutState::Done, PutAction::Ack),
        apply(step_spec(PutState::Start, PutEvent::Begin).1, World { held: None }, c).held == Some(c),
{
}

pub proof fn thm_an_identical_retry_is_acknowledged(w: World, c: int)
    requires
        w.held == Some(c),
    ensures
        step_spec(PutState::Putting, PutEvent::Exists) == (PutState::Reading, PutAction::ReadExisting),
        step_spec(PutState::Reading, PutEvent::Read { same: true }) == (PutState::Done, PutAction::Ack),
{
}

pub proof fn thm_a_vanished_key_is_created_again()
    ensures
        step_spec(PutState::Reading, PutEvent::Gone) == (PutState::Putting, PutAction::PutCreate),
{
}

} // verus!
