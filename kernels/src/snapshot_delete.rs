//! A snapshot's delete as a step machine (DESIGN-v5.1 s7.2, DESIGN-v5.2-delta CT 4.6), proven with Verus. `ExportRouter::delete_export_snapshot` performs the
//! request [`Next`] names and feeds the reply back as an [`Obs`]; the order, and what a failure does, are here.
//!
//! The order: PUT the snapshot's tomb (create-only; from then on no list serves the snapshot and no fork reads it), delete its index entry, delete its owner
//! markers, report. No request deletes the snapshot object: the collector is the only object deleter (D13) and removes it once its tomb is persistent
//! (`gc_pass`: object first, then the tomb). [`Next`] has no such request, so no plan, mutant or otherwise, can ask for one.
//!
//! * Safety [`thm_the_tomb_precedes_every_other_write`]: the entry is deleted only after the tomb landed, and the markers only after the entry went, so a
//!   crash anywhere leaves a tombed snapshot (unreadable) or a tombed snapshot with a stale entry or marker that the retry clears, never a readable snapshot
//!   with no entry or marker.
//! * Fail loud [`thm_a_failed_step_ends_the_delete_in_an_error`]: an error is never a fall-through to `Done`; the caller retries the whole (idempotent) delete.
//! * Liveness [`lemma_a_delete_ends`] (ranking: the phase) and [`lemma_a_delete_whose_steps_land_is_done`] (the partner of the error: steps that land end `Done`).
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red, and `kernels/tests/snapshot_delete.rs` must fail too):
//! `mut_snapshot_delete_ix_before_tomb`, `mut_snapshot_delete_markers_before_ix`, `mut_snapshot_delete_error_is_done`; liveness partner
//! `mut_snapshot_delete_stops_after_the_tomb`.

use vstd::prelude::*;

verus! {

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Phase {
    /// The tomb PUT is in flight.
    Tomb,
    /// The index entry delete is in flight.
    Entry,
    /// The owner-marker deletes are in flight.
    Markers,
    Ended,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Del {
    pub phase: Phase,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Fail {
    /// A step failed: the delete is not done and the caller retries it whole.
    Step,
    /// A step after the delete ended.
    Ended,
}

/// The request the production performs next. There is no request that deletes the snapshot object.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Next {
    /// PUT `s/{h}/{vol}/{inc}/{seq}.tomb`, create-only (an existing tomb is success). Reply `Ok` or `Err`.
    PutTomb,
    /// Delete `D/ix/{vol}/{inc}/{seq}` (a missing entry is success). Reply `Ok` or `Err`.
    DeleteEntry,
    /// Delete every owner marker of the sequence (none is success). Reply `Ok` or `Err`.
    DeleteMarkers,
    /// The snapshot is deleted.
    Done,
    /// The delete ends loudly.
    Fail(Fail),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Obs {
    Ok,
    Err,
}

pub open spec fn start_spec() -> Del {
    Del { phase: if cfg!(feature = "mut_snapshot_delete_ix_before_tomb") { Phase::Entry } else { Phase::Tomb } }
}

pub open spec fn first_spec() -> Next {
    if cfg!(feature = "mut_snapshot_delete_ix_before_tomb") { Next::DeleteEntry } else { Next::PutTomb }
}

pub fn start() -> (r: (Del, Next))
    ensures
        r.0 == start_spec(),
        r.1 == first_spec(),
{
    if cfg!(feature = "mut_snapshot_delete_ix_before_tomb") {
        (Del { phase: Phase::Entry }, Next::DeleteEntry)
    } else {
        (Del { phase: Phase::Tomb }, Next::PutTomb)
    }
}

pub open spec fn step_spec(d: Del, o: Obs) -> (Del, Next) {
    match (d.phase, o) {
        (Phase::Ended, _) => (d, Next::Fail(Fail::Ended)),
        (Phase::Tomb, Obs::Ok) => if cfg!(feature = "mut_snapshot_delete_ix_before_tomb") {
            (Del { phase: Phase::Markers }, Next::DeleteMarkers)
        } else if cfg!(feature = "mut_snapshot_delete_markers_before_ix") {
            (Del { phase: Phase::Markers }, Next::DeleteMarkers)
        } else {
            (Del { phase: Phase::Entry }, Next::DeleteEntry)
        },
        (Phase::Entry, Obs::Ok) => if cfg!(feature = "mut_snapshot_delete_ix_before_tomb") {
            (Del { phase: Phase::Tomb }, Next::PutTomb)
        } else if cfg!(feature = "mut_snapshot_delete_stops_after_the_tomb") {
            (Del { phase: Phase::Ended }, Next::Done)
        } else {
            (Del { phase: Phase::Markers }, Next::DeleteMarkers)
        },
        (Phase::Markers, Obs::Ok) => if cfg!(feature = "mut_snapshot_delete_markers_before_ix") {
            (Del { phase: Phase::Entry }, Next::DeleteEntry)
        } else {
            (Del { phase: Phase::Ended }, Next::Done)
        },
        (_, Obs::Err) => if cfg!(feature = "mut_snapshot_delete_error_is_done") {
            (Del { phase: Phase::Ended }, Next::Done)
        } else {
            (Del { phase: Phase::Ended }, Next::Fail(Fail::Step))
        },
    }
}

#[allow(clippy::if_same_then_else)] // verus! code: the form the proof needs
pub fn step(d: Del, o: Obs) -> (r: (Del, Next))
    ensures
        r == step_spec(d, o),
{
    match (d.phase, o) {
        (Phase::Ended, _) => (d, Next::Fail(Fail::Ended)),
        (Phase::Tomb, Obs::Ok) => if cfg!(feature = "mut_snapshot_delete_ix_before_tomb") {
            (Del { phase: Phase::Markers }, Next::DeleteMarkers)
        } else if cfg!(feature = "mut_snapshot_delete_markers_before_ix") {
            (Del { phase: Phase::Markers }, Next::DeleteMarkers)
        } else {
            (Del { phase: Phase::Entry }, Next::DeleteEntry)
        },
        (Phase::Entry, Obs::Ok) => if cfg!(feature = "mut_snapshot_delete_ix_before_tomb") {
            (Del { phase: Phase::Tomb }, Next::PutTomb)
        } else if cfg!(feature = "mut_snapshot_delete_stops_after_the_tomb") {
            (Del { phase: Phase::Ended }, Next::Done)
        } else {
            (Del { phase: Phase::Markers }, Next::DeleteMarkers)
        },
        (Phase::Markers, Obs::Ok) => if cfg!(feature = "mut_snapshot_delete_markers_before_ix") {
            (Del { phase: Phase::Entry }, Next::DeleteEntry)
        } else {
            (Del { phase: Phase::Ended }, Next::Done)
        },
        (_, Obs::Err) => if cfg!(feature = "mut_snapshot_delete_error_is_done") {
            (Del { phase: Phase::Ended }, Next::Done)
        } else {
            (Del { phase: Phase::Ended }, Next::Fail(Fail::Step))
        },
    }
}

/// The go-ahead to delete the snapshot's index entry or its owner markers: built only by [`go_of`], from the request the kernel named, and it
/// remembers which delete and which snapshot (`inc`, `sequence`). The performers (`ExportRouter::delete_snapshot_entry`,
/// `delete_snapshot_markers`) take it BY VALUE and ask [`AfterTomb::licenses_entry`] / [`AfterTomb::licenses_markers`] before their delete: the
/// entry's delete does not run on the markers' go-ahead, nor either on another snapshot's, and a go-ahead is consumed by the delete it licenses,
/// so one go cannot license a second delete. A private field, no derive (no `Clone`, `Copy`): nothing else builds or duplicates one.
pub struct AfterTomb {
    entry: bool,
    inc: u128,
    sequence: u64,
}

impl AfterTomb {
    /// The go-ahead is for the index entry's delete of snapshot (`inc`, `sequence`).
    pub closed spec fn entry_spec(&self, inc: u128, sequence: u64) -> bool {
        self.entry && self.inc == inc && self.sequence == sequence
    }

    /// The go-ahead is for the owner markers' delete of snapshot (`inc`, `sequence`).
    pub closed spec fn markers_spec(&self, inc: u128, sequence: u64) -> bool {
        !self.entry && self.inc == inc && self.sequence == sequence
    }

    /// Consumes the go-ahead: whether it licenses the index entry's delete of snapshot (`inc`, `sequence`).
    pub fn licenses_entry(self, inc: u128, sequence: u64) -> (b: bool)
        ensures
            b == self.entry_spec(inc, sequence),
    {
        // mut_snapshot_delete_go_unbound: the pre-#389 behaviour, a go-ahead bound to no snapshot (only entry-versus-markers is checked)
        self.entry && (cfg!(feature = "mut_snapshot_delete_go_unbound") || (self.inc == inc && self.sequence == sequence))
    }

    /// Consumes the go-ahead: whether it licenses the owner markers' delete of snapshot (`inc`, `sequence`).
    pub fn licenses_markers(self, inc: u128, sequence: u64) -> (b: bool)
        ensures
            b == self.markers_spec(inc, sequence),
    {
        !self.entry && (cfg!(feature = "mut_snapshot_delete_go_unbound") || (self.inc == inc && self.sequence == sequence))
    }
}

/// Whether a request is one of the two deletes that follow the tomb (the go-ahead of [`step_go`] / [`start_go`]).
pub open spec fn go_of_spec(n: Next) -> bool {
    if cfg!(feature = "mut_snapshot_delete_go_any") { true } else { n is DeleteEntry || n is DeleteMarkers }
}

/// Whether the go-ahead minted for `n` is the index entry's (as against the markers').
pub open spec fn go_entry_spec(n: Next) -> bool {
    if cfg!(feature = "mut_snapshot_delete_go_markers_is_entry") { true } else { n is DeleteEntry }
}

/// `Some` exactly for [`Next::DeleteEntry`] and [`Next::DeleteMarkers`]: the mint of a [`AfterTomb`], bound to snapshot (`inc`, `sequence`). Private: it
/// takes the request as an argument, and a request is a plain value anyone can build. The public ways to a go-ahead are [`start_go`] and [`step_go`],
/// which take the request from the step itself, so the licence comes from the decision alone.
///
/// Mutations: `mut_snapshot_delete_go_any` mints one for every request, the tomb's included; `mut_snapshot_delete_go_markers_is_entry` makes the
/// markers' go-ahead the entry's; `mut_snapshot_delete_go_unbound` the pre-#389 behaviour: `licenses_*` ignore (`inc`, `sequence`), so one snapshot's go-ahead licenses another snapshot's delete.
fn go_of(n: Next, inc: u128, sequence: u64) -> (r: Option<AfterTomb>)
    ensures
        r.is_some() == go_of_spec(n),
        r.is_some() ==> (r.unwrap().entry_spec(inc, sequence) == go_entry_spec(n) && r.unwrap().markers_spec(inc, sequence) == !go_entry_spec(n)),
{
    if cfg!(feature = "mut_snapshot_delete_go_any") {
        return Some(AfterTomb { entry: matches!(n, Next::DeleteEntry), inc, sequence });
    }
    match n {
        Next::DeleteEntry => Some(AfterTomb { entry: true, inc, sequence }),
        Next::DeleteMarkers => Some(AfterTomb { entry: cfg!(feature = "mut_snapshot_delete_go_markers_is_entry"), inc, sequence }),
        _ => None,
    }
}

/// [`start`] and the go-ahead for its request (`None` for the tomb's: the first request is not one of the two deletes after it).
pub fn start_go(inc: u128, sequence: u64) -> (r: ((Del, Next), Option<AfterTomb>))
    ensures
        r.0.0 == start_spec(),
        r.0.1 == first_spec(),
        r.1.is_some() == go_of_spec(first_spec()),
        r.1.is_some() ==> (r.1.unwrap().entry_spec(inc, sequence) == go_entry_spec(first_spec()) && r.1.unwrap().markers_spec(inc, sequence) == !go_entry_spec(first_spec())),
{
    let (d, n) = start();
    let go = go_of(n, inc, sequence);
    ((d, n), go)
}

/// [`step`] and the go-ahead for the request it names: `Some` exactly when [`go_of_spec`] holds of that request. The request is the step's own result,
/// never an argument, so no caller can ask for a go-ahead the kernel did not decide.
pub fn step_go(d: Del, o: Obs, inc: u128, sequence: u64) -> (r: ((Del, Next), Option<AfterTomb>))
    ensures
        r.0 == step_spec(d, o),
        r.1.is_some() == go_of_spec(step_spec(d, o).1),
        r.1.is_some() ==> (r.1.unwrap().entry_spec(inc, sequence) == go_entry_spec(step_spec(d, o).1) && r.1.unwrap().markers_spec(inc, sequence) == !go_entry_spec(step_spec(d, o).1)),
{
    let (d2, n) = step(d, o);
    let go = go_of(n, inc, sequence);
    ((d2, n), go)
}

/// Safety: the first request carries no go-ahead, and one is minted only for a request the step took after a landed step (the tomb's, or the entry's).
pub proof fn thm_a_go_ahead_follows_a_landed_step(d: Del, o: Obs)
    ensures
        !go_of_spec(first_spec()),
        go_of_spec(step_spec(d, o).1) ==> (o is Ok && (d.phase is Tomb || d.phase is Entry)),
{
}

/// Safety: the go-ahead names its delete: the entry's request yields the entry's, the markers' request the markers'.
pub proof fn thm_a_go_ahead_names_its_delete()
    ensures
        go_entry_spec(Next::DeleteEntry),
        !go_entry_spec(Next::DeleteMarkers),
{
}

/// Liveness partner: the tomb's success hands the delete its go-ahead for the entry.
pub proof fn lemma_a_landed_tomb_yields_the_go_ahead()
    ensures
        go_of_spec(step_spec(Del { phase: Phase::Tomb }, Obs::Ok).1),
{
}

/// What the store holds, as far as the order is concerned: the tomb, then the entry, then the markers go in that order.
pub open spec fn tomb_done(d: Del) -> bool {
    d.phase is Entry || d.phase is Markers || d.phase is Ended
}

/// Safety: the entry delete is requested only from the phase the tomb's success led to, and the marker delete only from the entry's.
pub proof fn thm_the_tomb_precedes_every_other_write(d: Del, o: Obs)
    ensures
        step_spec(d, o).1 is DeleteEntry ==> (d.phase is Tomb && o is Ok),
        step_spec(d, o).1 is DeleteMarkers ==> (d.phase is Entry && o is Ok),
        step_spec(d, o).1 is PutTomb ==> false,
        first_spec() == Next::PutTomb,
{
}

/// Fail loud: an error ends the delete in `Fail`, and no `Done` follows an error.
pub proof fn thm_a_failed_step_ends_the_delete_in_an_error(d: Del)
    requires
        !(d.phase is Ended),
    ensures
        step_spec(d, Obs::Err).1 == Next::Fail(Fail::Step),
{
}

/// A `Done` only follows the markers' success.
pub proof fn thm_done_follows_only_the_markers(d: Del, o: Obs)
    ensures
        step_spec(d, o).1 is Done ==> (d.phase is Markers && o is Ok),
{
}

/// The ranking that ends every delete: the phase.
pub open spec fn rank(d: Del) -> int {
    match d.phase {
        Phase::Tomb => 3,
        Phase::Entry => 2,
        Phase::Markers => 1,
        Phase::Ended => 0,
    }
}

/// Liveness: every observation of a running delete advances it or ends it.
pub proof fn lemma_a_delete_ends(d: Del, o: Obs)
    requires
        !(d.phase is Ended),
    ensures
        rank(step_spec(d, o).0) < rank(d),
{
}

/// Partner of the error: steps that land take the delete through its three requests to `Done`.
pub proof fn lemma_a_delete_whose_steps_land_is_done()
    ensures
        ({
            let (d0, n0) = (start_spec(), first_spec());
            let (d1, n1) = step_spec(d0, Obs::Ok);
            let (d2, n2) = step_spec(d1, Obs::Ok);
            let (_d3, n3) = step_spec(d2, Obs::Ok);
            n0 == Next::PutTomb && n1 == Next::DeleteEntry && n2 == Next::DeleteMarkers && n3 == Next::Done
        }),
{
}

} // verus!
