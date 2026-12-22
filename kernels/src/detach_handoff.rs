//! A detach that meets a handoff (area C, second pass). The handoff coordinator clones an export's cache (`freeze_all`, `unfreeze_all`,
//! `takeover_exports`) and freezes its flush gate (`WriteCache::freeze_flushes`: every PUT is refused with `CacheError::HandoffInProgress`
//! until the handoff ends). A detach that arrives then cannot finish: its drain is refused, and the teardown cannot unwrap a cache a clone
//! still holds. This module is the whole decision of what the router does with that detach, from the request to the report.
//!
//! What origin/main did (`Router::remove_export`, `Router::teardown_export`): the export left the map (`self.exports.remove`) and then the
//! teardown ran. A teardown that owed (a clone still held the cache after its 5 s wait, or the drain was refused) returned `DrainIncomplete`
//! with the export already gone, so the owed detach was NOT retried against anything: the retry found no export and answered `Ok(())`
//! ("Export doesn't exist, nothing to remove"), a detach reported while a holder could still write and blocks were still unflushed. A detach
//! that arrived while another's teardown ran answered `Ok(())` the same way, and a create of the name was admitted over the open cache. The
//! drain itself looped 100 passes with backoff (minutes) against a gate that refuses every pass until the handoff ends.
//!
//! The decisions, called verbatim by the router:
//!
//! * [`entry`]: what a request does given where the export's state lives ([`Loc`]): a detach of a live export drains it; of a `Stranded` one
//!   (torn down, cache retained because something is owed) resumes the close of the retained cache; of one `Closing` (another teardown runs)
//!   is refused; of an absent one has nothing to remove. A create or attach is refused while the name's cache is `Closing` or `Stranded`.
//!   A purge drops a stranded record only once its other holders are gone ([`claim_action`]).
//! * [`may_close`]: a detach closes (unwraps and shuts down) the cache only once nothing is owed; a cache that owes blocks is retained.
//! * [`teardown_end`]: where the state lives after a teardown attempt, and what is owed: nothing owed leaves; owed with a surviving cache
//!   (retained, or still held by a clone) is `Stranded` and the detach is retried against it.
//! * [`drain_err`]: a drain pass refused by a handoff ([`DrainErr::Held`]) ends the drain at once, owed ([`DrainEnd::Held`]); a fenced one ends
//!   fenced; any other error retries.
//!
//! [`thm_a_detach_never_releases_a_volume_a_handoff_holds`] is the safety: in every interleaving of writes, handoff clones, freezes, flushes,
//! detach, purge and create requests (no bound), a name released (absent, or a detach reported) has no holder and no unflushed block, no create
//! ran over an open cache, and no purged volume keeps a stranded cache. [`lemma_an_owed_detach_completes`] and its ranking are the liveness.
//!
//! A create and a purge of an absent name also claim it ([`claim_loc`]): the name is `Closing` while the create builds its export
//! (`Absent -> Closing -> Serving`, [`WEvent::Created`], or back to `Absent` when it fails, [`WEvent::CreateFailed`]) and while a purge
//! sweeps a name nothing serves (`Absent -> Closing -> Absent`, [`WEvent::Swept`]). Every other request on a `Closing` name is refused, so a
//! purge never sees a name absent while a create has files open, and a create never starts under a sweep
//! ([`thm_a_create_and_a_purge_of_one_name_never_overlap`]; liveness [`lemma_an_in_flight_create_or_sweep_ends`]).
//!
//! Axiom (environment only), FA-handoff-ends: a handoff eventually ends, completed or aborted: every clone it took is dropped, its flush gate
//! reopens (`unfreeze_flushes`) or its process exits, and a retry of the detach runs in a gap between handoffs. Nothing here assumes anything
//! about the detach's own code.
//!
//! The purge step samples outstanding holders after the bounded close wait. A held cache stays stranded. A completed close holds the name
//! through the local and remote sweep. Only an explicit drop event consumes a holder. Locks held by independent processes are outside this
//! model and tested separately. Also outside the model is a cache whose `shutdown`
//! failed after the last clone dropped (consumed, nothing holds it, every block is in the store: owed once, then absent).
//!
//! Mutations (`scripts/verify-kernels.sh --features <m>` must go red): `mut_c2_today` (a teardown that owes leaves nothing behind: origin/main),
//! `mut_c2_close_owed` (a cache that owes blocks is closed), `mut_c2_resume_done` (a retry against a stranded cache reports),
//! `mut_c2_closing_done` (a detach during another's teardown reports), `mut_c2_create_over_strand` (a create over an open cache),
//! `mut_c2_purge_keeps_strand` (a purge leaves the stranded record), `mut_c2_claim_skipped` (a create or a purge of an absent name does not claim it:
//! `claim_loc` leaves `Absent`), and the liveness ones `mut_c2_never_resumes` (a stranded detach is
//! refused forever), `mut_c2_closed_stays_stranded` (a closed cache stays recorded as owed), `mut_c2_held_retries` (a refused drain pass retries).

use vstd::prelude::*;

use crate::detach_kernel::DrainEnd;
use crate::export_lifecycle::owed_after_close;

verus! {

/// Where an export's state lives.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Loc {
    /// No export and no record.
    Absent,
    /// The export is in the router's map.
    Serving,
    /// A teardown runs on it (the export left the map; its parts are the teardown's).
    Closing,
    /// A teardown ended with something owed and the cache survives: the router retains it, handler closed, scheduler gone.
    Stranded,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Op {
    Detach,
    Purge,
    /// Create or attach.
    Create,
}

/// What the router does with a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Act {
    /// Detach of a live export: drain it, then tear it down.
    Drain,
    /// Detach of a stranded export: retry the close of the retained cache.
    Resume,
    /// Nothing to remove: report.
    Done,
    /// Refused: another teardown runs or the name's cache is still open.
    Refuse,
    /// Admitted.
    Proceed,
    /// A purge of a stranded export: drop the retained record.
    DropStrand,
}

pub open spec fn entry_spec(op: Op, loc: Loc) -> Act {
    match op {
        Op::Detach => match loc {
            Loc::Absent => Act::Done,
            Loc::Serving => Act::Drain,
            Loc::Closing => if cfg!(feature = "mut_c2_closing_done") { Act::Done } else { Act::Refuse },
            Loc::Stranded => if cfg!(feature = "mut_c2_resume_done") {
                Act::Done
            } else if cfg!(feature = "mut_c2_never_resumes") {
                Act::Refuse
            } else {
                Act::Resume
            },
        },
        Op::Purge => match loc {
            Loc::Absent | Loc::Serving => Act::Proceed,
            Loc::Closing => Act::Refuse,
            Loc::Stranded => if cfg!(feature = "mut_c2_purge_keeps_strand") { Act::Proceed } else { Act::DropStrand },
        },
        Op::Create => match loc {
            Loc::Absent | Loc::Serving => Act::Proceed,
            Loc::Closing | Loc::Stranded => if cfg!(feature = "mut_c2_create_over_strand") { Act::Proceed } else { Act::Refuse },
        },
    }
}

/// A create on `Serving` is `Proceed` because the create path handles an existing export itself: it answers `Ok` (idempotent, no claim, [`claim_loc`] leaves
/// `Serving`) and builds nothing. A create is refused only over a name whose cache is not closed (`Closing`, `Stranded`).
///
/// What a request on a name does, decided by where its state lives. `Router::remove_export` (detach and purge) and `Router::admit_lifecycle`
/// (create, attach) call it with the loc they read.
pub fn entry(op: Op, loc: Loc) -> (a: Act)
    ensures
        a == entry_spec(op, loc),
{
    match op {
        Op::Detach => match loc {
            Loc::Absent => Act::Done,
            Loc::Serving => Act::Drain,
            Loc::Closing => if cfg!(feature = "mut_c2_closing_done") { Act::Done } else { Act::Refuse },
            Loc::Stranded => if cfg!(feature = "mut_c2_resume_done") {
                Act::Done
            } else if cfg!(feature = "mut_c2_never_resumes") {
                Act::Refuse
            } else {
                Act::Resume
            },
        },
        Op::Purge => match loc {
            Loc::Absent | Loc::Serving => Act::Proceed,
            Loc::Closing => Act::Refuse,
            Loc::Stranded => if cfg!(feature = "mut_c2_purge_keeps_strand") { Act::Proceed } else { Act::DropStrand },
        },
        Op::Create => match loc {
            Loc::Absent | Loc::Serving => Act::Proceed,
            Loc::Closing | Loc::Stranded => if cfg!(feature = "mut_c2_create_over_strand") { Act::Proceed } else { Act::Refuse },
        },
    }
}

/// The final claim also sees whether a stranded cache is still in use.
/// Its router-owned reference is excluded from `held`.
pub open spec fn claim_action_spec(op: Op, loc: Loc, held: bool) -> Act {
    let action = entry_spec(op, loc);
    if held && action is DropStrand { Act::Refuse } else { action }
}

pub fn claim_action(op: Op, loc: Loc, held: bool) -> (a: Act)
    ensures
        a == claim_action_spec(op, loc, held),
{
    let action = entry(op, loc);
    match action {
        Act::DropStrand if held => Act::Refuse,
        _ => action,
    }
}

/// Where the name lives once a request `entry` admitted (`Proceed`) holds it: a create or a purge of an `Absent` name holds it `Closing` until it
/// ends (`ExportRouter::claim_for_create`, `claim_export`); every other admitted request leaves the location as it was (a create of a `Serving`
/// export is the create path's idempotent `Ok`; a purge of a `Serving` one is claimed by the teardown that removes it).
pub open spec fn claim_loc_spec(op: Op, loc: Loc) -> Loc {
    match loc {
        Loc::Absent => match op {
            Op::Detach => loc,
            _ => if cfg!(feature = "mut_c2_claim_skipped") { Loc::Absent } else { Loc::Closing },
        },
        _ => loc,
    }
}

pub fn claim_loc(op: Op, loc: Loc) -> (l: Loc)
    ensures
        l == claim_loc_spec(op, loc),
{
    match loc {
        Loc::Absent => match op {
            Op::Detach => loc,
            _ => if cfg!(feature = "mut_c2_claim_skipped") { Loc::Absent } else { Loc::Closing },
        },
        _ => loc,
    }
}

/// The claim holds the name `Closing` for the sweep that follows (a teardown, or a purge's S3 sweep): built only by [`hold`]. The sweep of a claimed
/// name (`ExportRouter::purge_swept`, reached from `remove_export` and `purge_absent_export`) takes it, so none runs on a name this claim did not hold.
/// The unsaved-create unwind (`finish_unsaved`) reaches `purge_s3_state` without it: it holds no name, and runs under the attempt's own head purge claim.
/// A private field, no derive: nothing else builds one.
#[allow(dead_code)] // the private `seal` is the guarantee: nothing else builds one, and nothing reads it
pub struct SweepHeld {
    seal: (),
}

/// Whether the claim `claim_action` answered `act` leaves the name `Closing`: a resume and a dropped strand always (`claim_export` inserts `Closing`),
/// a drain or an admitted purge when the export left the map (`removed`) or the name was absent and [`claim_loc_spec`] holds it `Closing`. A detach of
/// an absent name, a refusal and a `Done` hold nothing.
pub open spec fn hold_spec(op: Op, act: Act, removed: bool) -> bool {
    if cfg!(feature = "mut_c2_hold_any") {
        true
    } else {
        match act {
            Act::Resume | Act::DropStrand => true,
            Act::Drain | Act::Proceed => removed || claim_loc_spec(op, Loc::Absent) == Loc::Closing,
            Act::Done | Act::Refuse => false,
        }
    }
}

/// `Some` exactly when [`hold_spec`]: the only way to a [`SweepHeld`].
///
/// Mutation: `mut_c2_hold_any` mints one for every answer.
pub fn hold(op: Op, act: Act, removed: bool) -> (r: Option<SweepHeld>)
    ensures
        r.is_some() == hold_spec(op, act, removed),
{
    if cfg!(feature = "mut_c2_hold_any") {
        return Some(SweepHeld { seal: () });
    }
    match act {
        Act::Resume | Act::DropStrand => Some(SweepHeld { seal: () }),
        Act::Drain | Act::Proceed => if removed || matches!(claim_loc(op, Loc::Absent), Loc::Closing) { Some(SweepHeld { seal: () }) } else { None },
        Act::Done | Act::Refuse => None,
    }
}

/// A refusal and a `Done` never hold the name; a purge that finds nothing to drain holds it (the sweep's claim), a detach that finds nothing does not.
pub proof fn thm_only_an_admitted_claim_holds_the_name(op: Op, loc: Loc, held: bool, removed: bool)
    ensures
        claim_action_spec(op, loc, held) is Refuse ==> !hold_spec(op, claim_action_spec(op, loc, held), removed),
        claim_action_spec(op, loc, held) is Done ==> !hold_spec(op, claim_action_spec(op, loc, held), removed),
{
}

/// Liveness partner: a purge of an absent name is admitted and holds it (so its sweep has a [`SweepHeld`] to take).
pub proof fn lemma_a_purge_of_an_absent_name_holds_it()
    ensures
        hold_spec(Op::Purge, claim_action_spec(Op::Purge, Loc::Absent, false), false),
{
}

/// Whether the teardown may close the cache (unwrap it and save its metadata, which consumes it): `retain` is a detach (its state is kept
/// when something is owed), as against a process shutdown, which closes whatever it holds. A detach closes only a cache that owes nothing.
pub open spec fn may_close_spec(remaining: u64, retain: bool) -> bool {
    if cfg!(feature = "mut_c2_close_owed") {
        true
    } else {
        remaining == 0 || !retain
    }
}

pub fn may_close(remaining: u64, retain: bool) -> (r: bool)
    ensures
        r == may_close_spec(remaining, retain),
{
    if cfg!(feature = "mut_c2_close_owed") {
        true
    } else {
        remaining == 0 || !retain
    }
}

/// Where a teardown attempt left the export's state, and what the detach owes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct End {
    pub loc: Loc,
    pub owed: u64,
}

/// After a teardown: `remaining` blocks owed by the drain, `attempted` the cache was closed ([`may_close`]), `metadata_saved` its `shutdown`
/// saved the metadata, `refs_left` other references to the cache after the bounded wait (the observed count when no close was attempted).
/// The cache survives when no close was attempted or a clone still holds it; owed with a surviving cache is `Stranded` for a detach (`retain`).
pub open spec fn end_spec(remaining: u64, attempted: bool, metadata_saved: bool, refs_left: u64, retain: bool) -> End {
    let owed = crate::export_lifecycle::owed_spec(remaining, attempted && metadata_saved, refs_left);
    let survives = !attempted || refs_left > 0;
    End {
        loc: if cfg!(feature = "mut_c2_today") {
            Loc::Absent
        } else if owed == 0 {
            if cfg!(feature = "mut_c2_closed_stays_stranded") { Loc::Stranded } else { Loc::Absent }
        } else if retain && survives {
            Loc::Stranded
        } else {
            Loc::Absent
        },
        owed,
    }
}

pub fn teardown_end(remaining: u64, attempted: bool, metadata_saved: bool, refs_left: u64, retain: bool) -> (e: End)
    ensures
        e == end_spec(remaining, attempted, metadata_saved, refs_left, retain),
{
    let owed = owed_after_close(remaining, attempted && metadata_saved, refs_left);
    let survives = !attempted || refs_left > 0;
    let loc = if cfg!(feature = "mut_c2_today") {
        Loc::Absent
    } else if owed == 0 {
        if cfg!(feature = "mut_c2_closed_stays_stranded") { Loc::Stranded } else { Loc::Absent }
    } else if retain && survives {
        Loc::Stranded
    } else {
        Loc::Absent
    };
    End { loc, owed }
}

/// Why a drain pass failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DrainErr {
    /// A newer fence token owns the volume (`CacheError::Fenced`).
    Fenced,
    /// A handoff holds the volume: the flush gate refuses every PUT until it ends (`CacheError::HandoffInProgress`).
    Held,
    /// A sync of the local cache failed and the flushing file can never be retired (`flushing_file::rotation_stuck`): no pass can rotate again.
    Latched,
    /// Any other error (a store outage): the next pass may succeed.
    Other,
}

/// How the drain loop ends on a failed pass: `Some(end)` stops it, `None` retries after a backoff.
pub open spec fn drain_err_spec(e: DrainErr) -> Option<DrainEnd> {
    match e {
        DrainErr::Fenced => Some(DrainEnd::Fenced),
        DrainErr::Held => if cfg!(feature = "mut_c2_held_retries") { None } else { Some(DrainEnd::Held) },
        DrainErr::Latched => Some(DrainEnd::Exhausted),
        DrainErr::Other => None,
    }
}

pub fn drain_err(e: DrainErr) -> (r: Option<DrainEnd>)
    ensures
        r == drain_err_spec(e),
{
    match e {
        DrainErr::Fenced => Some(DrainEnd::Fenced),
        DrainErr::Held => if cfg!(feature = "mut_c2_held_retries") { None } else { Some(DrainEnd::Held) },
        DrainErr::Latched => Some(DrainEnd::Exhausted),
        DrainErr::Other => None,
    }
}

/// Liveness partner of a drain pass refused by a handoff: the drain ends on the first refusal (never loops against a gate that cannot admit
/// a pass), owed, and a retry finds the gate when the handoff has ended.
pub proof fn lemma_a_held_drain_ends(dirty_now: u64, syncing_now: u64, final_sync_ok: bool)
    ensures
        drain_err_spec(DrainErr::Held) == Some(DrainEnd::Held),
        crate::detach_kernel::remaining_spec(DrainEnd::Held, dirty_now, syncing_now, final_sync_ok) > 0,
{
}

// ---------------------------------------------------------------------------------------------------------------------------------
// The world: writes, the handoff's clones and freeze, flushes, and the requests, in every interleaving.
// ---------------------------------------------------------------------------------------------------------------------------------

pub struct World {
    pub loc: Loc,
    /// References to the cache other than the router's (the handoff coordinator's clones).
    pub holders: u64,
    /// Blocks the store lacks.
    pub unflushed: u64,
    /// The handoff's flush gate is frozen: no PUT is admitted.
    pub frozen: bool,
    /// The last answer to a detach was a report.
    pub reported: bool,
    /// A create ran while the name's cache was open (two caches on one set of files).
    pub shadow: bool,
    /// The volume was purged and nothing recreated it since.
    pub purged: bool,
    /// A create holds the name (`Closing`) and has not yet put its export in the map.
    pub creating: bool,
    /// A purge of a name nothing serves holds it (`Closing`) for its sweep.
    pub sweeping: bool,
}

pub enum WEvent {
    /// A write, admitted only by a serving export (the handler's gate is proven in `handoff_phase`).
    Write,
    /// The coordinator clones the cache (`freeze_all`, `unfreeze_all`, `takeover_exports` read the router's map, so only a serving export).
    Take,
    /// A clone drops.
    Drop,
    /// The handoff freezes the flush gate.
    Freeze,
    /// The handoff ends: the gate reopens.
    Unfreeze,
    /// One drain pass, admitted only through an open gate.
    Flush,
    /// A request arrives.
    Begin { op: Op },
    /// A create that holds the name puts its export in the map.
    Created,
    /// A create that holds the name fails and cleans up: the name is absent again.
    CreateFailed,
    /// A purge finishes its sweep or releases its claim on cancellation.
    Swept,
    SweepCancelled,
    /// A teardown attempt ends: the drain's result is the world's `unflushed`, the clones' the world's `holders`.
    End { metadata_saved: bool },
}

pub open spec fn start() -> World {
    World { loc: Loc::Absent, holders: 0, unflushed: 0, frozen: false, reported: false, shadow: false, purged: false, creating: false, sweeping: false }
}

pub open spec fn enabled(w: World, e: WEvent) -> bool {
    match e {
        WEvent::Write => w.loc is Serving && !w.frozen && w.unflushed < u64::MAX,
        WEvent::Take => w.loc is Serving && w.holders < u64::MAX,
        WEvent::Drop => w.holders > 0,
        WEvent::Freeze => true,
        WEvent::Unfreeze => true,
        WEvent::Flush => (w.loc is Serving || w.loc is Closing) && !w.frozen,
        WEvent::Begin { op } => true,
        WEvent::Created | WEvent::CreateFailed => w.creating,
        WEvent::Swept | WEvent::SweepCancelled => w.sweeping,
        WEvent::End { metadata_saved } => w.loc is Closing && !w.creating && !w.sweeping,
    }
}

pub open spec fn step(w: World, e: WEvent) -> World {
    match e {
        WEvent::Write => World { unflushed: (w.unflushed + 1) as u64, ..w },
        WEvent::Take => World { holders: (w.holders + 1) as u64, ..w },
        WEvent::Drop => World { holders: (w.holders - 1) as u64, ..w },
        WEvent::Freeze => World { frozen: true, ..w },
        WEvent::Unfreeze => World { frozen: false, ..w },
        WEvent::Flush => World { unflushed: 0, ..w },
        WEvent::Begin { op } => match claim_action_spec(op, w.loc, w.holders > 0) {
            Act::Drain | Act::Resume => World { loc: Loc::Closing, reported: false, ..w },
            Act::Done => World { reported: true, ..w },
            Act::Refuse => World { reported: false, ..w },
            Act::Proceed => match op {
                Op::Detach => w,
                // Only a successful close can begin the sweep.
                Op::Purge => if w.loc is Stranded {
                    World { purged: true, ..w }
                } else if w.loc is Absent {
                    // A purge of a name nothing serves holds it for its sweep (`claim_loc`), and ends it with `Swept`.
                    World { loc: claim_loc_spec(Op::Purge, w.loc), sweeping: true, reported: false, purged: false, ..w }
                } else if w.holders > 0 {
                    World { loc: Loc::Stranded, reported: false, ..w }
                } else {
                    World { loc: Loc::Closing, sweeping: true, unflushed: 0, reported: false, ..w }
                },
                Op::Create => if w.loc is Absent {
                    // A create of an absent name holds it while it builds its export (`claim_loc`), and ends with `Created` or `CreateFailed`.
                    World {
                        loc: claim_loc_spec(Op::Create, w.loc),
                        creating: true,
                        reported: false,
                        purged: false,
                        ..w
                    }
                } else {
                    // A create of a served export is the create path's idempotent Ok: nothing changes.
                    World { reported: false, shadow: w.shadow || w.loc is Closing || w.loc is Stranded, purged: false, ..w }
                },
            },
            Act::DropStrand => World { loc: Loc::Closing, sweeping: true, unflushed: 0, reported: false, ..w },
        },
        WEvent::Created => World { loc: Loc::Serving, creating: false, reported: false, purged: false, ..w },
        WEvent::CreateFailed => World { loc: Loc::Absent, creating: false, ..w },
        WEvent::SweepCancelled => World { loc: Loc::Absent, sweeping: false, ..w },
        WEvent::Swept => World { loc: Loc::Absent, sweeping: false, purged: true, ..w },
        WEvent::End { metadata_saved } => {
            let attempted = may_close_spec(w.unflushed, true);
            let r = end_spec(w.unflushed, attempted, metadata_saved, w.holders, true);
            World { loc: r.loc, reported: r.owed == 0, ..w }
        },
    }
}

pub open spec fn inv(w: World) -> bool {
    // A released name has no holder and owes no block.
    &&& w.loc is Absent ==> w.holders == 0 && w.unflushed == 0
    // A detach is reported only for a released name.
    &&& w.reported ==> w.loc is Absent
    // No create over an open cache.
    &&& !w.shadow
    // A purged volume keeps no stranded cache.
    &&& w.loc is Stranded || w.loc is Serving || w.loc is Closing ==> !w.purged
    // A create or a sweep holds its name `Closing`, and never both at once: a purge never sees a name absent while a create has files open.
    &&& (w.creating || w.sweeping) ==> w.loc is Closing
    &&& !(w.creating && w.sweeping)
    // A sweep or create may run only once the old cache is closed.
    &&& (w.creating || w.sweeping) ==> w.holders == 0 && w.unflushed == 0
}

/// A purge request cannot consume another user's handle. Every remaining
/// external reference must be released by a separate Drop event.
pub proof fn thm_purge_preserves_outstanding_holders(w: World)
    requires
        inv(w),
        w.holders > 0,
    ensures
        step(w, WEvent::Begin { op: Op::Purge }).holders == w.holders,
        !step(w, WEvent::Begin { op: Op::Purge }).sweeping,
        !step(w, WEvent::Begin { op: Op::Purge }).purged,
{
}

pub proof fn lemma_the_start_is_in_the_invariant()
    ensures
        inv(start()),
{
}

pub proof fn lemma_every_event_keeps_the_invariant(w: World, e: WEvent)
    requires
        inv(w),
        enabled(w, e),
    ensures
        inv(step(w, e)),
{
    if let WEvent::End { metadata_saved } = e {
        // A zero owed means nothing was owed and the cache closed with no other reference.
        let attempted = may_close_spec(w.unflushed, true);
        let r = end_spec(w.unflushed, attempted, metadata_saved, w.holders, true);
        if r.owed == 0 {
            assert(w.unflushed == 0 && w.holders == 0);
        }
        if r.loc is Absent {
            assert(w.unflushed == 0 && w.holders == 0);
        }
    }
}

/// P.volume.a-glidefs-detach-never-releases-a-volume-a-handoff-holds: in every reachable state, a name that is released (absent) or whose detach
/// was reported has no holder (no handoff clone of the cache that could still write) and no unflushed block; no create ran over a cache that
/// was still open; a purged volume keeps no stranded cache. A detach during a handoff is owed, never reported, until the holders are gone and
/// the flush gate is open.
pub proof fn thm_a_detach_never_releases_a_volume_a_handoff_holds(w: World)
    requires
        inv(w),
    ensures
        w.loc is Absent ==> w.holders == 0 && w.unflushed == 0,
        w.reported ==> w.loc is Absent && w.holders == 0 && w.unflushed == 0,
        !w.shadow,
        w.purged ==> !(w.loc is Stranded || w.loc is Closing || w.loc is Serving),
{
}

/// A create of a name and a purge of it never overlap: in every reachable state, a create that holds the name has no sweep running on it and a
/// name that is `Absent` has no create in flight, so a purge (which sweeps only an `Absent` name it then holds) cannot start under a create, and a
/// create cannot start under a sweep.
pub proof fn thm_a_create_and_a_purge_of_one_name_never_overlap(w: World)
    requires
        inv(w),
    ensures
        !(w.creating && w.sweeping),
        w.creating ==> w.loc is Closing,
        w.sweeping ==> w.loc is Closing,
        w.loc is Absent ==> !w.creating && !w.sweeping,
        // The admission of the other request while one holds the name is a refusal.
        (w.creating || w.sweeping) ==> entry_spec(Op::Purge, w.loc) == Act::Refuse && entry_spec(Op::Create, w.loc) == Act::Refuse,
{
}

/// Liveness partner of those refusals: a name held by a create or a sweep is released by that request's own end event, which is enabled and
/// lowers the closing rank to zero, so the refused purge or create is then admitted. Axiom (environment, named) FA-create-ends: a create or a
/// sweep that holds the name ends (its steps are bounded or fail), and its guard releases the name on every exit (panic and cancel included).
pub proof fn lemma_an_in_flight_create_or_sweep_ends(w: World)
    requires
        inv(w),
        w.creating || w.sweeping,
    ensures
        w.creating ==> enabled(w, WEvent::Created) && enabled(w, WEvent::CreateFailed),
        w.sweeping ==> enabled(w, WEvent::Swept) && enabled(w, WEvent::SweepCancelled),
        w.sweeping ==> step(w, WEvent::SweepCancelled).loc is Absent && !step(w, WEvent::SweepCancelled).purged,
        w.creating ==> closing_rank(step(w, WEvent::Created)) < closing_rank(w) && closing_rank(step(w, WEvent::CreateFailed)) < closing_rank(w),
        w.sweeping ==> closing_rank(step(w, WEvent::Swept)) < closing_rank(w),
        w.creating ==> step(w, WEvent::CreateFailed).loc is Absent,
        w.sweeping ==> step(w, WEvent::Swept).loc is Absent,
{
}

/// The wait of a name that is `Closing`: one while a teardown runs, zero otherwise.
pub open spec fn closing_rank(w: World) -> int {
    if w.loc is Closing { 1int } else { 0int }
}

/// Liveness partner of every refusal on a `Closing` name (`entry`'s `Refuse` of create, attach, detach and purge while a teardown runs): a
/// closing name leaves `Closing`. The teardown's `End` step is always enabled while closing and always moves the name to `Absent` (closed) or
/// `Stranded` (owed, cache kept), so the closing rank falls to zero; the refused create is then admitted (`Absent`), the refused purge is
/// admitted (`Absent`) or drops an unheld record (`Stranded`), and the refused detach reports (`Absent`) or resumes (`Stranded`), whose completion is
/// [`lemma_an_owed_detach_completes`]. Axiom (environment, named) FA-teardown-bounded: a running teardown takes its `End` step: its waits are
/// bounded (the cache-reference wait is `CACHE_REF_WAIT_POLLS` polls, the drain `MAX_DRAIN_ITERATIONS` passes), and it runs in a spawned task
/// that records its outcome whatever becomes of the request.
pub proof fn lemma_a_closing_name_leaves_closing(w: World, metadata_saved: bool)
    requires
        inv(w),
        w.loc is Closing,
        !w.creating && !w.sweeping,
    ensures
        enabled(w, WEvent::End { metadata_saved }),
        closing_rank(step(w, WEvent::End { metadata_saved })) < closing_rank(w),
        step(w, WEvent::End { metadata_saved }).loc is Absent || step(w, WEvent::End { metadata_saved }).loc is Stranded,
        entry_spec(Op::Create, Loc::Absent) == Act::Proceed,
        entry_spec(Op::Purge, Loc::Absent) == Act::Proceed,
        claim_action_spec(Op::Purge, Loc::Stranded, false) == Act::DropStrand,
        claim_action_spec(Op::Purge, Loc::Stranded, true) == Act::Refuse,
        entry_spec(Op::Detach, Loc::Absent) == Act::Done,
        entry_spec(Op::Detach, Loc::Stranded) == Act::Resume,
{
}

/// The retry of a stranded detach: the request, the drain pass when the gate is open, the close.
pub open spec fn resume(w: World) -> World {
    let w1 = step(w, WEvent::Begin { op: Op::Detach });
    let w2 = if w1.frozen { w1 } else { step(w1, WEvent::Flush) };
    step(w2, WEvent::End { metadata_saved: true })
}

/// The wait: what a stranded detach is still waiting for. Holders ranked by count, and a frozen gate with blocks owed.
pub open spec fn rank(w: World) -> int {
    w.holders as int + if w.frozen && w.unflushed > 0 { 1int } else { 0int }
}

/// Liveness partner of every refusal (`entry`'s `Refuse` and `Resume`, `teardown_end`'s `Stranded`, `drain_err`'s `Held`): a stranded detach
/// whose wait is over (no holder, the gate open or nothing owed) closes on its next retry and is reported.
pub proof fn lemma_an_owed_detach_completes(w: World)
    requires
        inv(w),
        w.loc is Stranded,
        rank(w) == 0,
    ensures
        resume(w).loc is Absent,
        resume(w).reported,
{
    let w1 = step(w, WEvent::Begin { op: Op::Detach });
    assert(w1.loc is Closing);
    if !w1.frozen {
        let w2 = step(w1, WEvent::Flush);
        assert(w2.unflushed == 0 && w2.holders == 0);
    } else {
        assert(w1.unflushed == 0);
    }
}

/// A retry that must still wait stays owed: it is not lost and not reported (the record persists for the next retry).
pub proof fn lemma_a_retry_that_waits_stays_owed(w: World)
    requires
        inv(w),
        w.loc is Stranded,
        rank(w) > 0,
    ensures
        resume(w).loc is Stranded,
        !resume(w).reported,
        rank(resume(w)) <= rank(w),
{
    let w1 = step(w, WEvent::Begin { op: Op::Detach });
    assert(w1.loc is Closing);
    if !w1.frozen {
        let w2 = step(w1, WEvent::Flush);
        assert(w2.unflushed == 0);
        assert(w2.holders > 0);
    }
}

/// The ranking, under FA-handoff-ends: the environment's events lower it (each clone that drops, the gate reopening), none of the detach's own
/// events raises it, so the rank reaches zero and the retry then completes ([`lemma_an_owed_detach_completes`]).
pub proof fn lemma_the_handoff_ending_lowers_the_wait(w: World)
    requires
        inv(w),
        w.loc is Stranded,
    ensures
        w.holders > 0 ==> rank(step(w, WEvent::Drop)) < rank(w),
        (w.frozen && w.unflushed > 0) ==> rank(step(w, WEvent::Unfreeze)) < rank(w),
{
}

} // verus!
