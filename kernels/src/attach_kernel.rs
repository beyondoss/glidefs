//! What becomes of an attach that does not reach its end, as one pure function proven with Verus, called verbatim by `glidefs`'s
//! `create_or_attach_volume` (`block/api.rs`): after `create_export` put an export in the map, the attach persists its definition
//! (`save_export`) and registers its block device (`register_device`). The attach's client can go away at any await point in between (the
//! request is cancelled, the process is killed and the guard runs, the connection drops); a failed step ends it the same way. Whatever the
//! end, [`attach_fate`] says whether the export stays or is unwound (`cleanup_failed_create`).
//!
//! * [`attach_fate`]: `Keep` only when the definition is saved and, for a transport that exists only as its device (ublk), the device is
//!   registered; anything short of that is `Unwind`.
//! * [`thm_an_interrupted_attach_leaves_no_export_without_a_device`]: whatever step the client went away at, the export that remains has its
//!   block device, or the attach was unwound and no export remains.
//!
//! * [`drop_fate`]: the same decision at the guard's drop, where a `register_device` may still be running (the join was cancelled): a
//!   registration in flight is not a registered device, so it never makes an export `Keep`.
//! * [`thm_a_registration_running_when_the_attach_is_dropped_leaves_no_export_without_a_device`]: the model with the registration as a step that
//!   can finish (or fail) after the client went away and after the spawned teardown: once the attach ended and its teardown ran, an export
//!   that needs its device and remains in the map has it.
//!
//! * [`unwind_purge`]: whether the unwind of a create that failed also deletes its head. Only a head this create's own create-only write made
//!   (never one it adopted, which may hold another attach's acknowledged data), and whose token the purge gate admitted:
//!   [`thm_an_unwind_deletes_only_a_head_its_create_wrote`]. [`lemma_an_unwind_of_a_head_its_create_wrote_deletes`] is its liveness partner; a
//!   holder the unwind cannot read is `Retry` (the head stays for the purge of the name), never a delete and never a drop.
//!
//! * [`attach_admit`]: one attach of a volume name at a time on a daemon (the router's `AttachHold`). Over two attaches of one name, in every
//!   interleaving with each other and with a detach, the unwind of one never removes the export the other installed
//!   ([`thm_an_unwind_removes_only_what_its_attach_installed`]). [`lemma_a_name_no_attach_holds_is_admitted`] is the liveness partner, under
//!   FA-attach-ends: an admitted attach ends (every wait of it is a request with a bound), and ending releases the name.
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red): `mut_unwind_keeps_manifest` (an unwind never deletes the store state),
//! `mut_unwind_deletes_adopted` (an unwind deletes a head its create adopted),
//! `mut_attach_answers_before_live` (success is answered before the head's `Creating -> Live` PUT is acknowledged),
//! `mut_attach_keeps_deviceless` (an export whose definition is saved
//! is kept whether or not its device is registered), `mut_drop_counts_inflight_registration` (a registration still running counts as registered
//! when the guard decides), `mut_keeps_owed_unwind` (an attach is kept over a head an earlier create still owes the delete of), `mut_attach_no_hold` (a second attach of a name is admitted while the first is in progress).

use vstd::prelude::*;

verus! {

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fate {
    /// The export stays: the attach is whole.
    Keep,
    /// The export is torn down (`cleanup_failed_create`): a retry creates it afresh.
    Unwind,
}

/// The attach's progress when it ended: what had been done to the export that `create_export` put in the map.
pub open spec fn fate_spec(needs_device: bool, registered: bool, saved: bool, live: bool) -> Fate {
    if saved && live && (!needs_device || registered) { Fate::Keep } else { Fate::Unwind }
}

#[cfg(not(any(feature = "mut_attach_keeps_deviceless", feature = "mut_attach_answers_before_live")))]
pub fn attach_fate(needs_device: bool, registered: bool, saved: bool, live: bool) -> (f: Fate)
    ensures
        f == fate_spec(needs_device, registered, saved, live),
{
    if saved && live && (!needs_device || registered) { Fate::Keep } else { Fate::Unwind }
}

/// Mutation: the device is not asked for.
#[cfg(all(feature = "mut_attach_keeps_deviceless", not(feature = "mut_attach_answers_before_live")))]
pub fn attach_fate(needs_device: bool, registered: bool, saved: bool, live: bool) -> (f: Fate)
    ensures
        f == fate_spec(needs_device, registered, saved, live),
{
    if saved { Fate::Keep } else { Fate::Unwind }
}

/// Mutation: success is answered before the head's `Creating -> Live` is acknowledged.
#[cfg(feature = "mut_attach_answers_before_live")]
pub fn attach_fate(needs_device: bool, registered: bool, saved: bool, live: bool) -> (f: Fate)
    ensures
        f == fate_spec(needs_device, registered, saved, live),
{
    if saved && (!needs_device || registered) { Fate::Keep } else { Fate::Unwind }
}

/// What the unwind knows of a fact it needs: yes, no, or it could not read it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Know {
    Yes,
    No,
    Unknown,
}

/// What the unwind of a failed attach does with the store state the attach wrote.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Purge {
    /// Delete it (`purge_s3_state`).
    Delete,
    /// It is not this attach's to delete (a definition names the volume, or a newer token owns it): leave it.
    Keep,
    /// A fact could not be read: leave the manifest; the purge of the name (`purge_absent_export`) decides again.
    Retry,
}

/// `wrote`: this create's own create-only write made the head (`head::Wrote`). `admitted`: the purge gate (`lifecycle_gate`, the caller's token
/// against the store's, and the manifest still this attempt's) admitted the purge.
#[cfg(not(feature = "mut_unwind_deletes_adopted"))]
pub open spec fn unwind_purge_spec(wrote: bool, admitted: Know) -> Purge {
    if !wrote || admitted == Know::No {
        Purge::Keep
    } else if admitted == Know::Yes {
        Purge::Delete
    } else {
        Purge::Retry
    }
}

/// Mutation: who wrote the head is not asked.
#[cfg(feature = "mut_unwind_deletes_adopted")]
pub open spec fn unwind_purge_spec(wrote: bool, admitted: Know) -> Purge {
    if admitted == Know::No {
        Purge::Keep
    } else if admitted == Know::Yes {
        Purge::Delete
    } else {
        Purge::Retry
    }
}

#[cfg(not(any(feature = "mut_unwind_keeps_manifest", feature = "mut_unwind_deletes_adopted")))]
#[allow(clippy::match_like_matches_macro)] // verus! exec code: keep the match form Verus verifies
pub fn unwind_purge(wrote: bool, admitted: Know) -> (p: Purge)
    ensures
        p == unwind_purge_spec(wrote, admitted),
{
    if !wrote {
        return Purge::Keep;
    }
    match admitted {
        Know::No => Purge::Keep,
        Know::Yes => Purge::Delete,
        Know::Unknown => Purge::Retry,
    }
}

/// Mutation: the unwind never deletes what the attach wrote.
#[cfg(feature = "mut_unwind_keeps_manifest")]
pub fn unwind_purge(wrote: bool, admitted: Know) -> (p: Purge)
    ensures
        p == unwind_purge_spec(wrote, admitted),
{
    match admitted {
        Know::Unknown => if wrote { Purge::Retry } else { Purge::Keep },
        _ => Purge::Keep,
    }
}

/// Mutation: who wrote the head is not asked.
#[cfg(all(feature = "mut_unwind_deletes_adopted", not(feature = "mut_unwind_keeps_manifest")))]
pub fn unwind_purge(wrote: bool, admitted: Know) -> (p: Purge)
    ensures
        p == unwind_purge_spec(wrote, admitted),
{
    match admitted {
        Know::No => Purge::Keep,
        Know::Yes => Purge::Delete,
        Know::Unknown => Purge::Retry,
    }
}

/// P.volume.a-failed-attach-deletes-only-what-it-made: a delete is decided only for a head this create's own write made, whose token the gate
/// admitted; an adopted head is kept whatever the gate says, and a holder that cannot be read never deletes.
pub proof fn thm_an_unwind_deletes_only_a_head_its_create_wrote(wrote: bool, admitted: Know)
    ensures
        unwind_purge_spec(wrote, admitted) == Purge::Delete ==> (wrote && admitted == Know::Yes),
        !wrote ==> unwind_purge_spec(wrote, admitted) == Purge::Keep,
        admitted == Know::Unknown ==> unwind_purge_spec(wrote, admitted) != Purge::Delete,
{
}

/// What one decision leaves of the number of undecided unwinds (`pending`): a `Delete` or a `Keep` settles it, a `Retry` leaves it.
pub open spec fn pending_after(pending: nat, p: Purge) -> nat {
    match p {
        Purge::Retry => pending,
        _ => if pending > 0 { (pending - 1) as nat } else { 0 },
    }
}

/// Liveness partner, a ranking under FA-unsaved-purge (instd sends the purge of a failed create's name until it is answered, and every store read and
/// delete eventually answers): once the purge reads a holder it could not read, the verdict is `Delete` or `Keep`, never `Retry`, and each such
/// decision lowers the number of undecided unwinds (`pending`), so under the axiom every unwind is decided. A head its create wrote and the gate
/// admits is deleted; an unreadable holder of one is retried.
pub proof fn lemma_an_unwind_of_a_head_its_create_wrote_deletes(wrote: bool, admitted: Know, pending: nat)
    requires
        pending > 0,
    ensures
        unwind_purge_spec(true, Know::Yes) == Purge::Delete,
        unwind_purge_spec(true, Know::Unknown) == Purge::Retry,
        admitted != Know::Unknown ==> unwind_purge_spec(wrote, admitted) != Purge::Retry,
        admitted != Know::Unknown ==> pending_after(pending, unwind_purge_spec(wrote, admitted)) < pending,
{
}

// ---- An unwind an earlier create of the name still owes ----

/// Whether an attach may be kept while an earlier failed create of its name owes its unwind. The replay deletes the head that still carries that
/// create's writer nonce, and its journal entry may outlive its removal, so the attach is kept only once the head carries another (`head_taken`).
pub open spec fn may_keep_spec(owes_unwind: bool, head_taken: bool) -> bool {
    !owes_unwind || head_taken
}

#[cfg(not(feature = "mut_keeps_owed_unwind"))]
pub fn may_keep(owes_unwind: bool, head_taken: bool) -> (k: bool)
    ensures
        k == may_keep_spec(owes_unwind, head_taken),
{
    !owes_unwind || head_taken
}

/// Mutation: what an earlier create owes is not asked.
#[cfg(feature = "mut_keeps_owed_unwind")]
pub fn may_keep(owes_unwind: bool, head_taken: bool) -> (k: bool)
    ensures
        k == may_keep_spec(owes_unwind, head_taken),
{
    true
}

/// P.volume.a-late-cleanup-never-touches-anothers-volume: an attach kept while an unwind is owed has taken the head over.
pub proof fn thm_a_kept_attach_took_an_owed_head_over(owes_unwind: bool, head_taken: bool)
    ensures
        may_keep_spec(owes_unwind, head_taken) && owes_unwind ==> head_taken,
{
}

/// Liveness partner: an attach that owes nothing is kept as it is, and one that took the head over is kept (under FA-store, the head write
/// that takes it over is eventually accepted on a retry).
pub proof fn lemma_an_attach_that_owes_nothing_or_took_the_head_is_kept(owes_unwind: bool, head_taken: bool)
    ensures
        !owes_unwind || head_taken ==> may_keep_spec(owes_unwind, head_taken),
{
}

// ---- The model the kernel is proven against: the handler's real event sequence ----

/// The attach of one volume, from `create_export` on. `over` is set when the handler ended (`Finish`) or the client went away
/// (`ClientGone`); after it no step of the dropped future runs. `pending` is the unwind `AttachGuard::drop` spawned and has not run yet.
pub struct Attach {
    /// An entry for the volume is in the router's map.
    pub in_map: bool,
    /// Its block device is registered.
    pub registered: bool,
    /// Its definition (`export.json`) is saved.
    pub saved: bool,
    /// Its head is `Live` (the `Creating -> Live` PUT acknowledged), or the create needed none.
    pub live: bool,
    pub over: bool,
    pub pending: bool,
}

pub enum AEvent {
    /// `create_export` put the export in the map.
    Create,
    /// `save_export` completed (an await point of the `tokio::join!`).
    Save,
    /// `register_device` completed (the other arm of the join; either order).
    Register,
    /// The head's `Creating -> Live` PUT was acknowledged (the third arm of the join; any order), or the create needed none.
    GoLive,
    /// The handler reached its end: it asks the kernel and, on `Unwind`, tears the export down before it answers.
    Finish,
    /// The client went away at this await point (the future is dropped): the guard asks the kernel and, on `Unwind`, spawns the teardown.
    ClientGone,
    /// The spawned teardown ran (`cleanup_failed_create`).
    Cleanup,
}

pub open spec fn enabled(a: Attach, e: AEvent) -> bool {
    match e {
        AEvent::Create => !a.in_map && !a.over,
        AEvent::Save | AEvent::Register | AEvent::GoLive | AEvent::Finish | AEvent::ClientGone => a.in_map && !a.over,
        AEvent::Cleanup => a.pending,
    }
}

pub open spec fn astep(needs_device: bool, a: Attach, e: AEvent) -> Attach {
    let fate = fate_spec(needs_device, a.registered, a.saved, a.live);
    match e {
        AEvent::Create => Attach { in_map: true, ..a },
        AEvent::Save => Attach { saved: true, ..a },
        AEvent::Register => Attach { registered: true, ..a },
        AEvent::GoLive => Attach { live: true, ..a },
        AEvent::Finish => match fate {
            Fate::Keep => Attach { over: true, ..a },
            Fate::Unwind => Attach { in_map: false, registered: false, live: false, over: true, ..a },
        },
        AEvent::ClientGone => match fate {
            Fate::Keep => Attach { over: true, ..a },
            Fate::Unwind => Attach { over: true, pending: true, ..a },
        },
        AEvent::Cleanup => Attach { in_map: false, registered: false, live: false, pending: false, ..a },
    }
}

pub open spec fn start() -> Attach {
    Attach { in_map: false, registered: false, saved: false, live: false, over: false, pending: false }
}

/// The invariant over every reachable state: a device is registered only on an export in the map; an unwind in flight belongs to an ended
/// attach; and once an attach ended with no unwind pending, an export that remains is saved and, if it needs its device, has it.
pub open spec fn inv(needs_device: bool, a: Attach) -> bool {
    &&& a.registered ==> a.in_map
    &&& a.live ==> a.in_map
    &&& a.pending ==> a.over
    &&& (a.over && !a.pending && a.in_map) ==> (a.saved && a.live && (!needs_device || a.registered))
}

pub proof fn lemma_the_start_is_in_the_invariant(needs_device: bool)
    ensures
        inv(needs_device, start()),
{
}

pub proof fn lemma_every_event_keeps_the_invariant(needs_device: bool, a: Attach, e: AEvent)
    requires
        inv(needs_device, a),
        enabled(a, e),
    ensures
        inv(needs_device, astep(needs_device, a, e)),
{
}

/// P.volume.an-interrupted-attach-leaves-no-export-without-a-device: a volume attach whose client goes away leaves no export without a block
/// device. Over every reachable state (the invariant holds from the start through every interleaving of `Save`, `Register`, `ClientGone` at
/// any await point, `Finish` and the spawned `Cleanup`): once the attach has ended and its unwind (if any) has run, an export that needs its
/// device and remains in the map has it registered. And an unwind in flight can always run (`Cleanup` is enabled), after which none remains.
pub proof fn thm_an_interrupted_attach_leaves_no_export_without_a_device(needs_device: bool, a: Attach)
    requires
        inv(needs_device, a),
        a.over,
        !a.pending,
    ensures
        a.in_map && needs_device ==> a.registered,
{
}

/// P.volume.an-attach-answers-success-only-for-a-live-head: an attach that ended with no unwind pending leaves an export in the map only if its
/// head's `Creating -> Live` PUT was acknowledged (and its definition saved): the answer 201 is never given on a head still `Creating`, whatever
/// order the join's three arms (`save`, `register`, `live`) finished in and wherever the client went away.
pub proof fn thm_a_kept_export_is_saved_and_live(needs_device: bool, a: Attach)
    requires
        inv(needs_device, a),
        a.over,
        !a.pending,
    ensures
        a.in_map ==> (a.saved && a.live),
{
}

/// Liveness partner: once the definition is saved, the device registered (if needed) and the head acknowledged live, the kernel says `Keep`.
pub proof fn lemma_a_whole_attach_is_kept(needs_device: bool, a: Attach)
    requires
        a.saved,
        a.live,
        !needs_device || a.registered,
    ensures
        fate_spec(needs_device, a.registered, a.saved, a.live) == Fate::Keep,
{
}

pub proof fn thm_a_pending_unwind_always_runs(needs_device: bool, a: Attach)
    requires
        inv(needs_device, a),
        a.pending,
    ensures
        enabled(a, AEvent::Cleanup),
        !astep(needs_device, a, AEvent::Cleanup).in_map,
        !astep(needs_device, a, AEvent::Cleanup).pending,
{
}


// ---- One attach of a name at a time ----

/// What a request to attach a name is told.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Admit {
    /// It takes the name's hold and runs.
    Admit,
    /// Another attach of the name is in progress: answered `retry_later`, nothing read or written.
    Retry,
}

#[cfg(not(feature = "mut_attach_no_hold"))]
pub open spec fn admit_spec(held: bool) -> Admit {
    if held { Admit::Retry } else { Admit::Admit }
}

/// Mutation: there is no hold.
#[cfg(feature = "mut_attach_no_hold")]
pub open spec fn admit_spec(held: bool) -> Admit {
    Admit::Admit
}

#[cfg(not(feature = "mut_attach_no_hold"))]
pub fn attach_admit(held: bool) -> (a: Admit)
    ensures
        a == admit_spec(held),
{
    if held { Admit::Retry } else { Admit::Admit }
}

#[cfg(feature = "mut_attach_no_hold")]
pub fn attach_admit(held: bool) -> (a: Admit)
    ensures
        a == admit_spec(held),
{
    Admit::Admit
}

/// Two attaches of one name (`false` and `true` say which) and the export map's entry for it. `installed_by` is who installed the export there
/// now; `missed` is an attach that found no export when it looked, so it is on the create path, the only one that unwinds.
pub struct Name {
    pub holds_a: bool,
    pub holds_b: bool,
    pub missed_a: bool,
    pub missed_b: bool,
    pub installed_by: Option<bool>,
}

pub enum NEvent {
    /// A request takes the name (if admitted) and, in the same step, looks it up.
    Arrive { b: bool },
    /// Its create installs the export; a create that finds one installs nothing.
    Install { b: bool },
    /// It failed and unwinds: the export under the name is removed, and the hold released.
    Unwind { b: bool },
    /// It ended without unwinding.
    End { b: bool },
    /// A removal of the export: a `DELETE` (which takes the hold in the code) or an attach closing a superseded export under its own. It
    /// installs nothing, so the model lets it happen at any time, more than the code can.
    Detach,
}

pub open spec fn holds(n: Name, b: bool) -> bool {
    if b { n.holds_b } else { n.holds_a }
}

pub open spec fn missed(n: Name, b: bool) -> bool {
    if b { n.missed_b } else { n.missed_a }
}

pub open spec fn set(n: Name, b: bool, h: bool, m: bool) -> Name {
    if b { Name { holds_b: h, missed_b: m, ..n } } else { Name { holds_a: h, missed_a: m, ..n } }
}

pub open spec fn nenabled(n: Name, e: NEvent) -> bool {
    match e {
        NEvent::Arrive { b } => !holds(n, b) && admit_spec(holds(n, !b)) == Admit::Admit,
        NEvent::Install { b } | NEvent::Unwind { b } => holds(n, b) && missed(n, b),
        NEvent::End { b } => holds(n, b),
        NEvent::Detach => true,
    }
}

pub open spec fn nstep(n: Name, e: NEvent) -> Name {
    match e {
        NEvent::Arrive { b } => set(n, b, true, n.installed_by is None),
        NEvent::Install { b } => if n.installed_by is None { Name { installed_by: Some(b), ..n } } else { n },
        NEvent::Unwind { b } => Name { installed_by: None, ..set(n, b, false, false) },
        NEvent::End { b } => set(n, b, false, false),
        NEvent::Detach => Name { installed_by: None, ..n },
    }
}

pub open spec fn nstart() -> Name {
    Name { holds_a: false, holds_b: false, missed_a: false, missed_b: false, installed_by: None }
}

/// At most one attach holds the name, and while one that missed holds it, the export there is its own or none.
pub open spec fn ninv(n: Name) -> bool {
    &&& !(n.holds_a && n.holds_b)
    &&& (n.holds_a && n.missed_a) ==> n.installed_by != Some(true)
    &&& (n.holds_b && n.missed_b) ==> n.installed_by != Some(false)
}

pub proof fn lemma_the_start_is_in_the_name_invariant()
    ensures
        ninv(nstart()),
{
}

pub proof fn lemma_every_name_event_keeps_the_invariant(n: Name, e: NEvent)
    requires
        ninv(n),
        nenabled(n, e),
    ensures
        ninv(nstep(n, e)),
{
}

/// P.volume.a-failed-attach-removes-only-the-export-it-installed: in every reachable state, an unwind that can run finds under the name the export
/// its own attach installed, or none; never the one another attach installed.
pub proof fn thm_an_unwind_removes_only_what_its_attach_installed(n: Name, b: bool)
    requires
        ninv(n),
        nenabled(n, NEvent::Unwind { b }),
    ensures
        n.installed_by != Some(!b),
{
}

/// Liveness partner of the refusal: a name no attach holds is admitted, and every way an attach ends (FA-attach-ends) leaves it unheld.
pub proof fn lemma_a_name_no_attach_holds_is_admitted(n: Name, b: bool, c: bool)
    requires
        ninv(n),
        nenabled(n, NEvent::End { b }),
    ensures
        admit_spec(false) == Admit::Admit,
        nenabled(nstep(n, NEvent::End { b }), NEvent::Arrive { b: c }),
        nenabled(n, NEvent::Unwind { b }) ==> nenabled(nstep(n, NEvent::Unwind { b }), NEvent::Arrive { b: c }),
{
}

// ---- A registration still running when the attach is dropped ----

/// What the guard's drop decides: the export's fate from what the attach had completed. `registering` (a `register_device` is in flight, its
/// future dropped with the attach) is not part of it: a registration that has not completed is no device, and it may still fail.
#[cfg(not(feature = "mut_drop_counts_inflight_registration"))]
pub open spec fn drop_fate_spec(needs_device: bool, registered: bool, saved: bool, live: bool, registering: bool) -> Fate {
    fate_spec(needs_device, registered, saved, live)
}

/// Mutation: a registration still running counts as registered.
#[cfg(feature = "mut_drop_counts_inflight_registration")]
pub open spec fn drop_fate_spec(needs_device: bool, registered: bool, saved: bool, live: bool, registering: bool) -> Fate {
    fate_spec(needs_device, registered || registering, saved, live)
}

#[cfg(not(feature = "mut_drop_counts_inflight_registration"))]
#[allow(unused_variables)]
pub fn drop_fate(needs_device: bool, registered: bool, saved: bool, live: bool, registering: bool) -> (f: Fate)
    ensures
        f == drop_fate_spec(needs_device, registered, saved, live, registering),
{
    attach_fate(needs_device, registered, saved, live)
}

#[cfg(feature = "mut_drop_counts_inflight_registration")]
pub fn drop_fate(needs_device: bool, registered: bool, saved: bool, live: bool, registering: bool) -> (f: Fate)
    ensures
        f == drop_fate_spec(needs_device, registered, saved, live, registering),
{
    if saved && live && (!needs_device || registered || registering) { Fate::Keep } else { Fate::Unwind }
}

/// The attach with its registration as a step of its own. `registered` is the guard's flag (set when the join returns with the registration
/// done); `device` is the kernel device existing now. A registration still in flight (`registering`) when the client goes away is not
/// cancelled with the future: it finishes or fails later (`LateRegisterDone`), before or after the spawned teardown.
pub struct RAttach {
    pub in_map: bool,
    pub registering: bool,
    pub registered: bool,
    pub device: bool,
    pub saved: bool,
    pub live: bool,
    pub over: bool,
    pub pending: bool,
}

pub enum REvent {
    Create,
    Save,
    /// The head's `Creating -> Live` PUT was acknowledged (or the create needed none).
    GoLive,
    /// `register_device` started (the join's other arm).
    StartRegister,
    /// The registration finished while the handler still ran: on success the device exists and the guard's flag is set.
    RegisterDone { ok: bool },
    /// The handler reached its end after its registration returned: `Unwind` tears the export and its device down before it answers.
    Finish,
    /// The client went away (the future is dropped, a registration possibly still running): the guard asks [`drop_fate`].
    ClientGone,
    /// The spawned teardown ran: it removes the export and the device that exists now.
    Cleanup,
    /// A registration still running when the client went away finished (`ok`) or failed, after the guard decided.
    LateRegisterDone { ok: bool },
}

pub open spec fn renabled(a: RAttach, e: REvent) -> bool {
    match e {
        REvent::Create => !a.in_map && !a.over,
        REvent::Save | REvent::GoLive => a.in_map && !a.over,
        REvent::StartRegister => a.in_map && !a.over && !a.registering && !a.registered,
        REvent::RegisterDone { .. } => a.registering && !a.over,
        REvent::Finish => a.in_map && !a.over && !a.registering,
        REvent::ClientGone => a.in_map && !a.over,
        REvent::Cleanup => a.pending,
        REvent::LateRegisterDone { .. } => a.registering && a.over,
    }
}

pub open spec fn rstep(needs_device: bool, a: RAttach, e: REvent) -> RAttach {
    let fate = drop_fate_spec(needs_device, a.registered, a.saved, a.live, a.registering);
    match e {
        REvent::Create => RAttach { in_map: true, ..a },
        REvent::Save => RAttach { saved: true, ..a },
        REvent::GoLive => RAttach { live: true, ..a },
        REvent::StartRegister => RAttach { registering: true, ..a },
        REvent::RegisterDone { ok } => RAttach {
            registering: false,
            registered: ok || a.registered,
            device: ok || a.device,
            ..a
        },
        REvent::Finish => match fate {
            Fate::Keep => RAttach { over: true, ..a },
            Fate::Unwind => RAttach { in_map: false, registered: false, device: false, live: false, over: true, ..a },
        },
        REvent::ClientGone => match fate {
            Fate::Keep => RAttach { over: true, ..a },
            Fate::Unwind => RAttach { over: true, pending: true, ..a },
        },
        REvent::Cleanup => RAttach { in_map: false, registered: false, device: false, live: false, pending: false, ..a },
        REvent::LateRegisterDone { ok } => RAttach { registering: false, device: ok || a.device, ..a },
    }
}

pub open spec fn rstart() -> RAttach {
    RAttach { in_map: false, registering: false, registered: false, device: false, saved: false, live: false, over: false, pending: false }
}

/// The invariant over every reachable state: the guard's flag means a device exists and no registration is running; an unwind in flight belongs
/// to an ended attach; a registration running in a live attach is on an export in the map; and once an attach ended with no unwind pending, an
/// export that remains is saved and, if it needs its device, was registered by the time the guard decided.
pub open spec fn rinv(needs_device: bool, a: RAttach) -> bool {
    &&& a.registered ==> (a.device && !a.registering)
    &&& a.pending ==> a.over
    &&& a.live ==> a.in_map
    &&& (a.registering && !a.over) ==> a.in_map
    &&& (a.over && !a.pending && a.in_map) ==> (a.saved && a.live && (!needs_device || a.registered))
}

pub proof fn lemma_the_start_is_in_the_registration_invariant(needs_device: bool)
    ensures
        rinv(needs_device, rstart()),
{
}

pub proof fn lemma_every_registration_event_keeps_the_invariant(needs_device: bool, a: RAttach, e: REvent)
    requires
        rinv(needs_device, a),
        renabled(a, e),
    ensures
        rinv(needs_device, rstep(needs_device, a, e)),
{
}

/// P.volume.a-device-registration-still-running-when-its-attach-is-dropped-leaves-no-export-without-a-block-device: over every reachable state
/// (every interleaving of the attach's steps, the client going away at any await point, a registration still running at that moment finishing or
/// failing before or after the spawned teardown, and the teardown), once the attach has ended and its teardown has run, an export that needs
/// its block device and remains in the map has it.
pub proof fn thm_a_registration_running_when_the_attach_is_dropped_leaves_no_export_without_a_device(needs_device: bool, a: RAttach)
    requires
        rinv(needs_device, a),
        a.over,
        !a.pending,
    ensures
        (a.in_map && needs_device) ==> a.device,
{
}

/// A registration still running at the drop always finishes the attach's account (`LateRegisterDone` is enabled), and a teardown in flight
/// always runs.
pub proof fn thm_a_late_registration_and_a_pending_teardown_always_run(needs_device: bool, a: RAttach)
    requires
        rinv(needs_device, a),
    ensures
        (a.registering && a.over) ==> renabled(a, REvent::LateRegisterDone { ok: true }) && renabled(a, REvent::LateRegisterDone { ok: false }),
        a.pending ==> renabled(a, REvent::Cleanup),
{
}

} // verus!
