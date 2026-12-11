//! Who deletes an object a failed operation may have written, as decisions proven with Verus and called verbatim by `glidefs`
//! (`ExportRouter::rollback_fork_child`, `ContentStore::release_marker`).
//!
//! A manifest is a GC root: one that stays pins every pack it names for ever. A pending-publish marker (`{pack}.pack.{token}.mk`) blocks the
//! collector from its pack while its volume holds the same token. So an object whose writer failed must be deleted by the failed operation
//! itself, or the failure must say loudly that it could not.
//!
//! * [`child_rollback`]: the manifest a fork PUT under the new name. The fork fails after the PUT (the source changed at the recheck, the
//!   PUT's response was lost) and must remove the child, but a create-only PUT that did not land leaves another writer's volume at the
//!   name (a parked volume with no definition is somebody's, never overwritten). The decision is from a re-read of the name against the
//!   bytes the fork sent: [`thm_a_rollback_deletes_only_what_the_fork_wrote`] (a `Delete` is only ever of the bytes sent),
//!   [`thm_a_rollback_never_forgives_an_unread_child`] (a read that failed is `Report`, never a silent `Keep`); liveness partner
//!   [`thm_a_child_the_fork_wrote_is_deleted`] (the bytes sent are deleted), and [`lemma_a_rollback_ends`] (after the delete the name reads
//!   `Absent`, which is `Keep`: the rollback is idempotent and a retry finishes it).
//! * [`marker_fate`]: a marker whose delete failed is owed, not forgotten: it is released from the writer's list only when the store
//!   confirmed it gone ([`thm_a_marker_is_released_only_when_gone`], liveness [`thm_a_marker_that_is_gone_is_released`]).
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red): `mut_rollback_deletes_other` (deletes a name another writer
//! holds), `mut_rollback_keeps_sent` (the leak), `mut_rollback_forgives_unread` (a failed read is a quiet `Keep`),
//! `mut_marker_forgets_failed` (a failed delete drops the marker), `mut_owed_forgets_failed` (a failed cleanup leaves the books),
//! `mut_owed_sweeps_live` (the pass attempts a live name), `mut_orphan_purge_skips_pool` (a purge of a name with no definition does not
//! look for the manifest a failed create left).
//! * [`owed_attempts`] and [`owed_fate`]: a cleanup of a failed create or delete that could not finish after the store's retries (a 503 SlowDown
//!   that outlasts them) is an obligation, kept until a later pass finishes it. The pass attempts an entry only when the name is not live in
//!   this process (a live export is its owner's: [`thm_a_live_name_is_never_swept`], a sweep of a re-attached volume would purge it), and an
//!   entry leaves the books only when its cleanup finished or the name is live ([`thm_an_owed_entry_is_retired_only_when_settled`]); liveness
//!   [`thm_a_failed_cleanup_is_tried_again`] and [`thm_a_settled_cleanup_is_retired`] (a name that is not live is attempted each pass, and a
//!   failure keeps the entry for the next).
//! * [`orphan_purge`]: a purge of a name with no definition reads the pool a blank create uses (the name): [`thm_a_purge_never_forgives_an_unread_pool`],
//!   liveness [`thm_a_manifest_with_no_definition_is_swept`].

use vstd::prelude::*;

verus! {

/// What a re-read of the child's name showed, against the bytes the fork sent.
#[derive(PartialEq, Eq, Clone, Copy, Debug)]
pub enum ChildRead {
    /// The store holds exactly the bytes the fork sent: the fork's PUT landed (whatever its response said).
    Sent,
    /// The store answered: nothing at the name.
    Absent,
    /// The store holds other bytes: another writer's volume.
    Other,
    /// The read failed: nothing is known.
    Failed,
}

#[derive(PartialEq, Eq, Clone, Copy, Debug)]
pub enum Rollback {
    /// The child is the fork's: delete it.
    Delete,
    /// Nothing of the fork's is at the name.
    Keep,
    /// An object of the fork's may remain and cannot be told: the failure is reported with this named, never swallowed.
    Report,
}

#[cfg(not(any(feature = "mut_rollback_deletes_other", feature = "mut_rollback_keeps_sent", feature = "mut_rollback_forgives_unread")))]
pub open spec fn rollback_spec(r: ChildRead) -> Rollback {
    match r {
        ChildRead::Sent => Rollback::Delete,
        ChildRead::Absent => Rollback::Keep,
        ChildRead::Other => Rollback::Keep,
        ChildRead::Failed => Rollback::Report,
    }
}

/// Mutations: another writer's bytes are deleted; the fork's own bytes are kept; a failed read is a quiet keep.
#[cfg(any(feature = "mut_rollback_deletes_other", feature = "mut_rollback_keeps_sent", feature = "mut_rollback_forgives_unread"))]
pub open spec fn rollback_spec(r: ChildRead) -> Rollback {
    match r {
        ChildRead::Sent => if cfg!(feature = "mut_rollback_keeps_sent") { Rollback::Keep } else { Rollback::Delete },
        ChildRead::Absent => Rollback::Keep,
        ChildRead::Other => if cfg!(feature = "mut_rollback_deletes_other") { Rollback::Delete } else { Rollback::Keep },
        ChildRead::Failed => if cfg!(feature = "mut_rollback_forgives_unread") { Rollback::Keep } else { Rollback::Report },
    }
}

/// What a failed fork does with the manifest it PUT under the child's name.
pub fn child_rollback(r: ChildRead) -> (out: Rollback)
    ensures
        out == rollback_spec(r),
{
    match r {
        ChildRead::Sent => {
            if cfg!(feature = "mut_rollback_keeps_sent") { Rollback::Keep } else { Rollback::Delete }
        },
        ChildRead::Absent => Rollback::Keep,
        ChildRead::Other => {
            if cfg!(feature = "mut_rollback_deletes_other") { Rollback::Delete } else { Rollback::Keep }
        },
        ChildRead::Failed => {
            if cfg!(feature = "mut_rollback_forgives_unread") { Rollback::Keep } else { Rollback::Report }
        },
    }
}

/// A rollback deletes only bytes the fork itself sent: never a volume another writer holds at the name.
pub proof fn thm_a_rollback_deletes_only_what_the_fork_wrote(r: ChildRead)
    ensures
        rollback_spec(r) == Rollback::Delete ==> r == ChildRead::Sent,
{
}

/// A child that could not be read is reported, never forgiven.
pub proof fn thm_a_rollback_never_forgives_an_unread_child(r: ChildRead)
    ensures
        r == ChildRead::Failed ==> rollback_spec(r) == Rollback::Report,
{
}

/// Liveness partner: the bytes the fork sent are deleted, so a failed fork leaves no manifest to pin its packs.
pub proof fn thm_a_child_the_fork_wrote_is_deleted(r: ChildRead)
    ensures
        r == ChildRead::Sent ==> rollback_spec(r) == Rollback::Delete,
{
}

/// The rollback ends: once the child is deleted the name reads `Absent`, and `Absent` asks for nothing, so a retry of a rollback that
/// was cut short does the remaining delete and then stops. A name another writer holds (`Other`) also asks for nothing.
pub proof fn lemma_a_rollback_ends(r: ChildRead)
    ensures
        r == ChildRead::Absent || r == ChildRead::Other ==> rollback_spec(r) == Rollback::Keep,
{
}

/// What the store answered to the delete of a marker.
#[derive(PartialEq, Eq, Clone, Copy, Debug)]
pub enum MarkerDelete {
    /// Deleted, or the store says there is no such object.
    Gone,
    /// The delete failed: the marker may still stand.
    Failed,
}

#[derive(PartialEq, Eq, Clone, Copy, Debug)]
pub enum MarkerFate {
    /// The marker is gone: the writer forgets it.
    Released,
    /// The marker may stand: the writer keeps it and deletes it again.
    Owed,
}

#[cfg(not(feature = "mut_marker_forgets_failed"))]
pub open spec fn marker_spec(d: MarkerDelete) -> MarkerFate {
    match d {
        MarkerDelete::Gone => MarkerFate::Released,
        MarkerDelete::Failed => MarkerFate::Owed,
    }
}

/// Mutation (today's `let _ = delete(marker)`): a failed delete is forgotten, and the marker pins its pack while the volume lives.
#[cfg(feature = "mut_marker_forgets_failed")]
pub open spec fn marker_spec(d: MarkerDelete) -> MarkerFate {
    MarkerFate::Released
}

/// What a writer does with a marker after it tried to delete it.
pub fn marker_fate(d: MarkerDelete) -> (out: MarkerFate)
    ensures
        out == marker_spec(d),
{
    if cfg!(feature = "mut_marker_forgets_failed") {
        return MarkerFate::Released;
    }
    match d {
        MarkerDelete::Gone => MarkerFate::Released,
        MarkerDelete::Failed => MarkerFate::Owed,
    }
}

/// A marker leaves the writer's list only when the store confirmed it gone.
pub proof fn thm_a_marker_is_released_only_when_gone(d: MarkerDelete)
    ensures
        marker_spec(d) == MarkerFate::Released ==> d == MarkerDelete::Gone,
{
}

/// Liveness partner: a marker the store confirmed gone is released, so an owed marker's list drains once deletes succeed.
pub proof fn thm_a_marker_that_is_gone_is_released(d: MarkerDelete)
    ensures
        d == MarkerDelete::Gone ==> marker_spec(d) == MarkerFate::Released,
{
}

/// What one pass of the owed-cleanup sweep found for an entry.
#[derive(PartialEq, Eq, Clone, Copy, Debug)]
pub enum Owed {
    /// The name is live in this process: not attempted, its owner decides.
    Live,
    /// The cleanup finished (or there was nothing left to delete).
    Settled,
    /// The cleanup failed again: the store still owes the delete.
    Failed,
}

#[derive(PartialEq, Eq, Clone, Copy, Debug)]
pub enum OwedFate {
    /// The entry leaves the books (and its durable record).
    Retire,
    /// The entry stays, and the next pass attempts it again.
    Keep,
}

#[cfg(not(feature = "mut_owed_forgets_failed"))]
pub open spec fn owed_spec(o: Owed) -> OwedFate {
    match o {
        Owed::Live => OwedFate::Retire,
        Owed::Settled => OwedFate::Retire,
        Owed::Failed => OwedFate::Keep,
    }
}

/// Mutation (today's "the purge of the name deletes it": nobody does): a cleanup that failed is dropped from the books.
#[cfg(feature = "mut_owed_forgets_failed")]
pub open spec fn owed_spec(o: Owed) -> OwedFate {
    OwedFate::Retire
}

/// What a pass does with an entry after it attempted it (or skipped it as live).
pub fn owed_fate(o: Owed) -> (out: OwedFate)
    ensures
        out == owed_spec(o),
{
    if cfg!(feature = "mut_owed_forgets_failed") {
        return OwedFate::Retire;
    }
    match o {
        Owed::Live => OwedFate::Retire,
        Owed::Settled => OwedFate::Retire,
        Owed::Failed => OwedFate::Keep,
    }
}

#[cfg(not(feature = "mut_owed_sweeps_live"))]
pub open spec fn attempts_spec(live: bool) -> bool {
    !live
}

/// Mutation: the pass attempts a name that is live too (a purge of a re-attached volume).
#[cfg(feature = "mut_owed_sweeps_live")]
pub open spec fn attempts_spec(live: bool) -> bool {
    true
}

/// Does the pass attempt the cleanup of this name? Only when no export of the name is live in this process.
pub fn owed_attempts(live: bool) -> (out: bool)
    ensures
        out == attempts_spec(live),
{
    if cfg!(feature = "mut_owed_sweeps_live") {
        return true;
    }
    !live
}

/// A live name is never attempted: its owner (the attach that holds it) decides its store state.
pub proof fn thm_a_live_name_is_never_swept(live: bool)
    ensures
        live ==> !attempts_spec(live),
{
}

/// An entry leaves the books only when its cleanup finished or the name is live.
pub proof fn thm_an_owed_entry_is_retired_only_when_settled(o: Owed)
    ensures
        owed_spec(o) == OwedFate::Retire ==> o != Owed::Failed,
{
}

/// Liveness partner: a name that is not live is attempted every pass, so an entry is retried until the store accepts the delete.
pub proof fn thm_a_failed_cleanup_is_tried_again(live: bool, o: Owed)
    ensures
        !live ==> attempts_spec(live),
        o == Owed::Failed ==> owed_spec(o) == OwedFate::Keep,
{
}

/// Liveness partner: a settled cleanup is retired, so the books drain once the store accepts the deletes.
pub proof fn thm_a_settled_cleanup_is_retired(o: Owed)
    ensures
        o == Owed::Settled ==> owed_spec(o) == OwedFate::Retire,
{
}

/// What the pool a blank create uses (the name) holds, for a purge of a name with no definition.
#[derive(PartialEq, Eq, Clone, Copy, Debug)]
pub enum OrphanRead {
    /// A manifest stands there: a create that failed before it saved a definition left it.
    Manifest,
    /// The store answered: no manifest.
    Nothing,
    /// The read failed: nothing is known.
    Unreadable,
}

#[derive(PartialEq, Eq, Clone, Copy, Debug)]
pub enum OrphanPurge {
    /// Admit the purge against that manifest's token and sweep the pool (the manifest and its snapshots go).
    SweepPool,
    /// Nothing to sweep: only the index entries keyed by name.
    IndexOnly,
    /// Nothing is known: the purge fails (503), never "nothing there".
    Refuse,
}

#[cfg(not(feature = "mut_orphan_purge_skips_pool"))]
pub open spec fn orphan_spec(r: OrphanRead) -> OrphanPurge {
    match r {
        OrphanRead::Manifest => OrphanPurge::SweepPool,
        OrphanRead::Nothing => OrphanPurge::IndexOnly,
        OrphanRead::Unreadable => OrphanPurge::Refuse,
    }
}

/// Mutation (today's purge): a manifest with no definition is not looked for, so it stays and pins its packs.
#[cfg(feature = "mut_orphan_purge_skips_pool")]
pub open spec fn orphan_spec(r: OrphanRead) -> OrphanPurge {
    match r {
        OrphanRead::Manifest => OrphanPurge::IndexOnly,
        OrphanRead::Nothing => OrphanPurge::IndexOnly,
        OrphanRead::Unreadable => OrphanPurge::Refuse,
    }
}

/// What a purge of a name with no definition does with the pool a blank create uses.
pub fn orphan_purge(r: OrphanRead) -> (out: OrphanPurge)
    ensures
        out == orphan_spec(r),
{
    match r {
        OrphanRead::Manifest => {
            if cfg!(feature = "mut_orphan_purge_skips_pool") { OrphanPurge::IndexOnly } else { OrphanPurge::SweepPool }
        },
        OrphanRead::Nothing => OrphanPurge::IndexOnly,
        OrphanRead::Unreadable => OrphanPurge::Refuse,
    }
}

/// An unreadable pool is refused, never read as "nothing there".
pub proof fn thm_a_purge_never_forgives_an_unread_pool(r: OrphanRead)
    ensures
        r == OrphanRead::Unreadable ==> orphan_spec(r) == OrphanPurge::Refuse,
{
}

/// Liveness partner: a manifest that stands is swept, so a failed create's manifest ends with a purge of its name.
pub proof fn thm_a_manifest_with_no_definition_is_swept(r: OrphanRead)
    ensures
        r == OrphanRead::Manifest ==> orphan_spec(r) == OrphanPurge::SweepPool,
        orphan_spec(r) == OrphanPurge::SweepPool ==> r == OrphanRead::Manifest,
{
}

} // verus!
