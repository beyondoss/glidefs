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
//! `mut_marker_forgets_failed` (a failed delete drops the marker).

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

} // verus!
