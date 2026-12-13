//! Which snapshot index entries a disk's purge deletes, and the order that leaves none behind. Pure, proven with Verus
//! (`scripts/verify-kernels.sh`), called by `ContentStore::purge_incarnation_keys` and `ExportRouter::delete_export_snapshot`.
//!
//! A snapshot has two store objects: its manifest `snapshots/{name}/{seq}` and its index entry `index/snapshots/{name}@{seq}.json`. A cut
//! writes the manifest, then the entry. A purge used to LIST the shared `index/snapshots/` prefix for a disk's entries (one LIST per delete,
//! throttled by S3 at ~150 creates/s on one node). It now deletes the entry of each snapshot its manifest listing names, so the entries a purge
//! deletes are a function of the listing.
//!
//! * [`index_to_delete`]: the sequence whose entry a listed manifest takes with it: the listed one, and no other (`mut_index_skips_listed`
//!   deletes none, `mut_index_off_by_one` a key the listing does not name).
//! * [`Phase`] is one sequence's pair (manifest, entry). The four steps (cut manifest, cut entry, delete entry, delete manifest) never produce
//!   `IndexOnly` ([`thm_no_step_orphans_an_entry`], from any state that is not `IndexOnly`), so every entry has a manifest the purge lists
//!   ([`thm_every_entry_is_found_by_the_listing`]).
//! * A purge of a listed sequence deletes the entry, then the manifest ([`purge_phase`]). Cut short after the entry, the sequence is
//!   `ManifestOnly` or `Absent` and is still listed or already gone ([`thm_a_purge_cut_short_is_found_again`]); run to the end it is `Absent`
//!   ([`thm_a_purge_leaves_nothing`]). `mut_purge_manifest_first` (the old delete order) turns the first red.
//!
//! * [`sweep_orphan`]: an entry whose manifest an earlier version deleted first (the old `delete_export_snapshot` order, then a crash) is listed
//!   by no purge. The collector (`glidefs gc`, off every hot path) lists the index prefix and sweeps exactly the entries whose manifest is
//!   [`ManifestState::Absent`] and which are older than the grace period; an entry whose manifest is present, or whose manifest or entry could not
//!   be read ([`ManifestState::Unknown`]), is never deleted ([`thm_a_sweep_deletes_only_an_aged_entry_whose_manifest_is_absent`]; liveness: every
//!   such entry is). `mut_sweep_ignores_manifest` (deletes a live entry), `mut_sweep_deletes_unknown` (deletes on a failed read),
//!   `mut_sweep_ignores_age` (deletes a fresh entry) turn it red.
//!
//! Premises: the manifest listing is complete (`purge_tally` makes a failed listing an incomplete purge); a cut and a purge of one disk are
//! serialized (the lifecycle gate); a cut writes the manifest before its entry, so an entry without a manifest is never a cut in flight.

use vstd::prelude::*;

verus! {

/// The entry a listed snapshot's purge deletes along with its manifest.
#[cfg(not(any(feature = "mut_index_skips_listed", feature = "mut_index_off_by_one")))]
pub fn index_to_delete(listed: u64) -> (r: Option<u64>)
    ensures
        r == Some(listed),
{
    Some(listed)
}

/// Mutation: no entry goes with a listed manifest (the leak).
#[cfg(feature = "mut_index_skips_listed")]
pub fn index_to_delete(listed: u64) -> (r: Option<u64>)
    ensures
        r == Some(listed),
{
    None
}

/// Mutation: the entry of the next sequence goes (a key the listing does not name).
#[cfg(all(feature = "mut_index_off_by_one", not(feature = "mut_index_skips_listed")))]
pub fn index_to_delete(listed: u64) -> (r: Option<u64>)
    ensures
        r == Some(listed),
{
    if listed < u64::MAX { Some(listed + 1) } else { None }
}

/// What the collector learned about the manifest of an index entry it lists.
#[derive(PartialEq, Eq, Clone, Copy, Debug)]
pub enum ManifestState {
    /// The manifest exists.
    Present,
    /// The store answered: no such manifest.
    Absent,
    /// The entry or the manifest could not be read or does not name its own key: nothing is known.
    Unknown,
}

pub open spec fn sweep_spec(m: ManifestState, aged: bool) -> bool {
    m == ManifestState::Absent && aged
}

/// Whether the collector deletes an index entry: its manifest is absent and the entry is older than the grace period.
#[cfg(not(any(feature = "mut_sweep_ignores_manifest", feature = "mut_sweep_deletes_unknown", feature = "mut_sweep_ignores_age")))]
pub fn sweep_orphan(m: ManifestState, aged: bool) -> (r: bool)
    ensures
        r == sweep_spec(m, aged),
{
    match m {
        ManifestState::Absent => aged,
        _ => false,
    }
}

/// Mutation: the manifest is not consulted (a live entry is deleted).
#[cfg(feature = "mut_sweep_ignores_manifest")]
pub fn sweep_orphan(m: ManifestState, aged: bool) -> (r: bool)
    ensures
        r == sweep_spec(m, aged),
{
    aged
}

/// Mutation: a manifest that could not be read counts as absent.
#[cfg(all(feature = "mut_sweep_deletes_unknown", not(feature = "mut_sweep_ignores_manifest")))]
pub fn sweep_orphan(m: ManifestState, aged: bool) -> (r: bool)
    ensures
        r == sweep_spec(m, aged),
{
    match m {
        ManifestState::Present => false,
        _ => aged,
    }
}

/// Mutation: a fresh entry is deleted.
#[cfg(all(feature = "mut_sweep_ignores_age", not(any(feature = "mut_sweep_ignores_manifest", feature = "mut_sweep_deletes_unknown"))))]
pub fn sweep_orphan(m: ManifestState, aged: bool) -> (r: bool)
    ensures
        r == sweep_spec(m, aged),
{
    match m {
        ManifestState::Absent => true,
        _ => false,
    }
}

/// The sweep deletes only an aged entry whose manifest is absent; every such entry is deleted.
pub proof fn thm_a_sweep_deletes_only_an_aged_entry_whose_manifest_is_absent(m: ManifestState, aged: bool)
    ensures
        sweep_spec(m, aged) ==> (m == ManifestState::Absent && aged),
        (m == ManifestState::Absent && aged) ==> sweep_spec(m, aged),
        m != ManifestState::Absent ==> !sweep_spec(m, aged),
{
}

/// One sequence's store state: which of its two objects exist.
#[derive(PartialEq, Eq)]
pub enum Phase {
    Absent,
    ManifestOnly,
    Both,
    IndexOnly,
}

pub open spec fn has_manifest(p: Phase) -> bool {
    p == Phase::ManifestOnly || p == Phase::Both
}

pub open spec fn has_index(p: Phase) -> bool {
    p == Phase::IndexOnly || p == Phase::Both
}

/// The invariant: no entry without its manifest.
pub open spec fn inv(p: Phase) -> bool {
    p != Phase::IndexOnly
}

/// A cut writes the manifest (if absent), then the entry.
pub open spec fn cut_manifest(p: Phase) -> Phase {
    if p == Phase::Absent { Phase::ManifestOnly } else { p }
}

pub open spec fn cut_entry(p: Phase) -> Phase {
    if p == Phase::ManifestOnly { Phase::Both } else { p }
}

/// A delete (or purge) of the sequence: the entry, then the manifest.
pub open spec fn delete_entry(p: Phase) -> Phase {
    if p == Phase::Both { Phase::ManifestOnly } else if p == Phase::IndexOnly { Phase::Absent } else { p }
}

pub open spec fn delete_manifest(p: Phase) -> Phase {
    if p == Phase::ManifestOnly { Phase::Absent } else if p == Phase::Both { Phase::IndexOnly } else { p }
}

/// One store delete of a purge of a listed sequence.
#[derive(PartialEq, Eq)]
pub enum Step {
    DeleteEntry,
    DeleteManifest,
}

pub open spec fn apply(p: Phase, s: Step) -> Phase {
    if s == Step::DeleteEntry { delete_entry(p) } else { delete_manifest(p) }
}

/// The purge's first and second delete. Mutation `mut_purge_manifest_first`: the old order, the manifest before the entry (a purge cut short
/// between them strands an entry nothing lists).
#[cfg(not(feature = "mut_purge_manifest_first"))]
pub open spec fn first_step() -> Step { Step::DeleteEntry }

#[cfg(not(feature = "mut_purge_manifest_first"))]
pub open spec fn second_step() -> Step { Step::DeleteManifest }

#[cfg(feature = "mut_purge_manifest_first")]
pub open spec fn first_step() -> Step { Step::DeleteManifest }

#[cfg(feature = "mut_purge_manifest_first")]
pub open spec fn second_step() -> Step { Step::DeleteEntry }

/// The two deletes a purge of a listed sequence issues, in order: the order a sequence's entry and manifest go in (a purge no longer issues them: D13).
#[cfg(not(feature = "mut_purge_manifest_first"))]
pub fn purge_steps() -> (r: (Step, Step))
    ensures
        r.0 == first_step(),
        r.1 == second_step(),
{
    (Step::DeleteEntry, Step::DeleteManifest)
}

#[cfg(feature = "mut_purge_manifest_first")]
pub fn purge_steps() -> (r: (Step, Step))
    ensures
        r.0 == first_step(),
        r.1 == second_step(),
{
    (Step::DeleteManifest, Step::DeleteEntry)
}

/// What a purge of a listed sequence leaves after its first step, and after both.
pub open spec fn purge_first(p: Phase) -> Phase {
    apply(p, first_step())
}

pub open spec fn purge_second(p: Phase) -> Phase {
    apply(p, second_step())
}

/// A purge of one listed sequence, run to the end.
pub open spec fn purge_phase(p: Phase) -> Phase {
    purge_second(purge_first(p))
}

/// The manifest listing names the sequence exactly when its manifest exists.
pub open spec fn listed(p: Phase) -> bool {
    has_manifest(p)
}

/// No step of a cut, a delete or a purge produces an entry without its manifest.
pub proof fn thm_no_step_orphans_an_entry(p: Phase)
    requires
        inv(p),
    ensures
        inv(cut_manifest(p)),
        inv(cut_entry(p)),
        inv(delete_entry(p)),
        inv(purge_first(p)),
        inv(purge_phase(p)),
{
}

/// Every entry that exists has a manifest, so the listing names it.
pub proof fn thm_every_entry_is_found_by_the_listing(p: Phase)
    requires
        inv(p),
        has_index(p),
    ensures
        listed(p),
{
}

/// A purge cut short after its first step leaves a sequence that is still listed (its manifest remains) or gone: the retry finds it.
pub proof fn thm_a_purge_cut_short_is_found_again(p: Phase)
    requires
        inv(p),
    ensures
        inv(purge_first(p)),
        has_index(purge_first(p)) ==> listed(purge_first(p)),
        purge_second(purge_first(p)) == Phase::Absent,
{
}

/// A purge run to the end leaves neither object.
pub proof fn thm_a_purge_leaves_nothing(p: Phase)
    requires
        inv(p),
    ensures
        purge_phase(p) == Phase::Absent,
{
}

} // verus!
