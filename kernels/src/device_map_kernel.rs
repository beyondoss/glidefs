//! When a write of the ublk device-id map (`ublk_devices.json`) has covered a change, and when the writer has nothing left to write: pure
//! over the change counter, proven with Verus. Called by `glidefs`'s `ublk/device_map.rs`: the map is written off the `UblkServer` mutex, one
//! write for every change that arrived while the last one ran, and a caller that must not answer before its change is on disk (an add's 201,
//! a delete's kill) awaits it.
//!
//! * [`covered`]: a change numbered `rev` is on disk once a write of snapshot `written` landed with `written >= rev`; never before.
//! * [`needs_write`]: the writer writes while the newest change is past the last write, and only then.
//!
//! * [`written_after`]: the last-written change number after a write attempt of snapshot `rev`: `rev` when the write landed (data, fsync, rename,
//!   directory fsync all succeeded), unchanged when it failed, so a failed write marks nothing written and `needs_write` stays true: the writer retries.
//! * [`load_verdict`]: what startup does with the previous run's file: an absent file is a fresh start, a file that parses is used, and anything else
//!   (unreadable, torn, not a map) is quarantined loudly, never taken for an empty map.
//!
//! Theorems (the row's whole text, no bound on the counters):
//! * [`thm_a_flush_resolves_only_when_a_write_covers_its_change`]: `covered(written, rev)` implies the written snapshot holds change `rev`
//!   (`written >= rev`), so a caller answered is never answered ahead of the file.
//! * [`thm_the_writer_never_stops_with_an_uncovered_change`] (liveness): when `needs_write(latest, written)` is false, every change up to
//!   `latest` is `covered`, so every awaiting caller resolves; and when it is true a write of `latest` follows and covers them all.
//!
//! * [`thm_a_failed_write_covers_nothing_and_is_retried`]: a failed write leaves `written` as it was, so no change is newly `covered` and `needs_write`
//!   stays true for every change not yet covered; liveness: a write that lands covers its snapshot and every change before it.
//! * [`thm_only_an_absent_file_is_fresh_and_only_a_parsed_one_is_used`]: `load_verdict` is `Fresh` only when the file is absent, `Use` only when it parsed,
//!   `Quarantine` for every other file; liveness: absent is `Fresh`, parsed is `Use`.
//! * [`thm_a_sweep_never_removes_a_file_a_live_write_holds`]: `is_stray` is false whenever a write of this process holds the file or another live
//!   process owns it, and true only for the map's own temporary name. It decides over three facts the shell reads (name shape, a pid probe, the
//!   in-process registry); it does not prove the probe or the registry true (shell code, tested in `device_map::tests`), and a reused pid keeps a file.
//! * [`thm_a_map_that_could_not_be_removed_fails_the_shutdown`]: `removal_verdict` is `Some` only when the map was neither removed nor absent.
//!   `map_removal` is `Some` exactly when there is a map and the caller's `hot_reload` fact is false (`ensures` clause; the tests drive both facts).
//!
//! Mutations (`scripts/verify-kernels.sh --features <m>` must go red, and the glidefs test named beside it fail):
//! `mut_flush_unwritten` (a change is covered before any write: `device_map::tests::a_flush_waits_for_the_file_write`),
//! `mut_writer_stops_early` (the writer stops while the newest change is past the last write:
//! `device_map::tests::a_change_that_arrives_during_a_write_is_written_too`),
//! `mut_failed_write_marked_written` (a failed write advances `written`: `tests/device_kernels.rs::dm3_...`,
//! `device_map::tests::a_failed_write_is_retried_and_the_map_lands`), `mut_stray_ignores_in_flight` / `mut_stray_ignores_other_process` (a write of this process, a live other process's write, loses its file: `device_map::tests::a_sweep_leaves_the_tmp_file_*`), `mut_map_removed_on_hot_reload`, `mut_nbd_shutdown_forgives_map_removal`, `mut_corrupt_is_fresh` (a file that does not parse is taken for no file:
//! `tests/device_kernels.rs::dm4_...`, `device_map::tests::a_corrupt_device_map_is_quarantined_not_taken_for_empty`).

use vstd::prelude::*;

verus! {

/// Whether the file holds change `rev` once the write of snapshot `written` landed.
pub open spec fn covered_spec(written: u64, rev: u64) -> bool {
    written >= rev
}

#[cfg(not(feature = "mut_flush_unwritten"))]
pub fn covered(written: u64, rev: u64) -> (r: bool)
    ensures
        r == covered_spec(written, rev),
{
    written >= rev
}

/// Mutation: a change is covered before it is written.
#[cfg(feature = "mut_flush_unwritten")]
pub fn covered(written: u64, rev: u64) -> (r: bool)
    ensures
        r == covered_spec(written, rev),
{
    true
}

/// Whether the writer has a snapshot to write: the newest change `latest` is past the last write `written`.
pub open spec fn needs_write_spec(latest: u64, written: u64) -> bool {
    latest > written
}

#[cfg(not(feature = "mut_writer_stops_early"))]
pub fn needs_write(latest: u64, written: u64) -> (r: bool)
    ensures
        r == needs_write_spec(latest, written),
{
    latest > written
}

/// Mutation: the writer stops after one write whatever arrived while it ran.
#[cfg(feature = "mut_writer_stops_early")]
pub fn needs_write(latest: u64, written: u64) -> (r: bool)
    ensures
        r == needs_write_spec(latest, written),
{
    written == 0 && latest > 0
}

pub proof fn thm_a_flush_resolves_only_when_a_write_covers_its_change(written: u64, rev: u64)
    ensures
        covered_spec(written, rev) ==> written >= rev,
        // Liveness partner: the write of the newest snapshot covers every change up to it.
        forall|r: u64| r <= rev ==> covered_spec(rev, r),
{
}

pub proof fn thm_the_writer_never_stops_with_an_uncovered_change(latest: u64, written: u64)
    ensures
        !needs_write_spec(latest, written) ==> forall|r: u64| r <= latest ==> covered_spec(written, r),
        // A write of the newest snapshot leaves nothing to write.
        !needs_write_spec(latest, latest),
{
}

/// What a write attempt of snapshot `rev` leaves as the last-written change: `rev` only when the whole write (data, fsync, rename, directory fsync) landed.
pub open spec fn written_after_spec(written: u64, rev: u64, ok: bool) -> u64 {
    if ok { rev } else { written }
}

#[cfg(not(feature = "mut_failed_write_marked_written"))]
pub fn written_after(written: u64, rev: u64, ok: bool) -> (r: u64)
    ensures
        r == written_after_spec(written, rev, ok),
{
    if ok { rev } else { written }
}

/// Mutation: a failed write is marked written (the bug: `write_file` warned and the loop went on).
#[cfg(feature = "mut_failed_write_marked_written")]
pub fn written_after(written: u64, rev: u64, ok: bool) -> (r: u64)
    ensures
        r == written_after_spec(written, rev, ok),
{
    rev
}

/// What startup does with the file the previous run left.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Load {
    /// No file: a first start, nothing to recover.
    Fresh,
    /// The file parsed: its ids are preferred.
    Use,
    /// A file exists and cannot be used: set aside, counted and logged at error; the ids are re-derived (the kernel assigns them).
    Quarantine,
}

/// `absent`: opening the file said it does not exist; `parsed`: its bytes read and parsed as a map.
#[cfg(not(feature = "mut_corrupt_is_fresh"))]
pub fn load_verdict(absent: bool, parsed: bool) -> (r: Load)
    ensures
        r == load_verdict_spec(absent, parsed),
{
    if absent {
        Load::Fresh
    } else if parsed {
        Load::Use
    } else {
        Load::Quarantine
    }
}

/// Mutation: a file that does not parse is taken for no file.
#[cfg(feature = "mut_corrupt_is_fresh")]
pub fn load_verdict(absent: bool, parsed: bool) -> (r: Load)
    ensures
        r == load_verdict_spec(absent, parsed),
{
    if parsed && !absent {
        Load::Use
    } else {
        Load::Fresh
    }
}

pub open spec fn load_verdict_spec(absent: bool, parsed: bool) -> Load {
    if absent { Load::Fresh } else if parsed { Load::Use } else { Load::Quarantine }
}

/// The go-ahead to set an unusable map aside: built only by [`quarantine_of`], from the verdict `Load::Quarantine`.
#[derive(PartialEq, Eq, Clone, Copy, Debug)]
pub struct SetAside {
    seal: (),
}

/// `Some` exactly when startup's verdict is `Quarantine`: the only way to a [`SetAside`].
pub fn quarantine_of(v: Load) -> (r: Option<SetAside>)
    ensures
        r.is_some() <==> v == Load::Quarantine,
{
    match v {
        Load::Quarantine => Some(SetAside { seal: () }),
        _ => None,
    }
}

/// Whether a directory entry is a stray temporary file of the map, to remove at startup. `shaped`: it has the map's temporary name
/// `<map>.<pid>.<n>.tmp` (anything else is not ours to remove). `owner_live`: its `<pid>` is ANOTHER process that is alive (a handoff predecessor
/// still writing while the successor starts, both sharing the directory). `in_flight`: a write of THIS process holds it.
pub open spec fn is_stray_spec(shaped: bool, owner_live: bool, in_flight: bool) -> bool {
    shaped && !owner_live && !in_flight
}

#[cfg(not(any(feature = "mut_stray_ignores_in_flight", feature = "mut_stray_ignores_other_process")))]
pub fn is_stray(shaped: bool, owner_live: bool, in_flight: bool) -> (r: bool)
    ensures
        r == is_stray_spec(shaped, owner_live, in_flight),
{
    shaped && !owner_live && !in_flight
}

/// Mutation: a temporary file is stray whoever of this process is writing it.
#[cfg(feature = "mut_stray_ignores_in_flight")]
pub fn is_stray(shaped: bool, owner_live: bool, in_flight: bool) -> (r: bool)
    ensures
        r == is_stray_spec(shaped, owner_live, in_flight),
{
    shaped && !owner_live
}

/// Mutation: main's sweep (a per-process guard only): another live process's temporary file is stray.
#[cfg(feature = "mut_stray_ignores_other_process")]
pub fn is_stray(shaped: bool, owner_live: bool, in_flight: bool) -> (r: bool)
    ensures
        r == is_stray_spec(shaped, owner_live, in_flight),
{
    shaped && !in_flight
}

pub proof fn thm_a_sweep_never_removes_a_file_a_live_write_holds(shaped: bool, owner_live: bool, in_flight: bool)
    ensures
        // Neither a write of this process nor a live other process's write loses its file; liveness of the owner is the caller's fact (a pid
        // probe), so a pid the OS reused keeps a file (a leak, never a loss).
        (in_flight || owner_live) ==> !is_stray_spec(shaped, owner_live, in_flight),
        // Only the map's own temporary names are ever matched.
        is_stray_spec(shaped, owner_live, in_flight) ==> shaped,
        // Liveness partner: a temporary file of the name that no live process holds is removed.
        (shaped && !owner_live && !in_flight) ==> is_stray_spec(shaped, owner_live, in_flight),
{
}

/// The go-ahead to remove the persisted map at a full shutdown: built only by [`map_removal`].
#[derive(PartialEq, Eq, Clone, Copy, Debug)]
pub struct MapRemoval {
    seal: (),
}

/// `Some` exactly when the manager has a map (`has_map`) and this is not a hot reload (`hot_reload`): a restart would read a map of devices this
/// process took down. A hot reload leaves the map for the next process to reclaim the live devices.
#[cfg(not(feature = "mut_map_removed_on_hot_reload"))]
pub fn map_removal(has_map: bool, hot_reload: bool) -> (r: Option<MapRemoval>)
    ensures
        r.is_some() <==> (has_map && !hot_reload),
{
    if has_map && !hot_reload {
        Some(MapRemoval { seal: () })
    } else {
        None
    }
}

/// Mutation: the map is removed on a hot reload too (the next process would lose the devices it should reclaim).
#[cfg(feature = "mut_map_removed_on_hot_reload")]
pub fn map_removal(has_map: bool, hot_reload: bool) -> (r: Option<MapRemoval>)
    ensures
        r.is_some() <==> (has_map && !hot_reload),
{
    if has_map {
        Some(MapRemoval { seal: () })
    } else {
        None
    }
}

/// A map that could not be removed: built only by [`removal_verdict`].
#[derive(PartialEq, Eq, Clone, Copy, Debug)]
pub struct RemovalFailed {
    seal: (),
}

pub open spec fn removal_failed_spec(removed: bool, not_found: bool) -> bool {
    !removed && !not_found
}

/// `Some` exactly when the map is still there: neither removed nor already absent. The shutdown then fails, naming it.
#[cfg(not(feature = "mut_nbd_shutdown_forgives_map_removal"))]
pub fn removal_verdict(removed: bool, not_found: bool) -> (r: Option<RemovalFailed>)
    ensures
        r.is_some() == removal_failed_spec(removed, not_found),
{
    if !removed && !not_found {
        Some(RemovalFailed { seal: () })
    } else {
        None
    }
}

/// Mutation: a map that could not be removed is forgiven (today's `main` before the shutdown named it).
#[cfg(feature = "mut_nbd_shutdown_forgives_map_removal")]
pub fn removal_verdict(removed: bool, not_found: bool) -> (r: Option<RemovalFailed>)
    ensures
        r.is_some() == removal_failed_spec(removed, not_found),
{
    None
}

pub proof fn thm_a_map_that_could_not_be_removed_fails_the_shutdown(removed: bool, not_found: bool)
    ensures
        removal_failed_spec(removed, not_found) <==> (!removed && !not_found),
        // Liveness partner: a removed or already-absent map is done.
        removed ==> !removal_failed_spec(removed, not_found),
        not_found ==> !removal_failed_spec(removed, not_found),
{
}

pub proof fn thm_a_failed_write_covers_nothing_and_is_retried(latest: u64, written: u64, rev: u64, r: u64)
    ensures
        // A failed write changes nothing, so it covers no change it did not already cover, and the writer still has the snapshot to write.
        covered_spec(written_after_spec(written, rev, false), r) == covered_spec(written, r),
        needs_write_spec(latest, written) ==> needs_write_spec(latest, written_after_spec(written, rev, false)),
        // Liveness partner: a write that lands covers its snapshot and every change before it.
        r <= rev ==> covered_spec(written_after_spec(written, rev, true), r),
{
}

pub proof fn thm_only_an_absent_file_is_fresh_and_only_a_parsed_one_is_used(absent: bool, parsed: bool)
    ensures
        (load_verdict_spec(absent, parsed) == Load::Fresh) <==> absent,
        (load_verdict_spec(absent, parsed) == Load::Use) <==> (!absent && parsed),
        (load_verdict_spec(absent, parsed) == Load::Quarantine) <==> (!absent && !parsed),
{
}

} // verus!
