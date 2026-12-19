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
//!
//! Mutations (`scripts/verify-kernels.sh --features <m>` must go red, and the glidefs test named beside it fail):
//! `mut_flush_unwritten` (a change is covered before any write: `device_map::tests::a_flush_waits_for_the_file_write`),
//! `mut_writer_stops_early` (the writer stops while the newest change is past the last write:
//! `device_map::tests::a_change_that_arrives_during_a_write_is_written_too`),
//! `mut_failed_write_marked_written` (a failed write advances `written`: `tests/device_kernels.rs::dm3_...`,
//! `device_map::tests::a_failed_write_is_retried_and_the_map_lands`), `mut_corrupt_is_fresh` (a file that does not parse is taken for no file:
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

/// Whether a directory entry is a stray temporary file of the map, to remove at startup: it has the map's temporary name (`prefix`: starts with `<map>.`;
/// `tmp_suffix`: ends with `.tmp`) and no write of this process holds it (`in_flight`: the writer registered it and has not finished).
pub open spec fn is_stray_spec(prefix: bool, tmp_suffix: bool, in_flight: bool) -> bool {
    prefix && tmp_suffix && !in_flight
}

#[cfg(not(feature = "mut_stray_ignores_in_flight"))]
pub fn is_stray(prefix: bool, tmp_suffix: bool, in_flight: bool) -> (r: bool)
    ensures
        r == is_stray_spec(prefix, tmp_suffix, in_flight),
{
    prefix && tmp_suffix && !in_flight
}

/// Mutation: a temporary file is stray whoever is writing it (today's sweep: any file of the name shape).
#[cfg(feature = "mut_stray_ignores_in_flight")]
pub fn is_stray(prefix: bool, tmp_suffix: bool, in_flight: bool) -> (r: bool)
    ensures
        r == is_stray_spec(prefix, tmp_suffix, in_flight),
{
    prefix && tmp_suffix
}

pub proof fn thm_a_sweep_never_removes_a_file_a_live_write_holds(prefix: bool, tmp_suffix: bool, in_flight: bool)
    ensures
        in_flight ==> !is_stray_spec(prefix, tmp_suffix, in_flight),
        // The map's own temporary names are only ever matched, never anything else.
        is_stray_spec(prefix, tmp_suffix, in_flight) ==> prefix && tmp_suffix,
        // Liveness partner: a temporary file of the name that no write holds is removed.
        (prefix && tmp_suffix && !in_flight) ==> is_stray_spec(prefix, tmp_suffix, in_flight),
{
}

/// The go-ahead to remove the persisted map at a full shutdown: built only by [`map_removal`].
#[derive(PartialEq, Eq, Clone, Copy, Debug)]
pub struct MapRemoval {
    seal: (),
}

/// `Some` exactly when the devices are being disconnected (a full shutdown): a restart would read a map of devices this process took down. A hot
/// reload (the manager is dropped, no shutdown) leaves the map for the next process to reclaim the live devices.
#[cfg(not(feature = "mut_map_removed_on_hot_reload"))]
pub fn map_removal(disconnecting: bool) -> (r: Option<MapRemoval>)
    ensures
        r.is_some() <==> disconnecting,
{
    if disconnecting {
        Some(MapRemoval { seal: () })
    } else {
        None
    }
}

/// Mutation: the map is removed whether or not the devices are disconnected (a hot reload would lose the devices it should reclaim).
#[cfg(feature = "mut_map_removed_on_hot_reload")]
pub fn map_removal(disconnecting: bool) -> (r: Option<MapRemoval>)
    ensures
        r.is_some() <==> disconnecting,
{
    Some(MapRemoval { seal: () })
}

/// How the removal of the map went.
#[derive(PartialEq, Eq, Clone, Copy, Debug)]
pub enum Removal {
    /// The map is gone (removed, or it was not there).
    Done,
    /// The map could not be removed: the shutdown fails, naming it.
    Failed,
}

pub open spec fn removal_spec(removed: bool, not_found: bool) -> Removal {
    if removed || not_found { Removal::Done } else { Removal::Failed }
}

#[cfg(not(feature = "mut_nbd_shutdown_forgives_map_removal"))]
pub fn removal_verdict(removed: bool, not_found: bool) -> (r: Removal)
    ensures
        r == removal_spec(removed, not_found),
{
    if removed || not_found { Removal::Done } else { Removal::Failed }
}

/// Mutation: a map that could not be removed is forgiven (today's `main` before the shutdown named it).
#[cfg(feature = "mut_nbd_shutdown_forgives_map_removal")]
pub fn removal_verdict(removed: bool, not_found: bool) -> (r: Removal)
    ensures
        r == removal_spec(removed, not_found),
{
    Removal::Done
}

pub proof fn thm_a_map_that_could_not_be_removed_fails_the_shutdown(removed: bool, not_found: bool)
    ensures
        (removal_spec(removed, not_found) == Removal::Failed) <==> (!removed && !not_found),
        // Liveness partner: a removed or already-absent map is done.
        removed ==> removal_spec(removed, not_found) == Removal::Done,
        not_found ==> removal_spec(removed, not_found) == Removal::Done,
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
