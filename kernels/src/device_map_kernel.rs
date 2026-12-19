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
//!   `map_removal` is `Some` exactly when a stat of the map did not find it absent and no device may still be connected (`thm_a_map_of_a_device_that_may_be_up_is_kept`).
//!
//! Mutations (`scripts/verify-kernels.sh --features <m>` must go red, and the glidefs test named beside it fail):
//! `mut_flush_unwritten` (a change is covered before any write: `device_map::tests::a_flush_waits_for_the_file_write`),
//! `mut_writer_stops_early` (the writer stops while the newest change is past the last write:
//! `device_map::tests::a_change_that_arrives_during_a_write_is_written_too`),
//! `mut_failed_write_marked_written` (a failed write advances `written`: `tests/device_kernels.rs::dm3_...`,
//! `device_map::tests::a_failed_write_is_retried_and_the_map_lands`), `mut_tmp_own_pid_is_live` / `mut_tmp_owner_probe_ignored` (the class-level sweep decision `tmp_sweeps`: an earlier write of this process leaves a file kept forever, or a live other process loses its file: `tests/device_kernels.rs::dm7_...`), a live other process's write, loses its file: `device_map::tests::a_sweep_leaves_the_tmp_file_*`), `mut_nbd_shutdown_forgives_map_removal`, `mut_nbd_map_removed_unseen` (the map is licensed though the stat found nothing there: `tests/device_kernels.rs`), `mut_nbd_map_removed_with_devices_up` (the map goes though a device may still be connected: `tests/device_kernels.rs`, `nbd::tests::an_nbd_shutdown_keeps_the_map_of_a_device_that_may_be_up`), `mut_corrupt_is_fresh` (a file that does not parse is taken for no file:
//! `tests/device_kernels.rs::dm4_...`, `device_map::tests::a_corrupt_device_map_is_quarantined_not_taken_for_empty`).

use vstd::prelude::*;

use crate::local_files::Seen;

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

/// What startup does with the file the previous run left. `Quarantine` carries the go-ahead to set the file aside: the verdict IS the licence, so
/// no value of it exists unless [`load_verdict`] read the file as unusable (it is not `Clone` or `Copy`: one verdict licenses one rename).
#[derive(Debug, PartialEq, Eq)]
pub enum Load {
    /// No file: a first start, nothing to recover.
    Fresh,
    /// The file parsed: its ids are preferred.
    Use,
    /// A file exists and cannot be used: set aside, counted and logged at error; the ids are re-derived (the kernel assigns them).
    Quarantine(SetAside),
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
        Load::Quarantine(SetAside { seal: () })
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

pub closed spec fn load_verdict_spec(absent: bool, parsed: bool) -> Load {
    if absent { Load::Fresh } else if parsed { Load::Use } else { Load::Quarantine(SetAside { seal: () }) }
}

/// The go-ahead to set an unusable map aside: built only inside [`load_verdict`], as the payload of `Load::Quarantine` (no `Clone`, no `Copy`, no
/// constructor outside this file).
#[derive(PartialEq, Eq, Debug)]
pub struct SetAside {
    seal: (),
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

/// What a directory entry's name is to the startup sweep: a temporary file of the map (`<map>.<pid>.<n>.tmp`, with the `pid` of the process that was
/// writing it) or not. Read from the name by [`tmp_class`] (plain parsing), decided over by [`tmp_sweeps`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TmpClass {
    /// Not the map's temporary name: never ours to remove.
    Foreign,
    /// The map's temporary name, written by process `pid`.
    Owned { pid: u32 },
}

/// Whether the temporary's owner is ANOTHER live process (a handoff predecessor still writing while the successor starts): `alive` is the pid probe's
/// answer for `pid`, and the sweep's own process (`me`) is never "another".
pub open spec fn tmp_owner_live_spec(c: TmpClass, me: u32, alive: bool) -> bool {
    match c {
        TmpClass::Foreign => false,
        TmpClass::Owned { pid } => pid != me && alive,
    }
}

pub open spec fn tmp_sweeps_spec(c: TmpClass, me: u32, alive: bool, in_flight: bool) -> bool {
    is_stray_spec(c is Owned, tmp_owner_live_spec(c, me, alive), in_flight)
}

/// Whether the startup sweep removes an entry of class `c`: `me` is the sweeping process's pid, `alive` the pid probe's answer for the entry's owner
/// (the shell reads it), `in_flight` whether a write of this process holds the file. Production calls this; [`is_stray`] is the rule over the three facts.
#[cfg(not(any(feature = "mut_tmp_own_pid_is_live", feature = "mut_tmp_owner_probe_ignored")))]
pub fn tmp_sweeps(c: TmpClass, me: u32, alive: bool, in_flight: bool) -> (r: bool)
    ensures
        r == tmp_sweeps_spec(c, me, alive, in_flight),
{
    match c {
        TmpClass::Foreign => false,
        TmpClass::Owned { pid } => is_stray(true, pid != me && alive, in_flight),
    }
}

/// Mutation: this process is "another live process" too (its own probe answers alive), so a temporary an earlier write of this process left is kept forever.
#[cfg(feature = "mut_tmp_own_pid_is_live")]
pub fn tmp_sweeps(c: TmpClass, me: u32, alive: bool, in_flight: bool) -> (r: bool)
    ensures
        r == tmp_sweeps_spec(c, me, alive, in_flight),
{
    match c {
        TmpClass::Foreign => false,
        TmpClass::Owned { pid } => is_stray(true, alive, in_flight),
    }
}

/// Mutation: the owner's liveness is never read, so another live process's temporary file is removed under its writer.
#[cfg(feature = "mut_tmp_owner_probe_ignored")]
pub fn tmp_sweeps(c: TmpClass, me: u32, alive: bool, in_flight: bool) -> (r: bool)
    ensures
        r == tmp_sweeps_spec(c, me, alive, in_flight),
{
    match c {
        TmpClass::Foreign => false,
        TmpClass::Owned { pid } => is_stray(true, false, in_flight),
    }
}

pub proof fn thm_a_sweep_never_removes_a_tmp_whose_owner_is_live(c: TmpClass, me: u32, alive: bool, in_flight: bool)
    ensures
        // A temporary whose owner is another live process, or that a write of this process holds, is never removed.
        (c is Owned && c->pid != me && alive) ==> !tmp_sweeps_spec(c, me, alive, in_flight),
        in_flight ==> !tmp_sweeps_spec(c, me, alive, in_flight),
        // A name that is not the map's temporary shape is never removed.
        c is Foreign ==> !tmp_sweeps_spec(c, me, alive, in_flight),
        tmp_sweeps_spec(c, me, alive, in_flight) ==> c is Owned && !in_flight,
        // Liveness partner: a temporary of this process that no write holds, or of a process that is gone, is removed.
        (c is Owned && !in_flight && (c->pid == me || !alive)) ==> tmp_sweeps_spec(c, me, alive, in_flight),
{
}

/// The go-ahead to remove the persisted map at a full shutdown: built only by [`map_removal`].
#[derive(PartialEq, Eq, Debug)]
pub struct MapRemoval {
    seal: (),
}

/// `Some` exactly when a `stat` of the persisted map, taken by the caller at the removal (`seen`), did not find it absent, and every device the manager
/// took down is confirmed down (`unconfirmed == 0`: the number of devices whose netlink disconnect failed for a reason other than "already gone", or whose
/// task did not finish). The first fact is an OBSERVATION of the file, never a config flag that says a map should exist: an absent map is done (nothing to
/// remove), a present one is removed, and one that could not be examined (`Unknown`) is attempted, so a failure to remove it is named, never skipped.
/// A restart reads the map to reclaim the devices of the last run (`nbd/mod.rs` "reclaiming dead nbd device index"), so a map of a device that may still
/// be connected is the only record of it: it stays, and the shutdown fails naming that device. (A hot reload never reaches a full shutdown: the process
/// exits and the next one reclaims the devices through the map.)
///
/// Mutations: `mut_nbd_map_removed_with_devices_up` (main's order: the map goes though a device may still be connected, whatever the disconnects say),
/// `mut_nbd_map_removed_unseen` (the map is licensed though the stat found nothing there).
#[cfg(not(any(feature = "mut_nbd_map_removed_with_devices_up", feature = "mut_nbd_map_removed_unseen")))]
pub fn map_removal(seen: Seen, unconfirmed: u64) -> (r: Option<MapRemoval>)
    ensures
        r.is_some() <==> map_removal_spec(seen, unconfirmed),
{
    match seen {
        Seen::Absent => None,
        _ => {
            if unconfirmed == 0 {
                Some(MapRemoval { seal: () })
            } else {
                None
            }
        },
    }
}

/// Mutation: main's order (the map is removed before the devices are disconnected, so whatever the disconnects say).
#[cfg(feature = "mut_nbd_map_removed_with_devices_up")]
pub fn map_removal(seen: Seen, unconfirmed: u64) -> (r: Option<MapRemoval>)
    ensures
        r.is_some() <==> map_removal_spec(seen, unconfirmed),
{
    match seen {
        Seen::Absent => None,
        _ => Some(MapRemoval { seal: () }),
    }
}

/// Mutation: the map is licensed though the stat found nothing there.
#[cfg(feature = "mut_nbd_map_removed_unseen")]
pub fn map_removal(seen: Seen, unconfirmed: u64) -> (r: Option<MapRemoval>)
    ensures
        r.is_some() <==> map_removal_spec(seen, unconfirmed),
{
    if unconfirmed == 0 {
        Some(MapRemoval { seal: () })
    } else {
        None
    }
}

pub open spec fn map_removal_spec(seen: Seen, unconfirmed: u64) -> bool {
    seen != Seen::Absent && unconfirmed == 0
}

pub proof fn thm_a_map_of_a_device_that_may_be_up_is_kept(seen: Seen, unconfirmed: u64)
    ensures
        // The map is never removed while a device may still be connected: it is the only record a restart can reclaim it by.
        unconfirmed > 0 ==> !map_removal_spec(seen, unconfirmed),
        // A map a stat found absent is not removed (there is nothing to remove).
        seen == Seen::Absent ==> !map_removal_spec(seen, unconfirmed),
        // Liveness partner: a map that is there (or could not be examined) whose every device is confirmed down is removed.
        (seen != Seen::Absent && unconfirmed == 0) ==> map_removal_spec(seen, unconfirmed),
{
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
        (load_verdict_spec(absent, parsed) is Quarantine) <==> (!absent && !parsed),
{
}

} // verus!

/// The name of the temporary file of write number `n` by process `pid`: `{prefix}{pid}.{n}.tmp`, `prefix` being `<map>.`. Unique per writer and per
/// write, so two writers on one cache directory never share one. It is the one shape [`tmp_class`] (the startup sweep's class) reads, so
/// a crash between create and rename leaves a file the sweep names, never one it cannot see.
///
/// Mutation: `mut_tmp_name_unswept` names it in a shape the sweep does not read (a crash leaves a file nothing ever removes).
pub fn tmp_name(prefix: &str, pid: u32, n: u64) -> String {
    if cfg!(feature = "mut_tmp_name_unswept") {
        return format!("{prefix}{pid}.{n}.part");
    }
    format!("{prefix}{pid}.{n}.tmp")
}

/// Read an entry's name into its class: `Owned { pid }` for `{prefix}{pid}.{n}.tmp` (`prefix` is `<map>.`, `n` a number), `Foreign` for any other name
/// (not the map's temporary file: never ours to remove). Plain parsing: whether the file goes is [`tmp_sweeps`]'s.
pub fn tmp_class(name: &str, prefix: &str) -> TmpClass {
    let owner = || -> Option<u32> {
        let rest = name.strip_prefix(prefix)?.strip_suffix(".tmp")?;
        let (pid, n) = rest.split_once('.')?;
        n.parse::<u64>().ok()?;
        pid.parse().ok()
    };
    match owner() {
        Some(pid) => TmpClass::Owned { pid },
        None => TmpClass::Foreign,
    }
}
