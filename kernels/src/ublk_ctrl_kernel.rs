//! Which kernel ublk device a glidefs export may take over, and what a control command's result means, as pure functions proven with Verus.
//! Called by `ublk/mod.rs` (`add_device`, `recover_quiesced_devices`) and by `ublk-core`'s `ctrl.rs` (`ublk_err_to_result`, `start_user_recover`).
//!
//! Ownership is the [`OWNER_MARK`] glidefs writes into the device's `ublksrv_flags` at `ADD_DEV`; a device without it is never touched.
//! A parked (`QUIESCED`) device is the disk a running guest holds open: it is deleted only on a positive fact, that its run file names an export
//! this node neither serves nor owes (purged, detached, or never this node's). "It cannot be read" and "it could not be recovered now" are not
//! that fact.
//!
//! * [`add_verdict`]: `add_device` recovers a parked device in place only if it carries the mark, is `QUIESCED`, and its recorded export is the export
//!   being added. A marked `QUIESCED` device whose record cannot be read is `Hold`: nothing is added beside it, the add fails. Anything else
//!   registers a new device.
//! * [`scan_verdict`]: the startup scan reports a device without the mark `Foreign` and leaves it alone, skips one that is `LIVE` (a daemon serves it),
//!   or whose export is already registered, deletes a `DEAD` one (it has no disk), recovers a `QUIESCED` one onto the export it records when that
//!   export has a handler, leaves one whose export is owed, answers `Unknown` (left alone, an error) for one whose record cannot be read, and
//!   deletes the rest.
//! * [`reclaim_verdict`]: the delete's re-check. It never deletes a device this process is building, whatever the scan saw.
//! * [`after_failed_build`]: a failed register deletes the device it added; a failed recovery never deletes the device it was recovering.
//! * [`ctrl_verdict`]: a control command's result is `Done` only when non-negative. `-EBUSY` is `Retry` only for a command that may retry and
//!   only while its wait is under budget; it is never success.
//!
//! * [`legacy_retry`]: a control command is asked again with the legacy opcode only when the kernel answered the ioctl-encoded opcode `-EOPNOTSUPP`
//!   (`ublk_drv.c`'s `default: ret = -EOPNOTSUPP` for an opcode it does not know: a kernel before the ioctl encoding). Any other failure is the command's own
//!   answer and is the result: a kernel built without `CONFIG_BLKDEV_UBLK_LEGACY_OPCODES` answers the retry `-EOPNOTSUPP`, which used to replace the real
//!   error (`-EEXIST`, `-ENOMEM`, `-EINVAL`) of the first attempt (`UringIOError(-95)`).
//! * [`add_id_after`]: an `ADD_DEV` that asked for a specific id and found it taken (`-EEXIST`) asks again for any id, once; an id is a hint,
//!   never a requirement. An `ADD_DEV` that asked for any id is not asked again.
//!
//! Theorems (the rows' whole text, no bound on names or retries):
//! * [`thm_a_device_is_recovered_onto_an_export_only_when_it_is_glidefs_quiesced_and_records_that_export`]
//! * [`thm_a_scan_reclaims_every_unheld_glidefs_device_and_touches_no_other`]
//! * [`thm_a_control_command_succeeds_only_on_a_non_negative_result`], with liveness [`thm_a_busy_command_under_budget_retries_and_the_wait_is_bounded`]
//! * [`thm_only_an_unknown_opcode_is_retried_with_the_legacy_one`] (liveness: `-EOPNOTSUPP` is retried)
//! * [`thm_a_taken_id_is_replaced_by_any_id_once`] (liveness: a taken id is replaced)
//! * [`thm_a_run_file_goes_only_with_its_device`]: [`run_file_removal`] is `Some` only for the handle that added the device, or for a delete the kernel took (liveness: both remove it)
//!
//! Mutations (`scripts/verify-kernels.sh --features <m>` must go red): `mut_dv4_today` (the recorded export is never compared),
//! `mut_reclaim_skips_recheck` (the sweep deletes the probed id without a fresh look), `mut_scan_reclaims_owed` (a withheld export's parked device is deleted), `mut_scan_unmarked_is_owned` (a device with no marker is taken for glidefs's), `mut_scan_skips_dead` (the scan skips a non-QUIESCED device: a DEAD one is never reclaimed), `mut_scan_ignores_ownership` (the scan judges a device on its recorded export alone: a foreign or serving device is killed or recovered),
//! `mut_dv10_today` (`-EBUSY` is success), `mut_legacy_retries_any_error` (every failure is retried with the legacy opcode),
//! `mut_a_taken_id_is_fatal` (a taken id fails the add), `mut_any_id_failure_asks_again` (every failure asks again, forever), `mut_run_file_always_removed` (every handle removes the run file when it stops).

use vstd::prelude::*;

verus! {

/// `UBLK_S_DEV_DEAD`.
pub const DEAD: u32 = 0;

/// `UBLK_S_DEV_QUIESCED`.
pub const QUIESCED: u32 = 2;

/// What glidefs writes into `ublksrv_ctrl_dev_info.ublksrv_flags` when it adds a device (`ublk-core` `UblkCtrlBuilder::ctrl_target_flags`): the ASCII bytes
/// `glidefs\0` read as a little-endian `u64`. The kernel keeps `dev_info` from `ADD_DEV` and returns it from `GET_DEV_INFO` in every state (the field is "for
/// ublksrv internal use, invisible to ublk driver", `linux/ublk_cmd.h`), so a device glidefs added carries it from its `ADD_DEV` on, DEAD or not, with or
/// without a run-dir JSON. A device any other consumer added has some other value, in practice `0`.
pub const OWNER_MARK: u64 = 0x0073_6665_6469_6c67;

/// A device is glidefs's only when it carries [`OWNER_MARK`]: the device's name is not a signal (a control handle opened by id has no name, so every device
/// reads as `none`), and neither is a missing marker.
pub open spec fn owned_spec(mark: u64) -> bool {
    mark == OWNER_MARK
}

pub fn bytes_eq(a: &[u8], b: &[u8]) -> (r: bool)
    ensures
        r == (a@ == b@),
{
    if a.len() != b.len() {
        return false;
    }
    let mut i: usize = 0;
    while i < a.len()
        invariant
            a.len() == b.len(),
            0 <= i <= a.len(),
            forall|j: int| 0 <= j < i ==> a@[j] == b@[j],
        decreases a.len() - i,
    {
        if a[i] != b[i] {
            return false;
        }
        i += 1;
    }
    proof {
        assert(a@ =~= b@);
    }
    true
}

#[cfg(not(feature = "mut_scan_unmarked_is_owned"))]
pub fn owned(mark: u64) -> (r: bool)
    ensures
        r == owned_spec(mark),
{
    mark == OWNER_MARK
}

/// Mutation: a device with no marker (the old `none` name, which every device read as) is taken for glidefs's.
#[cfg(feature = "mut_scan_unmarked_is_owned")]
pub fn owned(mark: u64) -> (r: bool)
    ensures
        r == owned_spec(mark),
{
    mark == OWNER_MARK || mark == 0
}

// ---- add_device ----

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Add {
    /// Take over the parked device in place.
    Recover,
    /// No device to take over: register a new one.
    Register,
    /// A parked glidefs device is at the id and its record cannot be read: neither recovered nor replaced.
    Hold,
}

pub open spec fn add_verdict_spec(mark: u64, state: u32, recorded: Option<Seq<u8>>, wanted: Seq<u8>) -> Add {
    if !(owned_spec(mark) && state == QUIESCED) {
        Add::Register
    } else if recorded == Some(wanted) {
        Add::Recover
    } else if recorded is None && !cfg!(feature = "mut_add_replaces_unnamed") {
        Add::Hold
    } else {
        Add::Register
    }
}

/// `mark`, `state`: the kernel device at the export's persisted id; `recorded`: the export its run-dir JSON names (none if unreadable);
/// `wanted`: the export being added.
#[cfg(not(feature = "mut_dv4_today"))]
pub fn add_verdict(mark: u64, state: u32, recorded: Option<&[u8]>, wanted: &[u8]) -> (r: Add)
    ensures
        r == add_verdict_spec(mark, state, match recorded { Some(x) => Some(x@), None => None }, wanted@),
        r is Recover ==> owned_spec(mark) && state == QUIESCED && recorded is Some && recorded.unwrap()@ == wanted@,
{
    let o = owned(mark);
    if o && state == QUIESCED {
        match recorded {
            Some(x) => {
                if bytes_eq(x, wanted) { Add::Recover } else { Add::Register }
            },
            // Today (`mut_add_replaces_unnamed`): a second device is added beside the one the guest holds.
            None => if cfg!(feature = "mut_add_replaces_unnamed") { Add::Register } else { Add::Hold },
        }
    } else {
        Add::Register
    }
}

/// Mutation (today's `ublk/mod.rs:461`): only the device's name and state are checked, never the export it records.
#[cfg(feature = "mut_dv4_today")]
pub fn add_verdict(mark: u64, state: u32, recorded: Option<&[u8]>, wanted: &[u8]) -> (r: Add)
    ensures
        r == add_verdict_spec(mark, state, match recorded { Some(x) => Some(x@), None => None }, wanted@),
        r is Recover ==> owned_spec(mark) && state == QUIESCED && recorded is Some && recorded.unwrap()@ == wanted@,
{
    if owned(mark) && state == QUIESCED { Add::Recover } else { Add::Register }
}

pub proof fn thm_a_device_is_recovered_onto_an_export_only_when_it_is_glidefs_quiesced_and_records_that_export(
    mark: u64,
    state: u32,
    recorded: Option<Seq<u8>>,
    wanted: Seq<u8>,
)
    ensures
        add_verdict_spec(mark, state, recorded, wanted) == Add::Recover ==> {
            &&& owned_spec(mark)
            &&& state == QUIESCED
            &&& recorded == Some(wanted)
        },
        // Liveness partner: the device that is glidefs's, parked, and records this export is recovered.
        (owned_spec(mark) && state == QUIESCED && recorded == Some(wanted)) ==> add_verdict_spec(mark, state, recorded, wanted) == Add::Recover,
        // Nothing is added beside a parked glidefs device whose record cannot be read.
        (owned_spec(mark) && state == QUIESCED && recorded is None) ==> add_verdict_spec(mark, state, recorded, wanted) == Add::Hold,
        // Only a parked glidefs device holds an add back; a readable record never does (the hold ends once the record can be read).
        add_verdict_spec(mark, state, recorded, wanted) == Add::Hold ==> owned_spec(mark) && state == QUIESCED && recorded is None,
{
}

// ---- the startup scan ----

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scan {
    /// Not provably glidefs's (no [`OWNER_MARK`]): never touched; the shell logs and counts it.
    Foreign,
    /// Leave the device alone: glidefs's, but `LIVE`, already held by a registered export, or parked for an export the node owes.
    Skip,
    /// A parked glidefs device whose record cannot be read: whose disk it is is not known. Left alone; the shell logs an error and counts it.
    Unknown,
    /// A device nothing will ever serve: delete it.
    Kill,
    /// Recover it onto the export it records.
    Recover,
}

pub open spec fn scan_verdict_spec(mark: u64, state: u32, placed: bool, registered: bool, named: bool, owed: bool) -> Scan {
    if !owned_spec(mark) {
        Scan::Foreign
    } else if registered || !(state == DEAD || state == QUIESCED) {
        Scan::Skip
    } else if state == DEAD {
        Scan::Kill
    } else if placed {
        Scan::Recover
    } else if !named {
        Scan::Unknown
    } else if owed {
        Scan::Skip
    } else {
        Scan::Kill
    }
}

/// `placed`: the run file names an export and the router has a handler for it; `registered`: that export already has a device (or this process
/// holds one for it); `named`: the run file was read and names an export; `owed`: the node still owes that export (withheld, resizing, or in its
/// device map, which a detach or a purge removes it from).
/// A `DEAD` device (added, never started, or stopped: a reservation dropped at shutdown) has no disk anyone holds. A `QUIESCED` one (its daemon
/// died under `UBLK_F_USER_RECOVERY`) is a guest's open disk: it is deleted only when it names an export nobody here owes.
#[cfg(not(feature = "mut_scan_ignores_ownership"))]
#[cfg(not(feature = "mut_scan_skips_dead"))]
#[cfg(not(feature = "mut_scan_reclaims_owed"))]
#[cfg(not(feature = "mut_scan_reclaims_unnamed"))]
pub fn scan_verdict(mark: u64, state: u32, placed: bool, registered: bool, named: bool, owed: bool) -> (r: Scan)
    ensures
        r == scan_verdict_spec(mark, state, placed, registered, named, owed),
        (r is Foreign) == !owned_spec(mark),
        r is Kill ==> owned_spec(mark) && !registered && (state == DEAD || state == QUIESCED) && (state == QUIESCED ==> named && !owed && !placed),
        r is Recover ==> owned_spec(mark) && state == QUIESCED && placed && !registered,
{
    if !owned(mark) {
        Scan::Foreign
    } else if registered || !(state == DEAD || state == QUIESCED) {
        Scan::Skip
    } else if state == DEAD {
        Scan::Kill
    } else if placed {
        Scan::Recover
    } else if !named {
        Scan::Unknown
    } else if owed {
        Scan::Skip
    } else {
        Scan::Kill
    }
}

/// Bite-test mutation: a non-QUIESCED device is skipped, so a `DEAD` one a dropped reservation left is never reclaimed.
#[cfg(feature = "mut_scan_skips_dead")]
pub fn scan_verdict(mark: u64, state: u32, placed: bool, registered: bool, named: bool, owed: bool) -> (r: Scan)
    ensures
        r == scan_verdict_spec(mark, state, placed, registered, named, owed),
        (r is Foreign) == !owned_spec(mark),
        r is Kill ==> owned_spec(mark) && !registered && (state == DEAD || state == QUIESCED) && (state == QUIESCED ==> named && !owed && !placed),
        r is Recover ==> owned_spec(mark) && state == QUIESCED && placed && !registered,
{
    if !owned(mark) {
        Scan::Foreign
    } else if registered || state != QUIESCED {
        Scan::Skip
    } else if placed {
        Scan::Recover
    } else if !named {
        Scan::Unknown
    } else if owed {
        Scan::Skip
    } else {
        Scan::Kill
    }
}

/// Bite-test mutation: a device is judged on its recorded export alone.
#[cfg(feature = "mut_scan_ignores_ownership")]
pub fn scan_verdict(mark: u64, state: u32, placed: bool, registered: bool, named: bool, owed: bool) -> (r: Scan)
    ensures
        r == scan_verdict_spec(mark, state, placed, registered, named, owed),
        (r is Foreign) == !owned_spec(mark),
        r is Kill ==> owned_spec(mark) && !registered && (state == DEAD || state == QUIESCED) && (state == QUIESCED ==> named && !owed && !placed),
        r is Recover ==> owned_spec(mark) && state == QUIESCED && placed && !registered,
{
    if registered || !(state == DEAD || state == QUIESCED) {
        Scan::Skip
    } else if state == DEAD {
        Scan::Kill
    } else if placed {
        Scan::Recover
    } else if !named {
        Scan::Unknown
    } else if owed {
        Scan::Skip
    } else {
        Scan::Kill
    }
}

/// Bite-test mutation: a parked device whose export is owed is deleted.
#[cfg(feature = "mut_scan_reclaims_owed")]
pub fn scan_verdict(mark: u64, state: u32, placed: bool, registered: bool, named: bool, owed: bool) -> (r: Scan)
    ensures
        r == scan_verdict_spec(mark, state, placed, registered, named, owed),
        (r is Foreign) == !owned_spec(mark),
        r is Kill ==> owned_spec(mark) && !registered && (state == DEAD || state == QUIESCED) && (state == QUIESCED ==> named && !owed && !placed),
        r is Recover ==> owned_spec(mark) && state == QUIESCED && placed && !registered,
{
    if !owned(mark) {
        Scan::Foreign
    } else if registered || !(state == DEAD || state == QUIESCED) {
        Scan::Skip
    } else if state == DEAD {
        Scan::Kill
    } else if placed {
        Scan::Recover
    } else if !named {
        Scan::Unknown
    } else {
        Scan::Kill
    }
}

/// Today: a parked device whose run file cannot be read is deleted as if nobody owned it.
#[cfg(feature = "mut_scan_reclaims_unnamed")]
pub fn scan_verdict(mark: u64, state: u32, placed: bool, registered: bool, named: bool, owed: bool) -> (r: Scan)
    ensures
        r == scan_verdict_spec(mark, state, placed, registered, named, owed),
        (r is Foreign) == !owned_spec(mark),
        r is Kill ==> owned_spec(mark) && !registered && (state == DEAD || state == QUIESCED) && (state == QUIESCED ==> named && !owed && !placed),
        r is Recover ==> owned_spec(mark) && state == QUIESCED && placed && !registered,
{
    if !owned(mark) {
        Scan::Foreign
    } else if registered || !(state == DEAD || state == QUIESCED) {
        Scan::Skip
    } else if state == DEAD {
        Scan::Kill
    } else if placed {
        Scan::Recover
    } else if owed {
        Scan::Skip
    } else {
        Scan::Kill
    }
}

pub proof fn thm_a_scan_deletes_a_parked_device_only_when_it_names_an_export_nobody_owes(
    mark: u64,
    state: u32,
    placed: bool,
    registered: bool,
    named: bool,
    owed: bool,
)
    ensures
        scan_verdict_spec(mark, state, placed, registered, named, owed) == Scan::Kill
            ==> owned_spec(mark) && !registered && (state == DEAD || (state == QUIESCED && named && !owed && !placed)),
        scan_verdict_spec(mark, state, placed, registered, named, owed) == Scan::Recover ==> {
            &&& owned_spec(mark)
            &&& state == QUIESCED
            &&& placed
            &&& !registered
        },
        // A device that does not carry glidefs's marker is reported foreign and nothing else (never stopped, deleted or recovered), and one that does is not.
        (scan_verdict_spec(mark, state, placed, registered, named, owed) == Scan::Foreign) <==> !owned_spec(mark),
        // Liveness partner: a glidefs device that is DEAD, or parked for a named export that was purged or detached, and that no export holds,
        // is reclaimed.
        (owned_spec(mark) && !registered && (state == DEAD || (state == QUIESCED && named && !placed && !owed)))
            ==> scan_verdict_spec(mark, state, placed, registered, named, owed) == Scan::Kill,
        // Liveness partner of leaving it parked: every later scan that has a handler for its export and holds no device for it takes it again
        // (fairness: the retry runs while the export is withheld, and a recovery that can succeed eventually does).
        (owned_spec(mark) && state == QUIESCED && placed && !registered)
            ==> scan_verdict_spec(mark, state, placed, registered, named, owed) == Scan::Recover,
{
}

/// The sweep's re-check, run on a fresh `GET_DEV_INFO` immediately before `STOP_DEV`/`DEL_DEV`: a device id the scan chose to reclaim may since have been
/// freed and reused. `mark`, `state`: the device now at that id; `ours_now`: its `ublksrv_pid` is this process (an add of ours is building it).
pub open spec fn reclaim_verdict_spec(mark: u64, state: u32, ours_now: bool) -> bool {
    owned_spec(mark) && (state == DEAD || state == QUIESCED) && !ours_now
}

#[cfg(not(feature = "mut_reclaim_skips_recheck"))]
pub fn reclaim_verdict(mark: u64, state: u32, ours_now: bool) -> (r: bool)
    ensures
        r == reclaim_verdict_spec(mark, state, ours_now),
        r ==> owned_spec(mark) && (state == DEAD || state == QUIESCED) && !ours_now,
{
    owned(mark) && (state == DEAD || state == QUIESCED) && !ours_now
}

/// Mutation: the sweep deletes the id it probed without looking again.
#[cfg(feature = "mut_reclaim_skips_recheck")]
pub fn reclaim_verdict(mark: u64, state: u32, ours_now: bool) -> (r: bool)
    ensures
        r == reclaim_verdict_spec(mark, state, ours_now),
        r ==> owned_spec(mark) && (state == DEAD || state == QUIESCED) && !ours_now,
{
    true
}

pub proof fn thm_a_reclaim_deletes_only_a_device_that_is_still_glidefss_and_not_being_built_by_this_process(
    mark: u64,
    state: u32,
    ours_now: bool,
)
    ensures
        reclaim_verdict_spec(mark, state, ours_now) ==> owned_spec(mark) && (state == DEAD || state == QUIESCED) && !ours_now,
        // Liveness partner: a marked DEAD or QUIESCED device another process left is reclaimed.
        (owned_spec(mark) && (state == DEAD || state == QUIESCED) && !ours_now) ==> reclaim_verdict_spec(mark, state, ours_now),
{
}

// ---- a build that failed ----

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Undo {
    /// The device this build added: stop and delete it.
    Delete,
    /// A parked device this build was recovering: never stopped or deleted.
    Keep,
}

pub open spec fn after_failed_build_spec(recovering: bool) -> Undo {
    if recovering { Undo::Keep } else { Undo::Delete }
}

/// `recovering`: the build that failed (or panicked) was the recovery of a parked device, not an `ADD_DEV`.
#[cfg(not(feature = "mut_failed_recover_deletes"))]
pub fn after_failed_build(recovering: bool) -> (r: Undo)
    ensures
        r == after_failed_build_spec(recovering),
        recovering ==> r == Undo::Keep,
        !recovering ==> r == Undo::Delete,
{
    if recovering { Undo::Keep } else { Undo::Delete }
}

/// Today: a recovery that failed after `START_USER_RECOVERY` deletes the running guest's disk, as a failed add does.
#[cfg(feature = "mut_failed_recover_deletes")]
pub fn after_failed_build(recovering: bool) -> (r: Undo)
    ensures
        r == after_failed_build_spec(recovering),
        recovering ==> r == Undo::Keep,
        !recovering ==> r == Undo::Delete,
{
    Undo::Delete
}

// ---- a control command's result ----

pub const EBUSY: i32 = 16;
pub const NEG_EBUSY: i32 = -16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ctrl {
    /// The command completed.
    Done,
    /// The device was busy: ask again after waiting.
    Retry,
    /// The command failed.
    Failed,
}

pub open spec fn ctrl_verdict_spec(res: i32, waited_ms: u32, budget_ms: u32) -> Ctrl {
    if res >= 0 {
        Ctrl::Done
    } else if res == NEG_EBUSY && waited_ms < budget_ms {
        Ctrl::Retry
    } else {
        Ctrl::Failed
    }
}

/// `res`: the command's CQE result; `waited_ms` of `budget_ms` already spent waiting out a busy device (a command that does not wait, every
/// command but `START_USER_RECOVERY`, has a budget of 0).
#[cfg(not(feature = "mut_dv10_today"))]
pub fn ctrl_verdict(res: i32, waited_ms: u32, budget_ms: u32) -> (r: Ctrl)
    ensures
        r == ctrl_verdict_spec(res, waited_ms, budget_ms),
        r is Done ==> res >= 0,
        r is Retry ==> res == NEG_EBUSY && waited_ms < budget_ms,
{
    if res >= 0 {
        Ctrl::Done
    } else if res == NEG_EBUSY && waited_ms < budget_ms {
        Ctrl::Retry
    } else {
        Ctrl::Failed
    }
}

/// Mutation (today's `ctrl.rs:1515`): `-EBUSY` is success for every command.
#[cfg(feature = "mut_dv10_today")]
pub fn ctrl_verdict(res: i32, waited_ms: u32, budget_ms: u32) -> (r: Ctrl)
    ensures
        r == ctrl_verdict_spec(res, waited_ms, budget_ms),
        r is Done ==> res >= 0,
        r is Retry ==> res == NEG_EBUSY && waited_ms < budget_ms,
{
    if res >= 0 || res == NEG_EBUSY {
        Ctrl::Done
    } else {
        Ctrl::Failed
    }
}

pub proof fn thm_a_control_command_succeeds_only_on_a_non_negative_result(res: i32, waited_ms: u32, budget_ms: u32)
    ensures
        ctrl_verdict_spec(res, waited_ms, budget_ms) == Ctrl::Done <==> res >= 0,
        // A command is retried only when it is busy and its wait is under budget.
        ctrl_verdict_spec(res, waited_ms, budget_ms) == Ctrl::Retry ==> res == NEG_EBUSY && waited_ms < budget_ms,
{
}

/// Liveness partner: a busy command with budget left retries; and every retry spends a positive wait, so the retries end
/// (the ranking is the budget left, `budget_ms - waited_ms`, and it falls by `unit_ms` on each retry).
pub proof fn thm_a_busy_command_under_budget_retries_and_the_wait_is_bounded(waited_ms: u32, budget_ms: u32, unit_ms: u32)
    requires
        waited_ms < budget_ms,
        unit_ms > 0,
    ensures
        ctrl_verdict_spec(NEG_EBUSY, waited_ms, budget_ms) == Ctrl::Retry,
        // After the retry's wait the budget left is strictly smaller (or the wait overshoots the budget, which then refuses).
        (waited_ms as int + unit_ms as int) <= (u32::MAX as int) ==> (budget_ms as int - (waited_ms as int + unit_ms as int)) < (budget_ms as int - waited_ms as int),
        (waited_ms as int + unit_ms as int) >= budget_ms as int && (waited_ms as int + unit_ms as int) <= (u32::MAX as int)
            ==> ctrl_verdict_spec(NEG_EBUSY, (waited_ms + unit_ms) as u32, budget_ms) == Ctrl::Failed,
{
}

// ---- the legacy opcode and the id hint ----

pub const EINVAL: i32 = 22;
pub const NEG_EINVAL: i32 = -22;
pub const NEG_EOPNOTSUPP: i32 = -95;
pub const EEXIST: i32 = 17;
pub const NEG_EEXIST: i32 = -17;
/// Ask the kernel for any free device id.
pub const ANY_ID: i32 = -1;

pub open spec fn legacy_retry_spec(res: i32) -> bool {
    if cfg!(feature = "mut_legacy_retries_any_error") {
        res < 0 && res != NEG_EBUSY
    } else {
        res == NEG_EOPNOTSUPP
    }
}

/// `res`: the result of the command with its ioctl-encoded opcode. True: ask again with the legacy opcode.
#[cfg(not(feature = "mut_legacy_retries_any_error"))]
pub fn legacy_retry(res: i32) -> (r: bool)
    ensures
        r == legacy_retry_spec(res),
{
    res == NEG_EOPNOTSUPP
}

/// Mutation (today's `ctrl.rs:1522`): every failure but `-EBUSY` is asked again with the legacy opcode.
#[cfg(feature = "mut_legacy_retries_any_error")]
pub fn legacy_retry(res: i32) -> (r: bool)
    ensures
        r == legacy_retry_spec(res),
{
    res < 0 && res != NEG_EBUSY
}

pub proof fn thm_only_an_unknown_opcode_is_retried_with_the_legacy_one(res: i32)
    ensures
        // Only `-EOPNOTSUPP` is asked again: no other result (a taken id, no memory, bad parameters, a busy device, success) is replaced by the retry's.
        legacy_retry_spec(res) ==> res == NEG_EOPNOTSUPP,
        // Liveness partner: the kernel's answer to an opcode it does not know is asked again with the legacy one.
        res == NEG_EOPNOTSUPP ==> legacy_retry_spec(res),
{
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AddId {
    /// The device was added.
    Done,
    /// The id asked for is taken: ask again for any id.
    AnyId,
    /// The add failed for a reason a different id does not change.
    Failed,
}

pub open spec fn add_id_after_spec(res: i32, asked_id: i32) -> AddId {
    if res >= 0 {
        AddId::Done
    } else if cfg!(feature = "mut_a_taken_id_is_fatal") {
        AddId::Failed
    } else if cfg!(feature = "mut_any_id_failure_asks_again") {
        AddId::AnyId
    } else if res == NEG_EEXIST && asked_id >= 0 {
        AddId::AnyId
    } else {
        AddId::Failed
    }
}

/// `res`: the `ADD_DEV` result; `asked_id`: the id it asked for (`-1`: any).
#[allow(clippy::if_same_then_else)] // verus! exec code: branches kept separate to mirror the spec
pub fn add_id_after(res: i32, asked_id: i32) -> (r: AddId)
    ensures
        r == add_id_after_spec(res, asked_id),
{
    if res >= 0 {
        AddId::Done
    } else if cfg!(feature = "mut_a_taken_id_is_fatal") {
        AddId::Failed
    } else if cfg!(feature = "mut_any_id_failure_asks_again") {
        AddId::AnyId
    } else if res == NEG_EEXIST && asked_id >= 0 {
        AddId::AnyId
    } else {
        AddId::Failed
    }
}

pub proof fn thm_a_taken_id_is_replaced_by_any_id_once(res: i32, asked_id: i32)
    ensures
        add_id_after_spec(res, asked_id) == AddId::Done <==> res >= 0,
        // Asked again only when a specific id was taken; and the second ask (any id) is never asked again, so there is at most one retry.
        add_id_after_spec(res, asked_id) == AddId::AnyId ==> res == NEG_EEXIST && asked_id >= 0,
        add_id_after_spec(res, ANY_ID) != AddId::AnyId,
        // Liveness partner: a taken specific id is replaced by any id.
        (res == NEG_EEXIST && asked_id >= 0) ==> add_id_after_spec(res, asked_id) == AddId::AnyId,
{
}

/// The go-ahead to remove a device's run-dir JSON (`<run dir>/<id>.json`): built only by [`run_file_removal`].
#[derive(PartialEq, Eq, Debug)]
pub struct RunFileRemoval {
    seal: (),
}

/// What ended a device's life as this handle sees it.
#[derive(PartialEq, Eq, Clone, Copy, Debug)]
pub enum RunEnd {
    /// The device is stopping. `for_add_dev`: this handle added it (a handle that did not add the device never removes the adder's file).
    Stopped { for_add_dev: bool },
    /// A delete command was answered `res`: the kernel took it when `res >= 0`; a failed delete keeps the file.
    Deleted { res: i32 },
}

pub open spec fn run_file_removal_spec(end: RunEnd) -> bool {
    match end {
        RunEnd::Stopped { for_add_dev } => for_add_dev,
        RunEnd::Deleted { res } => res >= 0,
    }
}

/// `Some` exactly when the file describes a daemon or device that is going away and this handle owns it.
#[cfg(not(feature = "mut_run_file_always_removed"))]
pub fn run_file_removal(end: RunEnd) -> (r: Option<RunFileRemoval>)
    ensures
        r.is_some() == run_file_removal_spec(end),
{
    let go = match end {
        RunEnd::Stopped { for_add_dev } => for_add_dev,
        RunEnd::Deleted { res } => res >= 0,
    };
    if go {
        Some(RunFileRemoval { seal: () })
    } else {
        None
    }
}

/// Mutation: every handle removes the run file when it stops, the adder's included.
#[cfg(feature = "mut_run_file_always_removed")]
pub fn run_file_removal(end: RunEnd) -> (r: Option<RunFileRemoval>)
    ensures
        r.is_some() == run_file_removal_spec(end),
{
    let go = match end {
        RunEnd::Stopped { for_add_dev: _ } => true,
        RunEnd::Deleted { res } => res >= 0,
    };
    if go {
        Some(RunFileRemoval { seal: () })
    } else {
        None
    }
}

pub proof fn thm_a_run_file_goes_only_with_its_device(end: RunEnd)
    ensures
        run_file_removal_spec(end) <==> match end {
            RunEnd::Stopped { for_add_dev } => for_add_dev,
            RunEnd::Deleted { res } => res >= 0,
        },
        // Liveness partner: an adder that stops, and a delete the kernel took, each remove the file.
        end == (RunEnd::Stopped { for_add_dev: true }) ==> run_file_removal_spec(end),
        forall|res: i32| res >= 0 ==> run_file_removal_spec(RunEnd::Deleted { res }),
{
}

} // verus!
