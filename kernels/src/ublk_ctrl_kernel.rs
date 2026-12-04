//! Which kernel ublk device a glidefs export may take over, and what a control command's result means, as pure functions proven with Verus.
//! Called by `ublk/mod.rs` (`add_device`, `recover_quiesced_devices`) and by `ublk-core`'s `ctrl.rs` (`ublk_err_to_result`, `start_user_recover`).
//!
//! * [`add_verdict`]: `add_device` recovers a parked device in place only if the device's name is `glidefs`, or `none` (a mid-startup orphan: ours by
//!   elimination, as the origin's probe has it), is `QUIESCED`, and its recorded export is the export being added. Anything else registers a new device.
//! * [`scan_verdict`]: the startup scan skips a device that is not glidefs's or not `QUIESCED` (it is serving, or another consumer's), kills
//!   only a `glidefs`- or `none`-named `QUIESCED` device it cannot place (no recorded export, or one with no handler), and recovers one onto the export it records
//!   only if that export is not already registered and has a handler.
//! * [`ctrl_verdict`]: a control command's result is `Done` only when non-negative. `-EBUSY` is `Retry` only for a command that may retry and
//!   only while its wait is under budget; it is never success.
//!
//! Theorems (the rows' whole text, no bound on names or retries):
//! * [`thm_a_device_is_recovered_onto_an_export_only_when_it_is_glidefs_quiesced_and_records_that_export`]
//! * [`thm_a_scan_kills_only_an_owned_quiesced_device_and_recovers_only_a_placeable_one`]
//! * [`thm_a_control_command_succeeds_only_on_a_non_negative_result`], with liveness [`thm_a_busy_command_under_budget_retries_and_the_wait_is_bounded`]
//!
//! Mutations (`scripts/verify-kernels.sh --features <m>` must go red): `mut_dv4_today` (the recorded export is never compared),
//! `mut_scan_ignores_ownership` (the scan judges a device on its recorded export alone: a foreign or serving device is killed or recovered),
//! `mut_dv10_today` (`-EBUSY` is success).

use vstd::prelude::*;

verus! {

/// `UBLK_S_DEV_QUIESCED`.
pub const QUIESCED: u32 = 2;

/// The device name glidefs registers: `glidefs`.
pub open spec fn glidefs_name() -> Seq<u8> {
    seq![103u8, 108u8, 105u8, 100u8, 101u8, 102u8, 115u8]
}

/// The name a device has before its target is set: `none`.
pub open spec fn orphan_name() -> Seq<u8> {
    seq![110u8, 111u8, 110u8, 101u8]
}

pub open spec fn owned_spec(name: Seq<u8>) -> bool {
    name == glidefs_name() || name == orphan_name()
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

pub fn owned(name: &[u8]) -> (r: bool)
    ensures
        r == owned_spec(name@),
{
    let g: [u8; 7] = [103, 108, 105, 100, 101, 102, 115];
    let n: [u8; 4] = [110, 111, 110, 101];
    proof {
        assert(g@ =~= glidefs_name());
        assert(n@ =~= orphan_name());
    }
    bytes_eq(name, g.as_slice()) || bytes_eq(name, n.as_slice())
}

// ---- add_device ----

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Add {
    /// Take over the parked device in place.
    Recover,
    /// No device to take over: register a new one.
    Register,
}

pub open spec fn add_verdict_spec(name: Seq<u8>, state: u32, recorded: Option<Seq<u8>>, wanted: Seq<u8>) -> Add {
    if owned_spec(name) && state == QUIESCED && recorded == Some(wanted) { Add::Recover } else { Add::Register }
}

/// `name`, `state`: the kernel device at the export's persisted id; `recorded`: the export its run-dir JSON names (none if unreadable);
/// `wanted`: the export being added.
#[cfg(not(feature = "mut_dv4_today"))]
pub fn add_verdict(name: &[u8], state: u32, recorded: Option<&[u8]>, wanted: &[u8]) -> (r: Add)
    ensures
        r == add_verdict_spec(name@, state, match recorded { Some(x) => Some(x@), None => None }, wanted@),
        r is Recover ==> owned_spec(name@) && state == QUIESCED && recorded is Some && recorded.unwrap()@ == wanted@,
{
    let o = owned(name);
    if o && state == QUIESCED {
        match recorded {
            Some(x) => {
                if bytes_eq(x, wanted) { Add::Recover } else { Add::Register }
            },
            None => Add::Register,
        }
    } else {
        Add::Register
    }
}

/// Mutation (today's `ublk/mod.rs:461`): only the device's name and state are checked, never the export it records.
#[cfg(feature = "mut_dv4_today")]
pub fn add_verdict(name: &[u8], state: u32, recorded: Option<&[u8]>, wanted: &[u8]) -> (r: Add)
    ensures
        r == add_verdict_spec(name@, state, match recorded { Some(x) => Some(x@), None => None }, wanted@),
        r is Recover ==> owned_spec(name@) && state == QUIESCED && recorded is Some && recorded.unwrap()@ == wanted@,
{
    if owned(name) && state == QUIESCED { Add::Recover } else { Add::Register }
}

pub proof fn thm_a_device_is_recovered_onto_an_export_only_when_it_is_glidefs_quiesced_and_records_that_export(
    name: Seq<u8>,
    state: u32,
    recorded: Option<Seq<u8>>,
    wanted: Seq<u8>,
)
    ensures
        add_verdict_spec(name, state, recorded, wanted) == Add::Recover ==> {
            &&& owned_spec(name)
            &&& state == QUIESCED
            &&& recorded == Some(wanted)
        },
        // Liveness partner: the device that is glidefs's, parked, and records this export is recovered.
        (owned_spec(name) && state == QUIESCED && recorded == Some(wanted)) ==> add_verdict_spec(name, state, recorded, wanted) == Add::Recover,
{
}

// ---- the startup scan ----

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scan {
    /// Leave the device alone.
    Skip,
    /// A parked glidefs device nothing can serve: delete it.
    Kill,
    /// Recover it onto the export it records.
    Recover,
}

pub open spec fn scan_verdict_spec(name: Seq<u8>, state: u32, placed: bool, registered: bool) -> Scan {
    if !owned_spec(name) || state != QUIESCED {
        Scan::Skip
    } else if registered {
        Scan::Skip
    } else if !placed {
        Scan::Kill
    } else {
        Scan::Recover
    }
}

/// `placed`: the run-dir JSON names an export and the router has a handler for it; `registered`: that export already has a device.
#[cfg(not(feature = "mut_scan_ignores_ownership"))]
pub fn scan_verdict(name: &[u8], state: u32, placed: bool, registered: bool) -> (r: Scan)
    ensures
        r == scan_verdict_spec(name@, state, placed, registered),
        r is Kill ==> owned_spec(name@) && state == QUIESCED,
        r is Recover ==> owned_spec(name@) && state == QUIESCED && placed && !registered,
{
    if !owned(name) || state != QUIESCED {
        Scan::Skip
    } else if registered {
        Scan::Skip
    } else if !placed {
        Scan::Kill
    } else {
        Scan::Recover
    }
}

/// Bite-test mutation (not today's behaviour: origin `ublk/mod.rs:578-590` skips these devices in the shell before classifying, so the
/// proof goes through for today's scan): a device is judged on its recorded export alone.
#[cfg(feature = "mut_scan_ignores_ownership")]
pub fn scan_verdict(name: &[u8], state: u32, placed: bool, registered: bool) -> (r: Scan)
    ensures
        r == scan_verdict_spec(name@, state, placed, registered),
        r is Kill ==> owned_spec(name@) && state == QUIESCED,
        r is Recover ==> owned_spec(name@) && state == QUIESCED && placed && !registered,
{
    if registered {
        Scan::Skip
    } else if !placed {
        Scan::Kill
    } else {
        Scan::Recover
    }
}

pub proof fn thm_a_scan_kills_only_an_owned_quiesced_device_and_recovers_only_a_placeable_one(
    name: Seq<u8>,
    state: u32,
    placed: bool,
    registered: bool,
)
    ensures
        scan_verdict_spec(name, state, placed, registered) == Scan::Kill ==> owned_spec(name) && state == QUIESCED,
        scan_verdict_spec(name, state, placed, registered) == Scan::Recover ==> {
            &&& owned_spec(name)
            &&& state == QUIESCED
            &&& placed
            &&& !registered
        },
        // Liveness partner: a glidefs parked device that records an unregistered export with a handler is recovered.
        (owned_spec(name) && state == QUIESCED && placed && !registered)
            ==> scan_verdict_spec(name, state, placed, registered) == Scan::Recover,
{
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

} // verus!
