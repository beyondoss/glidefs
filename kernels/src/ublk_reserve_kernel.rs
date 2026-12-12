//! Adding a ublk device in three steps, so the slow kernel work runs outside the server's lock: reserve, register, commit. Pure functions, proven with Verus.
//! Called by `glidefs`'s `ublk/mod.rs` (`UblkServer::reserve_device`, `commit_device`, `take_device`).
//!
//! * Reserve, under the lock: the name's table entry must be `Absent`, and its queue slots must fit ([`reserve`], which is `ublk_admit_kernel::admit` plus
//!   the name check). A grant inserts a `Pending` entry and counts its `need` slots as held at once, so the 507 stays exact while the kernel work is
//!   still running.
//! * Register, outside the lock: `ADD_DEV`, `SET_PARAMS`, `START_DEV`, the queue threads. No decision lives here.
//! * Commit, under the lock ([`settle`]): the register's outcome meets the entry it reserved. A device whose entry is `Pending` becomes `Live`; a failed
//!   register gives its reservation back. A device that finds no `Pending` entry (the server was replaced under it) is never published: it is torn down.
//! * Delete ([`delete_action`]): `Live` is taken, `Absent` is already done, `Pending` is waited for (the register's commit settles it, then the delete
//!   sees `Live` or `Absent`). A delete that returned has no device behind it, and one name never holds two devices.
//!
//! Theorems (the rows' whole text, no bound on the counters):
//! * [`thm_a_name_is_reserved_only_when_absent_and_its_slots_fit`]: `reserve` is `Granted` only for an `Absent` entry with `held + need <= capacity`; a taken
//!   name is `Taken` whatever the room (one device per name), a full pool is `Full`; liveness: an absent name that fits is granted.
//! * [`thm_a_device_is_published_only_under_its_own_reservation`]: every reservation carries a token minted at reserve (`own` is "the `Pending` entry holds
//!   this register's token"). `settle` is `Publish` only for a successful register under a `Pending` entry with its own token, and `TearDown` for a
//!   successful register under any other entry (none, a device, or another add's reservation); liveness: a successful register under its own `Pending` publishes.
//! * [`thm_a_failed_register_releases_its_reservation`]: a failed register under `Pending` is `Release`, its slots leave the held count (`held_after`),
//!   and the entry is `Absent` again; a failed register under any other entry changes nothing (it never frees another device's slots).
//! * [`thm_no_name_stays_pending`]: settling a register's own reservation (either outcome) leaves the entry non-`Pending`; `recover_may_insert` is true exactly
//!   for an `Absent` name (a recovery never lands on a reservation)). Liveness: an absent name accepts a recovery.
//! * [`thm_a_wait_is_bounded`]: a delete or a server swap waiting for a register or a teardown (`wait_step`) proceeds with nothing in the way, waits below
//!   `WAIT_DEADLINE_MS`, and fails loudly at it: no wait is unbounded and none gives up early.
//! * [`thm_a_register_and_a_flush_are_bounded`]: the caller of a register and of the device-map write after it waits at most [`deadline_step`] of one deadline
//!   (`WAIT_DEADLINE_MS`) and then fails loudly. It proves the time bound only, not what becomes of the device (that is the next theorem).
//! * [`thm_a_late_register_never_publishes_and_holds_its_name`]: while a register has not returned, [`late_step`] is `Hold` (its name stays reserved); `Release`
//!   and `TearDownRelease` need a returned register whose caller gave up; no step for a caller that gave up is `Deliver`, so a device returned to nobody is
//!   torn down, never published; a returned register is never held (liveness).
//! * [`thm_held_slots_never_exceed_capacity`]: from `held <= capacity`, a grant, a publish and a release each leave `held <= capacity`.
//! * [`thm_a_delete_never_passes_a_pending_name`]: `delete_action` is `Wait` exactly for `Pending`, `Take` exactly for `Live`; liveness: `settle` always
//!   leaves the entry non-`Pending`, so the wait ends.
//!
//! Mutations (`scripts/verify-kernels.sh --features <m>` must go red, and `tests/ublk_reserve.rs` fail):
//! `mut_register_under_no_reservation` (a successful register is published whatever the entry), `mut_publish_under_other_reservation` (another add's
//! reservation counts as the register's own), `mut_recover_ignores_reservation` (a recovery inserts over a reservation), `mut_wait_never_gives_up` (a delete or swap waits for ever), `mut_wait_ignores_deadline` (a register or a map write waits for ever), `mut_release_before_late_register_returns` (an abandoned register's name is released while the register still runs), `mut_failed_register_keeps_slots` (a failed register
//! keeps its reservation), `mut_delete_ignores_pending` (a delete finding `Pending` reports nothing to do, so the device is published after it).

use vstd::prelude::*;

verus! {

/// What the server's table holds for one export name.
#[derive(PartialEq, Eq, Clone, Copy, Debug)]
pub enum Entry {
    /// No device and no reservation.
    Absent,
    /// A reservation: its register is running outside the lock.
    Pending,
    /// A published device.
    Live,
    /// A device taken out of the table whose teardown is still running (`STOP_DEV`, `DEL_DEV`): the name is not free until it ends.
    Closing,
}

/// The answer to a reservation request.
#[derive(PartialEq, Eq, Clone, Copy, Debug)]
pub enum Reserve {
    /// Insert `Pending` and count `need` slots as held.
    Granted,
    /// The name already has a device or a reservation.
    Taken,
    /// The slots do not fit: a typed 507 before any kernel device exists.
    Full,
}

pub open spec fn reserve_spec(entry: Entry, held: u64, need: u64, capacity: u64) -> Reserve {
    if entry != Entry::Absent {
        Reserve::Taken
    } else if need <= capacity && held <= capacity - need {
        Reserve::Granted
    } else {
        Reserve::Full
    }
}

/// `held`: slots of live devices, of reservations, and of devices still being torn down; `capacity`: the pool's slots (`u64::MAX` when nothing bounds it).
#[cfg(not(any(feature = "mut_reserve_grants_a_taken_name", feature = "mut_reserve_overcommits")))]
pub fn reserve(entry: Entry, held: u64, need: u64, capacity: u64) -> (r: Reserve)
    ensures
        r == reserve_spec(entry, held, need, capacity),
{
    match entry {
        Entry::Absent => if need <= capacity && held <= capacity - need { Reserve::Granted } else { Reserve::Full },
        _ => Reserve::Taken,
    }
}

/// Mutation: a name that has a device or a reservation is granted again when the slots fit (one device per name is lost).
#[cfg(feature = "mut_reserve_grants_a_taken_name")]
pub fn reserve(entry: Entry, held: u64, need: u64, capacity: u64) -> (r: Reserve)
    ensures
        r == reserve_spec(entry, held, need, capacity),
{
    if need <= capacity && held <= capacity - need { Reserve::Granted } else { Reserve::Full }
}

/// Mutation: the room check admits a grant that overruns the pool by up to `need` slots (`held <= capacity` instead of `held + need <= capacity`).
#[cfg(all(feature = "mut_reserve_overcommits", not(feature = "mut_reserve_grants_a_taken_name")))]
pub fn reserve(entry: Entry, held: u64, need: u64, capacity: u64) -> (r: Reserve)
    ensures
        r == reserve_spec(entry, held, need, capacity),
{
    match entry {
        Entry::Absent => if held <= capacity { Reserve::Granted } else { Reserve::Full },
        _ => Reserve::Taken,
    }
}

/// What the commit does with a register's outcome.
#[derive(PartialEq, Eq, Clone, Copy, Debug)]
pub enum Settle {
    /// The entry becomes `Live`; the reserved slots are the device's.
    Publish,
    /// The device was built but nothing reserves it: take it down, publish nothing.
    TearDown,
    /// The register failed: remove the `Pending` entry and give its slots back.
    Release,
    /// The register failed and holds nothing here: leave the table alone.
    Nothing,
}

/// `own`: the `Pending` entry carries the token this register's reservation minted (it is this register's own, not another add's reservation of the name).
pub open spec fn settle_spec(entry: Entry, own: bool, registered: bool) -> Settle {
    let mine = entry == Entry::Pending && own;
    if registered {
        if mine { Settle::Publish } else { Settle::TearDown }
    } else {
        if mine { Settle::Release } else { Settle::Nothing }
    }
}

/// `entry`: what the table holds for the name at commit; `own`: that entry is `Pending` under this register's own token; `registered`: the kernel device is up.
#[cfg(not(any(feature = "mut_register_under_no_reservation", feature = "mut_failed_register_keeps_slots", feature = "mut_publish_under_other_reservation")))]
#[allow(clippy::collapsible_else_if)] // verus! exec code: keep the form Verus verifies
pub fn settle(entry: Entry, own: bool, registered: bool) -> (r: Settle)
    ensures
        r == settle_spec(entry, own, registered),
{
    let mine = match entry { Entry::Pending => own, _ => false };
    if registered {
        if mine { Settle::Publish } else { Settle::TearDown }
    } else {
        if mine { Settle::Release } else { Settle::Nothing }
    }
}

/// Mutation: a built device is published whatever the entry.
#[cfg(feature = "mut_register_under_no_reservation")]
pub fn settle(entry: Entry, own: bool, registered: bool) -> (r: Settle)
    ensures
        r == settle_spec(entry, own, registered),
{
    let mine = match entry { Entry::Pending => own, _ => false };
    if registered {
        Settle::Publish
    } else {
        if mine { Settle::Release } else { Settle::Nothing }
    }
}

/// Mutation: a failed register leaves its reservation in place.
#[cfg(all(feature = "mut_failed_register_keeps_slots", not(feature = "mut_register_under_no_reservation")))]
pub fn settle(entry: Entry, own: bool, registered: bool) -> (r: Settle)
    ensures
        r == settle_spec(entry, own, registered),
{
    let mine = match entry { Entry::Pending => own, _ => false };
    if registered {
        if mine { Settle::Publish } else { Settle::TearDown }
    } else {
        Settle::Nothing
    }
}

/// Mutation: any `Pending` entry counts as this register's own (a device is published, or a reservation released, under another add's reservation).
#[cfg(all(feature = "mut_publish_under_other_reservation", not(feature = "mut_register_under_no_reservation"), not(feature = "mut_failed_register_keeps_slots")))]
pub fn settle(entry: Entry, own: bool, registered: bool) -> (r: Settle)
    ensures
        r == settle_spec(entry, own, registered),
{
    let mine = match entry { Entry::Pending => true, _ => false };
    if registered {
        if mine { Settle::Publish } else { Settle::TearDown }
    } else {
        if mine { Settle::Release } else { Settle::Nothing }
    }
}

/// The table's entry after a settle.
pub open spec fn entry_after(entry: Entry, s: Settle) -> Entry {
    match s {
        Settle::Publish => Entry::Live,
        Settle::Release => Entry::Absent,
        _ => entry,
    }
}

/// Held slots after a settle that carried `need` slots: a release gives them back, everything else leaves the count.
pub open spec fn held_after(held: u64, need: u64, s: Settle) -> int {
    match s {
        Settle::Release => held as int - need as int,
        _ => held as int,
    }
}

/// What a delete does when it meets the name's entry.
#[derive(PartialEq, Eq, Clone, Copy, Debug)]
pub enum Delete {
    /// Nothing is there: done.
    Nothing,
    /// A live device: take it and tear it down.
    Take,
    /// A register is running, or a teardown: wait for it to end, then look again (bounded by [`wait_step`]).
    Wait,
}

pub open spec fn delete_spec(entry: Entry) -> Delete {
    match entry {
        Entry::Absent => Delete::Nothing,
        Entry::Live => Delete::Take,
        Entry::Pending => Delete::Wait,
        Entry::Closing => Delete::Wait,
    }
}

#[cfg(not(feature = "mut_delete_ignores_pending"))]
pub fn delete_action(entry: Entry) -> (r: Delete)
    ensures
        r == delete_spec(entry),
{
    match entry {
        Entry::Absent => Delete::Nothing,
        Entry::Live => Delete::Take,
        Entry::Pending => Delete::Wait,
        Entry::Closing => Delete::Wait,
    }
}

/// Mutation: a delete that finds a reservation reports nothing to delete.
#[cfg(feature = "mut_delete_ignores_pending")]
pub fn delete_action(entry: Entry) -> (r: Delete)
    ensures
        r == delete_spec(entry),
{
    match entry {
        Entry::Live => Delete::Take,
        _ => Delete::Nothing,
    }
}

/// Whether a recovery (a restart's scan, a handoff successor's takeover) may insert a device it brought back for a name: only over an absent name. A name
/// with a device is already served; a name with a reservation has a register running that will publish its own.
#[cfg(not(feature = "mut_recover_ignores_reservation"))]
#[allow(clippy::match_like_matches_macro)] // verus! exec code: keep the match form Verus verifies
pub fn recover_may_insert(entry: Entry) -> (r: bool)
    ensures
        r == (entry == Entry::Absent),
{
    match entry { Entry::Absent => true, _ => false }
}

/// Mutation: a recovery inserts over a reservation.
#[cfg(feature = "mut_recover_ignores_reservation")]
pub fn recover_may_insert(entry: Entry) -> (r: bool)
    ensures
        r == (entry == Entry::Absent),
{
    match entry { Entry::Live => false, _ => true }
}

/// Longest a delete or a server swap waits for a register or a teardown to end, in ms.
pub const WAIT_DEADLINE_MS: u64 = 60000;

/// What a waiter does next.
#[derive(PartialEq, Eq, Clone, Copy, Debug)]
pub enum WaitStep {
    /// Nothing is in the way: go on.
    Proceed,
    /// Something is in the way and the deadline is not reached: wait for the next commit.
    Wait,
    /// Something is still in the way at the deadline: fail loudly (an error, never a hang or a silent go-on).
    GiveUp,
}

pub open spec fn wait_step_spec(blockers: u64, elapsed_ms: u64, deadline_ms: u64) -> WaitStep {
    if blockers == 0 {
        WaitStep::Proceed
    } else if elapsed_ms < deadline_ms {
        WaitStep::Wait
    } else {
        WaitStep::GiveUp
    }
}

/// `blockers`: registers running (for a swap: all of them; for a delete: 1 when the name is `Pending` or `Closing`, else 0).
#[cfg(not(feature = "mut_wait_never_gives_up"))]
pub fn wait_step(blockers: u64, elapsed_ms: u64, deadline_ms: u64) -> (r: WaitStep)
    ensures
        r == wait_step_spec(blockers, elapsed_ms, deadline_ms),
{
    if blockers == 0 {
        WaitStep::Proceed
    } else if elapsed_ms < deadline_ms {
        WaitStep::Wait
    } else {
        WaitStep::GiveUp
    }
}

/// Mutation: a waiter never gives up.
#[cfg(feature = "mut_wait_never_gives_up")]
pub fn wait_step(blockers: u64, elapsed_ms: u64, deadline_ms: u64) -> (r: WaitStep)
    ensures
        r == wait_step_spec(blockers, elapsed_ms, deadline_ms),
{
    if blockers == 0 {
        WaitStep::Proceed
    } else {
        WaitStep::Wait
    }
}

/// The verdict on a bounded wait.
#[derive(PartialEq, Eq, Clone, Copy, Debug)]
pub enum Deadline {
    /// Time is left: wait at most this many ms.
    Within(u64),
    /// The deadline is reached: the caller fails loudly now.
    Expired,
}

pub open spec fn deadline_step_spec(elapsed_ms: u64, deadline_ms: u64) -> Deadline {
    if elapsed_ms < deadline_ms { Deadline::Within((deadline_ms - elapsed_ms) as u64) } else { Deadline::Expired }
}

/// The caller of a register, and of the device-map write after it, waits on this one verdict: `Within(left)` or `Expired` (then it fails loudly).
#[cfg(not(feature = "mut_wait_ignores_deadline"))]
pub fn deadline_step(elapsed_ms: u64, deadline_ms: u64) -> (r: Deadline)
    ensures
        r == deadline_step_spec(elapsed_ms, deadline_ms),
{
    if elapsed_ms < deadline_ms { Deadline::Within(deadline_ms - elapsed_ms) } else { Deadline::Expired }
}

/// Mutation: the wait has no deadline.
#[cfg(feature = "mut_wait_ignores_deadline")]
pub fn deadline_step(elapsed_ms: u64, deadline_ms: u64) -> (r: Deadline)
    ensures
        r == deadline_step_spec(elapsed_ms, deadline_ms),
{
    Deadline::Within(u64::MAX)
}

/// What happens to a register at the moment it returns or its caller gives up.
#[derive(PartialEq, Eq, Clone, Copy, Debug)]
pub enum Late {
    /// The register has not returned and nobody waits for it: its name stays reserved (`Pending`), re-reservable by no one.
    Hold,
    /// The caller still waits: commit the result as usual.
    Deliver,
    /// The register returned a device after its caller gave up: delete it (it is never published), then release the name.
    TearDownRelease,
    /// The register returned a failure after its caller gave up: release the name.
    Release,
}

pub open spec fn late_step_spec(returned: bool, built: bool, waiting: bool) -> Late {
    if waiting {
        if returned { Late::Deliver } else { Late::Hold }
    } else if !returned {
        Late::Hold
    } else if built {
        Late::TearDownRelease
    } else {
        Late::Release
    }
}

/// `returned`: the register (its blocking thread included) has returned; `built`: it returned a device; `waiting`: its caller still waits for it.
#[cfg(not(feature = "mut_release_before_late_register_returns"))]
pub fn late_step(returned: bool, built: bool, waiting: bool) -> (r: Late)
    ensures
        r == late_step_spec(returned, built, waiting),
{
    if waiting {
        if returned { Late::Deliver } else { Late::Hold }
    } else if !returned {
        Late::Hold
    } else if built {
        Late::TearDownRelease
    } else {
        Late::Release
    }
}

/// Mutation: the name of an abandoned register is released while the register still runs.
#[cfg(feature = "mut_release_before_late_register_returns")]
pub fn late_step(returned: bool, built: bool, waiting: bool) -> (r: Late)
    ensures
        r == late_step_spec(returned, built, waiting),
{
    if waiting {
        if returned { Late::Deliver } else { Late::Hold }
    } else if built {
        Late::TearDownRelease
    } else {
        Late::Release
    }
}

pub proof fn thm_a_name_is_reserved_only_when_absent_and_its_slots_fit(entry: Entry, held: u64, need: u64, capacity: u64)
    ensures
        reserve_spec(entry, held, need, capacity) == Reserve::Granted ==> entry == Entry::Absent && held + need <= capacity,
        entry != Entry::Absent ==> reserve_spec(entry, held, need, capacity) == Reserve::Taken,
        entry == Entry::Absent && held + need > capacity ==> reserve_spec(entry, held, need, capacity) == Reserve::Full,
        // Liveness partner: an absent name that fits is granted.
        entry == Entry::Absent && held + need <= capacity ==> reserve_spec(entry, held, need, capacity) == Reserve::Granted,
{
}

pub proof fn thm_a_device_is_published_only_under_its_own_reservation(entry: Entry, own: bool, registered: bool)
    ensures
        settle_spec(entry, own, registered) == Settle::Publish ==> registered && entry == Entry::Pending && own,
        registered && !(entry == Entry::Pending && own) ==> settle_spec(entry, own, registered) == Settle::TearDown,
        // Liveness partner: a built device under its own reservation is published, and the entry it leaves is not `Pending`.
        registered && entry == Entry::Pending && own ==> settle_spec(entry, own, registered) == Settle::Publish,
        registered && entry == Entry::Pending && own ==> entry_after(entry, settle_spec(entry, own, registered)) == Entry::Live,
{
}

pub proof fn thm_a_failed_register_releases_its_reservation(entry: Entry, own: bool, held: u64, need: u64)
    requires
        entry == Entry::Pending && own ==> need <= held,
    ensures
        entry == Entry::Pending && own ==> settle_spec(entry, own, false) == Settle::Release,
        entry == Entry::Pending && own ==> entry_after(entry, settle_spec(entry, own, false)) == Entry::Absent,
        entry == Entry::Pending && own ==> held_after(held, need, settle_spec(entry, own, false)) == held as int - need as int,
        // A failed register that holds no reservation of its own frees nothing, and never another add's.
        !(entry == Entry::Pending && own) ==> settle_spec(entry, own, false) == Settle::Nothing,
        !(entry == Entry::Pending && own) ==> held_after(held, need, settle_spec(entry, own, false)) == held as int,
        !(entry == Entry::Pending && own) ==> entry_after(entry, settle_spec(entry, own, false)) == entry,
{
}

/// Nothing stays `Pending`: whatever the register returns, settling its own reservation ends it (ranking: the number of `Pending` entries falls by one),
/// and a recovery or a swap only runs where no reservation is.
pub proof fn thm_no_name_stays_pending(entry: Entry, own: bool, registered: bool, pending: u64)
    ensures
        entry == Entry::Pending && own ==> entry_after(entry, settle_spec(entry, own, registered)) != Entry::Pending,
        recover_may_insert_spec(entry) ==> entry == Entry::Absent,
        entry == Entry::Absent ==> recover_may_insert_spec(entry),
{
}

pub open spec fn recover_may_insert_spec(entry: Entry) -> bool {
    entry == Entry::Absent
}

/// Every wait ends: with nothing in the way it proceeds, with something in the way it waits only below the deadline and gives up at it (so the time left,
/// `deadline - elapsed`, is a ranking that falls to the loud failure), and a waiter never gives up with nothing in the way.
pub proof fn thm_a_wait_is_bounded(blockers: u64, elapsed_ms: u64, deadline_ms: u64)
    ensures
        blockers == 0 ==> wait_step_spec(blockers, elapsed_ms, deadline_ms) == WaitStep::Proceed,
        blockers > 0 && elapsed_ms < deadline_ms ==> wait_step_spec(blockers, elapsed_ms, deadline_ms) == WaitStep::Wait,
        blockers > 0 && elapsed_ms >= deadline_ms ==> wait_step_spec(blockers, elapsed_ms, deadline_ms) == WaitStep::GiveUp,
{
}

/// The caller of a register or a device-map write never waits past the deadline: it is given at most the deadline, exactly the time left below it
/// (so a register in time is never failed), and `Expired` from the deadline on (the caller then fails loudly); it agrees with `wait_step`. It says nothing
/// about the device or the name: see `thm_a_late_register_never_publishes_and_holds_its_name`.
pub proof fn thm_a_register_and_a_flush_are_bounded(elapsed_ms: u64, deadline_ms: u64)
    ensures
        elapsed_ms >= deadline_ms ==> deadline_step_spec(elapsed_ms, deadline_ms) == Deadline::Expired,
        // Liveness partner: below the deadline the wait is given exactly the time left, which is positive and at most the deadline.
        elapsed_ms < deadline_ms ==> deadline_step_spec(elapsed_ms, deadline_ms) == Deadline::Within((deadline_ms - elapsed_ms) as u64),
        elapsed_ms < deadline_ms ==> (deadline_ms - elapsed_ms) as int > 0 && (deadline_ms - elapsed_ms) as int <= deadline_ms as int,
        (deadline_step_spec(elapsed_ms, deadline_ms) != Deadline::Expired) == (wait_step_spec(1, elapsed_ms, deadline_ms) == WaitStep::Wait),
{
}

/// What a register does when it returns after its caller gave up: it is the case `returned && !waiting` of [`late_step`], and structurally so at its one call
/// site (the register's task found the caller's channel closed), so neither fact is an input here. A built device is torn down, a failure releases the name.
pub open spec fn late_return_spec(built: bool) -> Late {
    late_step_spec(true, built, false)
}

pub fn late_return(built: bool) -> (r: Late)
    ensures
        r == late_return_spec(built),
{
    if built { Late::TearDownRelease } else { Late::Release }
}

/// A register nobody waits for never publishes and holds its name until it returns. Exactly: while it has not returned the step is `Hold` (the name stays
/// reserved, whether or not its caller still waits); `Release` and `TearDownRelease` need `returned && !waiting`; a device returned to nobody waiting is
/// torn down (`TearDownRelease`), and no step for a caller that gave up is `Deliver`, so a late device is never delivered to a commit, hence never published;
/// a failure returned to nobody is `Release`; a caller that still waits for a returned register is `Deliver`ed. Liveness partner: a returned register is never
/// held, so its name is released (ranking: registers still running; fairness axiom: a blocking kernel call eventually returns).
pub proof fn thm_a_late_register_never_publishes_and_holds_its_name(returned: bool, built: bool, waiting: bool)
    ensures
        !returned ==> late_step_spec(returned, built, waiting) == Late::Hold,
        late_step_spec(returned, built, waiting) == Late::TearDownRelease || late_step_spec(returned, built, waiting) == Late::Release ==> returned && !waiting,
        !waiting ==> late_step_spec(returned, built, waiting) != Late::Deliver,
        !waiting && returned && built ==> late_step_spec(returned, built, waiting) == Late::TearDownRelease,
        !waiting && returned && !built ==> late_step_spec(returned, built, waiting) == Late::Release,
        waiting && returned ==> late_step_spec(returned, built, waiting) == Late::Deliver,
        late_return_spec(built) == (if built { Late::TearDownRelease } else { Late::Release }),
        // Liveness partner: a returned register is never held.
        returned ==> late_step_spec(returned, built, waiting) != Late::Hold,
{
}

pub proof fn thm_held_slots_never_exceed_capacity(entry: Entry, own: bool, held: u64, need: u64, capacity: u64, registered: bool)
    requires
        held <= capacity,
        entry == Entry::Pending && own ==> need <= held,
    ensures
        // A grant: the new held count fits.
        reserve_spec(entry, held, need, capacity) == Reserve::Granted ==> held as int + need as int <= capacity as int,
        // A settle never raises the count.
        held_after(held, need, settle_spec(entry, own, registered)) <= capacity as int,
        held_after(held, need, settle_spec(entry, own, registered)) >= 0,
{
}

pub proof fn thm_a_delete_never_passes_a_pending_name(entry: Entry, own: bool, registered: bool)
    ensures
        delete_spec(entry) == Delete::Wait <==> (entry == Entry::Pending || entry == Entry::Closing),
        delete_spec(entry) == Delete::Take <==> entry == Entry::Live,
        // Liveness partner: whatever a settle does, a `Pending` entry does not stay `Pending`, so a waiting delete is released.
        entry == Entry::Pending && own ==> entry_after(entry, settle_spec(entry, own, registered)) != Entry::Pending,
{
}

} // verus!
