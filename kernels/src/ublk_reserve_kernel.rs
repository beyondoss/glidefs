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
//! * [`thm_a_device_is_published_only_under_its_own_reservation`]: `settle` is `Publish` only for a successful register under a `Pending` entry, and
//!   `TearDown` for a successful register under any other entry (no reservation, no device); liveness: a successful register under `Pending` publishes.
//! * [`thm_a_failed_register_releases_its_reservation`]: a failed register under `Pending` is `Release`, its slots leave the held count (`held_after`),
//!   and the entry is `Absent` again; a failed register under any other entry changes nothing (it never frees another device's slots).
//! * [`thm_held_slots_never_exceed_capacity`]: from `held <= capacity`, a grant, a publish and a release each leave `held <= capacity`.
//! * [`thm_a_delete_never_passes_a_pending_name`]: `delete_action` is `Wait` exactly for `Pending`, `Take` exactly for `Live`; liveness: `settle` always
//!   leaves the entry non-`Pending`, so the wait ends.
//!
//! Mutations (`scripts/verify-kernels.sh --features <m>` must go red, and `tests/ublk_reserve.rs` fail):
//! `mut_register_under_no_reservation` (a successful register is published whatever the entry), `mut_failed_register_keeps_slots` (a failed register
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
pub fn reserve(entry: Entry, held: u64, need: u64, capacity: u64) -> (r: Reserve)
    ensures
        r == reserve_spec(entry, held, need, capacity),
{
    match entry {
        Entry::Absent => if need <= capacity && held <= capacity - need { Reserve::Granted } else { Reserve::Full },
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

pub open spec fn settle_spec(entry: Entry, registered: bool) -> Settle {
    if registered {
        if entry == Entry::Pending { Settle::Publish } else { Settle::TearDown }
    } else {
        if entry == Entry::Pending { Settle::Release } else { Settle::Nothing }
    }
}

/// `entry`: what the table holds for the name at commit; `registered`: the kernel device is up.
#[cfg(not(any(feature = "mut_register_under_no_reservation", feature = "mut_failed_register_keeps_slots")))]
pub fn settle(entry: Entry, registered: bool) -> (r: Settle)
    ensures
        r == settle_spec(entry, registered),
{
    let pending = match entry { Entry::Pending => true, _ => false };
    if registered {
        if pending { Settle::Publish } else { Settle::TearDown }
    } else {
        if pending { Settle::Release } else { Settle::Nothing }
    }
}

/// Mutation: a built device is published whatever the entry.
#[cfg(feature = "mut_register_under_no_reservation")]
pub fn settle(entry: Entry, registered: bool) -> (r: Settle)
    ensures
        r == settle_spec(entry, registered),
{
    let pending = match entry { Entry::Pending => true, _ => false };
    if registered {
        Settle::Publish
    } else {
        if pending { Settle::Release } else { Settle::Nothing }
    }
}

/// Mutation: a failed register leaves its reservation in place.
#[cfg(all(feature = "mut_failed_register_keeps_slots", not(feature = "mut_register_under_no_reservation")))]
pub fn settle(entry: Entry, registered: bool) -> (r: Settle)
    ensures
        r == settle_spec(entry, registered),
{
    let pending = match entry { Entry::Pending => true, _ => false };
    if registered {
        if pending { Settle::Publish } else { Settle::TearDown }
    } else {
        Settle::Nothing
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
    /// A register is running: wait for its commit, then look again.
    Wait,
}

pub open spec fn delete_spec(entry: Entry) -> Delete {
    match entry {
        Entry::Absent => Delete::Nothing,
        Entry::Live => Delete::Take,
        Entry::Pending => Delete::Wait,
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

pub proof fn thm_a_name_is_reserved_only_when_absent_and_its_slots_fit(entry: Entry, held: u64, need: u64, capacity: u64)
    ensures
        reserve_spec(entry, held, need, capacity) == Reserve::Granted ==> entry == Entry::Absent && held + need <= capacity,
        entry != Entry::Absent ==> reserve_spec(entry, held, need, capacity) == Reserve::Taken,
        entry == Entry::Absent && held + need > capacity ==> reserve_spec(entry, held, need, capacity) == Reserve::Full,
        // Liveness partner: an absent name that fits is granted.
        entry == Entry::Absent && held + need <= capacity ==> reserve_spec(entry, held, need, capacity) == Reserve::Granted,
{
}

pub proof fn thm_a_device_is_published_only_under_its_own_reservation(entry: Entry, registered: bool)
    ensures
        settle_spec(entry, registered) == Settle::Publish ==> registered && entry == Entry::Pending,
        registered && entry != Entry::Pending ==> settle_spec(entry, registered) == Settle::TearDown,
        // Liveness partner: a built device under its reservation is published.
        registered && entry == Entry::Pending ==> settle_spec(entry, registered) == Settle::Publish,
{
}

pub proof fn thm_a_failed_register_releases_its_reservation(entry: Entry, held: u64, need: u64)
    requires
        entry == Entry::Pending ==> need <= held,
    ensures
        entry == Entry::Pending ==> settle_spec(entry, false) == Settle::Release,
        entry == Entry::Pending ==> entry_after(entry, settle_spec(entry, false)) == Entry::Absent,
        entry == Entry::Pending ==> held_after(held, need, settle_spec(entry, false)) == held as int - need as int,
        // A failed register that holds no reservation frees nothing.
        entry != Entry::Pending ==> settle_spec(entry, false) == Settle::Nothing,
        entry != Entry::Pending ==> held_after(held, need, settle_spec(entry, false)) == held as int,
        entry != Entry::Pending ==> entry_after(entry, settle_spec(entry, false)) == entry,
{
}

pub proof fn thm_held_slots_never_exceed_capacity(entry: Entry, held: u64, need: u64, capacity: u64, registered: bool)
    requires
        held <= capacity,
        entry == Entry::Pending ==> need <= held,
    ensures
        // A grant: the new held count fits.
        reserve_spec(entry, held, need, capacity) == Reserve::Granted ==> held as int + need as int <= capacity as int,
        // A settle never raises the count.
        held_after(held, need, settle_spec(entry, registered)) <= capacity as int,
        held_after(held, need, settle_spec(entry, registered)) >= 0,
{
}

pub proof fn thm_a_delete_never_passes_a_pending_name(entry: Entry, registered: bool)
    ensures
        delete_spec(entry) == Delete::Wait <==> entry == Entry::Pending,
        delete_spec(entry) == Delete::Take <==> entry == Entry::Live,
        // Liveness partner: whatever a settle does, a `Pending` entry does not stay `Pending`, so a waiting delete is released.
        entry == Entry::Pending ==> entry_after(entry, settle_spec(entry, registered)) != Entry::Pending,
{
}

} // verus!
