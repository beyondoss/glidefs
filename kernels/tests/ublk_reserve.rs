//! `glidefs_kernels::ublk_reserve_kernel` as the server calls it; each test is red under the `mut_*` feature named in its doc
//! (`cargo test -p glidefs-kernels --features mut_x --test ublk_reserve`).
//!
//! `ur5` explores every interleaving of two adds and a delete on one name, and every success or failure of each register. (The server is never
//! replaced while a register runs: the router replaces it only once no reservation is pending, `UblkServer::is_idle`.) Every transition is a call to the production kernel: the model owns only the
//! scheduling, never a decision.

use glidefs_kernels::ublk_reserve_kernel::{Delete, Entry, Reserve, Settle, delete_action, reserve, settle};
use std::collections::HashSet;

const NEED: u64 = 1;
const CAPACITY: u64 = 1;

#[test]
fn ur1_a_name_is_reserved_only_when_absent_and_it_fits() {
    assert_eq!(reserve(Entry::Absent, 0, 1, 1), Reserve::Granted);
    assert_eq!(reserve(Entry::Pending, 0, 1, 8), Reserve::Taken);
    assert_eq!(reserve(Entry::Live, 0, 1, 8), Reserve::Taken);
    assert_eq!(reserve(Entry::Absent, 1, 1, 1), Reserve::Full);
    assert_eq!(reserve(Entry::Absent, 5, 4, 8), Reserve::Full);
    assert_eq!(reserve(Entry::Absent, 4, 4, 8), Reserve::Granted);
}

/// `mut_register_under_no_reservation`: a built device is published only under its own `Pending` entry; under any other it is taken down.
#[test]
fn ur2_a_device_is_published_only_under_its_reservation() {
    assert_eq!(settle(Entry::Pending, true), Settle::Publish);
    assert_eq!(settle(Entry::Absent, true), Settle::TearDown);
    assert_eq!(settle(Entry::Live, true), Settle::TearDown);
}

/// `mut_failed_register_keeps_slots`: a failed register releases its reservation, and one that holds none releases nothing.
#[test]
fn ur3_a_failed_register_releases_its_reservation() {
    assert_eq!(settle(Entry::Pending, false), Settle::Release);
    assert_eq!(settle(Entry::Absent, false), Settle::Nothing);
    assert_eq!(settle(Entry::Live, false), Settle::Nothing);
}

/// `mut_delete_ignores_pending`: a delete waits for a reservation, takes a live device, and has nothing to do for an absent name.
#[test]
fn ur4_a_delete_waits_for_a_pending_name() {
    assert_eq!(delete_action(Entry::Pending), Delete::Wait);
    assert_eq!(delete_action(Entry::Live), Delete::Take);
    assert_eq!(delete_action(Entry::Absent), Delete::Nothing);
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Add {
    Start,
    /// Reserved; the register has not finished.
    Registering,
    /// The register finished: the kernel device exists.
    Built,
    /// The register failed.
    Failed,
    Done,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct S {
    /// 0 Absent, 1 Pending, 2 Live (the kernel's `Entry` has no `Hash`).
    entry: u8,
    held: u64,
    /// Kernel devices that exist for the name: built and not yet torn down.
    devices: u8,
    adds: [Add; 2],
    /// The delete has returned.
    del_done: bool,
}

fn ent(e: u8) -> Entry {
    [Entry::Absent, Entry::Pending, Entry::Live][usize::from(e)]
}

fn next(s: &S) -> Vec<S> {
    let mut out = Vec::new();
    for i in 0..2 {
        let mut n = *s;
        match s.adds[i] {
            Add::Start => {
                if reserve(ent(s.entry), s.held, NEED, CAPACITY) == Reserve::Granted {
                    n.entry = 1;
                    n.held += NEED;
                    n.adds[i] = Add::Registering;
                } else {
                    n.adds[i] = Add::Done;
                }
                out.push(n);
            }
            Add::Registering => {
                let mut ok = n;
                ok.adds[i] = Add::Built;
                ok.devices += 1;
                out.push(ok);
                n.adds[i] = Add::Failed;
                out.push(n);
            }
            Add::Built | Add::Failed => {
                let registered = s.adds[i] == Add::Built;
                match settle(ent(s.entry), registered) {
                    Settle::Publish => n.entry = 2,
                    Settle::TearDown => n.devices -= 1,
                    Settle::Release => {
                        n.entry = 0;
                        n.held -= NEED;
                    }
                    Settle::Nothing => {}
                }
                n.adds[i] = Add::Done;
                out.push(n);
            }
            Add::Done => {}
        }
    }
    if !s.del_done {
        let mut n = *s;
        match delete_action(ent(s.entry)) {
            Delete::Nothing => {
                n.del_done = true;
                out.push(n);
            }
            Delete::Take => {
                n.entry = 0;
                n.held -= NEED;
                n.devices -= 1;
                n.del_done = true;
                out.push(n);
            }
            Delete::Wait => {} // blocked until the commit settles the entry
        }
    }
    out
}

fn invariants(s: &S) {
    assert!(s.devices <= 1, "two kernel devices for one name: {s:?}");
    assert!(s.held <= CAPACITY, "more slots held than the pool has: {s:?}");
    // Slots are held exactly while the name has a reservation or a device in the table.
    let want = if s.entry == 0 { 0 } else { NEED };
    assert_eq!(s.held, want, "held slots disagree with the table: {s:?}");
    // A live entry has a device behind it.
    if s.entry == 2 {
        assert!(s.devices >= 1, "a live entry without a device: {s:?}");
    }
}

/// `mut_register_under_no_reservation`, `mut_failed_register_keeps_slots`, `mut_delete_ignores_pending`: every interleaving of two adds and a delete on one
/// name keeps one device per name, held slots equal to the table, and no stuck delete; a delete that returns without a device leaves no registering add behind it.
#[test]
fn ur5_every_interleaving_of_two_adds_and_a_delete_is_safe() {
    let init = S { entry: 0, held: 0, devices: 0, adds: [Add::Start; 2], del_done: false };
    let mut seen: HashSet<S> = HashSet::new();
    let mut stack = vec![init];
    seen.insert(init);
    let mut terminals = 0;
    while let Some(s) = stack.pop() {
        invariants(&s);
        let succ = next(&s);
        if succ.is_empty() {
            terminals += 1;
            assert!(s.adds.iter().all(|a| *a == Add::Done) && s.del_done, "stuck state (a delete waits for ever): {s:?}");
            // Nothing is left half done: no reservation without a device, and no device the table does not name (unless the server was replaced).
            assert_ne!(s.entry, 1, "a reservation outlived its register: {s:?}");
            assert_eq!(s.devices, u8::from(s.entry == 2), "a device without an entry, or an entry without a device: {s:?}");
        }
        // A delete that returned finds no register still running behind it (unless a later add reserved after).
        for n in succ {
            // The delete's return must not leave an earlier-reserved register running: it saw `Nothing` only for an absent name.
            if n.del_done && !s.del_done {
                assert!(
                    !(n.entry == 0 && s.entry == 1),
                    "a delete returned over a pending reservation: {s:?}"
                );
            }
            if seen.insert(n) {
                stack.push(n);
            }
        }
    }
    assert!(terminals > 0 && seen.len() > 25, "the exploration saw {} states", seen.len());
}
