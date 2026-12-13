//! `glidefs_kernels::ublk_reserve_kernel` as the server calls it; each test is red under the `mut_*` feature named in its doc
//! (`cargo test -p glidefs-kernels --features mut_x --test ublk_reserve`).
//!
//! `ur7` explores every interleaving of two adds, a delete (and its teardown), one recovery and one swap of the server on one name, and every success or failure of each
//! register. A plain exhaustive search (this repo has no Stateright). Every transition is a call to the production kernel; the model owns only the
//! scheduling and the reservation tokens, never a decision.

use glidefs_kernels::ublk_reserve_kernel::{
    Deadline, Delete, Entry, Late, Reserve, Settle, WAIT_DEADLINE_MS, WaitStep, deadline_step,
    delete_action, late_return, late_step, recover_may_insert, reserve, settle, wait_step,
};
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

/// `mut_register_under_no_reservation`, `mut_publish_under_other_reservation`: a built device is published only under its own `Pending` entry; under any
/// other (none, a device, another add's reservation) it is taken down.
#[test]
fn ur2_a_device_is_published_only_under_its_own_reservation() {
    assert_eq!(settle(Entry::Pending, true, true), Settle::Publish);
    assert_eq!(settle(Entry::Absent, false, true), Settle::TearDown);
    assert_eq!(settle(Entry::Live, false, true), Settle::TearDown);
    assert_eq!(
        settle(Entry::Pending, false, true),
        Settle::TearDown,
        "another add's reservation"
    );
}

/// `mut_failed_register_keeps_slots`, `mut_publish_under_other_reservation`: a failed register releases its own reservation, and one that holds none (or
/// only sees another add's) releases nothing.
#[test]
fn ur3_a_failed_register_releases_only_its_own_reservation() {
    assert_eq!(settle(Entry::Pending, true, false), Settle::Release);
    assert_eq!(settle(Entry::Absent, false, false), Settle::Nothing);
    assert_eq!(settle(Entry::Live, false, false), Settle::Nothing);
    assert_eq!(
        settle(Entry::Pending, false, false),
        Settle::Nothing,
        "another add's reservation"
    );
}

/// `mut_delete_ignores_pending`: a delete waits for a reservation, takes a live device, and has nothing to do for an absent name.
#[test]
fn ur4_a_delete_waits_for_a_pending_name() {
    assert_eq!(delete_action(Entry::Pending), Delete::Wait);
    assert_eq!(delete_action(Entry::Closing), Delete::Wait);
    assert_eq!(delete_action(Entry::Live), Delete::Take);
    assert_eq!(delete_action(Entry::Absent), Delete::Nothing);
}

/// `mut_recover_ignores_reservation`: a recovery inserts only over an absent name.
#[test]
fn ur5_a_recovery_inserts_only_over_an_absent_name() {
    assert!(recover_may_insert(Entry::Absent));
    assert!(!recover_may_insert(Entry::Pending));
    assert!(!recover_may_insert(Entry::Live));
}

/// `mut_wait_never_gives_up`: a delete or a swap waiting for a register or a teardown proceeds with nothing in the way, waits below the deadline and gives up
/// (loudly, by the caller) at it.
#[test]
fn ur6_a_wait_is_bounded() {
    assert_eq!(wait_step(0, 0, WAIT_DEADLINE_MS), WaitStep::Proceed);
    assert_eq!(
        wait_step(0, WAIT_DEADLINE_MS * 2, WAIT_DEADLINE_MS),
        WaitStep::Proceed
    );
    assert_eq!(wait_step(1, 0, WAIT_DEADLINE_MS), WaitStep::Wait);
    assert_eq!(
        wait_step(3, WAIT_DEADLINE_MS - 1, WAIT_DEADLINE_MS),
        WaitStep::Wait
    );
    assert_eq!(
        wait_step(1, WAIT_DEADLINE_MS, WAIT_DEADLINE_MS),
        WaitStep::GiveUp
    );
    assert_eq!(
        wait_step(1, WAIT_DEADLINE_MS * 9, WAIT_DEADLINE_MS),
        WaitStep::GiveUp
    );
}

/// `mut_wait_ignores_deadline`: a register or a device-map write is given the time left, and none from the deadline on.
#[test]
fn ur7_a_register_and_a_flush_are_bounded() {
    let d = WAIT_DEADLINE_MS;
    assert_eq!(deadline_step(0, d), Deadline::Within(d));
    assert_eq!(deadline_step(d - 1, d), Deadline::Within(1));
    assert_eq!(deadline_step(d, d), Deadline::Expired);
    assert_eq!(deadline_step(d * 9, d), Deadline::Expired);
    for e in [0, 1, 59_999, 60_000, 1 << 40] {
        assert_eq!(
            deadline_step(e, d) != Deadline::Expired,
            wait_step(1, e, d) == WaitStep::Wait,
            "agrees with wait_step at {e}"
        );
    }
}

/// `mut_release_before_late_register_returns`: an abandoned register holds its name until it returns; then a device is torn down (never published) and the
/// name released.
#[test]
fn ur8_a_late_register_never_publishes_and_holds_its_name() {
    assert_eq!(
        late_step(false, false, false),
        Late::Hold,
        "abandoned and still running: the name stays reserved"
    );
    assert_eq!(late_step(true, true, false), Late::TearDownRelease);
    assert_eq!(late_step(true, false, false), Late::Release);
    assert_eq!(late_step(true, true, true), Late::Deliver);
    assert_eq!(late_step(false, false, true), Late::Hold);
    assert_eq!(late_return(true), Late::TearDownRelease);
    assert_eq!(late_return(false), Late::Release);
    for (r, b, w) in [
        (false, false, false),
        (false, true, false),
        (true, true, false),
        (true, false, false),
        (true, true, true),
    ] {
        assert_ne!(
            late_step(r, b, w) == Late::Deliver,
            !w,
            "never delivered to a caller that gave up"
        );
    }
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

impl Add {
    fn in_flight(self) -> bool {
        matches!(self, Add::Registering | Add::Built | Add::Failed)
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct S {
    /// 0 Absent, 1 Pending, 2 Live, 3 Closing (the kernel's `Entry` has no `Hash`).
    entry: u8,
    /// The token of the `Pending` entry: 1 or 2 for the add that minted it, 0 for none.
    owner: u8,
    held: u64,
    /// Kernel devices that exist for the name and are served: built and not yet torn down, and not quiesced by a swap.
    devices: u8,
    adds: [Add; 2],
    /// The delete has returned.
    del_done: bool,
    swapped: bool,
    recovered: bool,
}

fn ent(e: u8) -> Entry {
    [Entry::Absent, Entry::Pending, Entry::Live, Entry::Closing][usize::from(e)]
}

fn next(s: &S) -> Vec<S> {
    let mut out = Vec::new();
    for i in 0..2 {
        let me = (i + 1) as u8;
        let mut n = *s;
        match s.adds[i] {
            Add::Start => {
                if reserve(ent(s.entry), s.held, NEED, CAPACITY) == Reserve::Granted {
                    n.entry = 1;
                    n.owner = me;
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
                let own = s.entry == 1 && s.owner == me;
                match settle(ent(s.entry), own, registered) {
                    Settle::Publish => {
                        n.entry = 2;
                        n.owner = 0;
                    }
                    Settle::TearDown => n.devices -= 1,
                    Settle::Release => {
                        n.entry = 0;
                        n.owner = 0;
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
                // The device leaves the table and its teardown starts: the name is `Closing` and keeps its slots until the teardown ends.
                n.entry = 3;
                out.push(n);
            }
            Delete::Wait => {} // blocked until the commit settles the entry
        }
    }
    if s.entry == 3 {
        // The teardown ends: the device is gone, the slots are free, the delete returns.
        let mut n = *s;
        n.entry = 0;
        n.held -= NEED;
        n.devices -= 1;
        n.del_done = true;
        out.push(n);
    }
    if !s.recovered {
        // A recovery brings a QUIESCED device back for the name, but only over an absent one.
        let mut n = *s;
        n.recovered = true;
        if recover_may_insert(ent(s.entry)) {
            n.entry = 2;
            n.held += NEED;
            n.devices += 1;
        }
        out.push(n);
    }
    if !s.swapped {
        // The server is replaced (handoff cutover, shutdown, revival), only with no reservation pending. A live device is quiesced with it.
        let blockers = u64::from(s.entry == 1 || s.entry == 3);
        if wait_step(blockers, 0, WAIT_DEADLINE_MS) == WaitStep::Proceed {
            let mut n = *s;
            n.swapped = true;
            n.devices -= u8::from(s.entry == 2);
            n.entry = 0;
            n.held = 0;
            out.push(n);
        }
    }
    out
}

fn invariants(s: &S) {
    assert!(s.devices <= 1, "two kernel devices for one name: {s:?}");
    assert!(
        s.held <= CAPACITY,
        "more slots held than the pool has: {s:?}"
    );
    // Slots are held exactly while the name has a reservation or a device in the table.
    let want = if s.entry == 0 { 0 } else { NEED };
    assert_eq!(s.held, want, "held slots disagree with the table: {s:?}");
    // A live entry has a device behind it; a `Pending` one has an owner, and only a `Pending` one.
    if s.entry == 2 {
        assert!(s.devices >= 1, "a live entry without a device: {s:?}");
    }
    assert_eq!(
        s.entry == 1,
        s.owner != 0,
        "a reservation without its token, or a token without a reservation: {s:?}"
    );
}

/// `mut_register_under_no_reservation`, `mut_publish_under_other_reservation`, `mut_failed_register_keeps_slots`, `mut_delete_ignores_pending`,
/// `mut_recover_ignores_reservation`, `mut_swap_ignores_pending`: every interleaving of two adds, a delete, a recovery and a swap on one name keeps one
/// device per name and held slots equal to the table; a delete that returns finds no register running behind it (nothing it passed over); the server is
/// never swapped under a running register; and every run ends with no add in flight, no reservation, and the delete returned (no name stuck `Pending`,
/// no delete waiting for ever).
#[test]
fn ur7_every_interleaving_is_safe_and_ends() {
    let init = S {
        entry: 0,
        owner: 0,
        held: 0,
        devices: 0,
        adds: [Add::Start; 2],
        del_done: false,
        swapped: false,
        recovered: false,
    };
    let mut seen: HashSet<S> = HashSet::new();
    let mut stack = vec![init];
    seen.insert(init);
    let mut terminals = 0;
    while let Some(s) = stack.pop() {
        invariants(&s);
        let succ = next(&s);
        if succ.is_empty() {
            terminals += 1;
            assert!(
                s.adds.iter().all(|a| *a == Add::Done) && s.del_done,
                "stuck state (a delete waits for ever, or an add never settles): {s:?}"
            );
            assert_ne!(s.entry, 1, "a reservation outlived its register: {s:?}");
            assert_eq!(
                s.devices,
                u8::from(s.entry == 2),
                "a device without an entry, or an entry without a device: {s:?}"
            );
        }
        for n in succ {
            if n.del_done && !s.del_done {
                assert!(
                    !s.adds.iter().any(|a| a.in_flight()),
                    "a delete returned while an add's register was still running behind it: {s:?}"
                );
            }
            if n.swapped && !s.swapped {
                assert!(
                    !s.adds.iter().any(|a| a.in_flight()),
                    "the server was swapped under a running register: {s:?}"
                );
            }
            if seen.insert(n) {
                stack.push(n);
            }
        }
    }
    assert!(
        terminals > 0 && seen.len() > 100,
        "the exploration saw {} states",
        seen.len()
    );
}
