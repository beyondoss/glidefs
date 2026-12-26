//! Hand-written histories. Volume 0, page 0 unless said otherwise; node 0 holds it first, at generation 1.
use super::H;
use super::judge;
use crate::history::{Answer, Boot, DiskLeft, Page, Request, What};
use crate::plan::{Control, Fault, Fill, Io, NodeId, Source, StepId, Vol};
use glidefs::fsck::{Finding, Severity};

const ZERO: Page = Page::Zero;
fn w(step: StepId) -> Page {
    Page::Written(step)
}
const DETACH: Control = Control::Detach;
const DRAIN: Control = Control::Drain;
const SNAPSHOT: Control = Control::Snapshot;

fn attach(node: NodeId) -> Control {
    Control::Attach { on: node }
}

impl H {
    fn new() -> H {
        let mut h = H::default();
        h.ctl(0, 0, Control::Create { on: 0 }, 1);
        h
    }
    fn ctl(&mut self, node: NodeId, vol: Vol, op: Control, generation: u64) -> StepId {
        let s = self.call(node, vol, op, generation);
        self.answer(s, Answer::Ok);
        s
    }
    fn refused(&mut self, node: NodeId, op: Control, generation: u64, code: &str) {
        let s = self.call(node, 0, op, generation);
        self.answer(s, Answer::Refused { status: 409, code: code.into() });
    }
    fn open(&mut self, node: NodeId) -> StepId {
        self.send(node, 0, Io::Write { page: 0, pages: 1, fua: false, fill: Fill::Own })
    }
    fn write_at(&mut self, node: NodeId, vol: Vol) -> StepId {
        let s = self.send(node, vol, Io::Write { page: 0, pages: 1, fua: false, fill: Fill::Own });
        self.answer(s, Answer::Ok);
        s
    }
    fn write(&mut self, node: NodeId) -> StepId {
        self.write_at(node, 0)
    }
    fn zero(&mut self) {
        let s = self.send(0, 0, Io::Zero { page: 0, pages: 1, trim: false, fua: false, cut: [0, 0] });
        self.answer(s, Answer::Ok);
    }
    fn flush(&mut self, node: NodeId) {
        let s = self.send(node, 0, Io::Flush);
        self.answer(s, Answer::Ok);
    }
    fn read_at(&mut self, node: NodeId, vol: Vol, found: Page) {
        let s = self.send(node, vol, Io::Read { page: 0, pages: 1 });
        self.answer(s, Answer::Pages(vec![found]));
    }
    fn read(&mut self, node: NodeId, found: Page) {
        self.read_at(node, 0, found);
    }
    /// Node 0 is dead to the control plane: node 1 is refused, accepts the loss and attaches at generation 2.
    fn takeover(&mut self) {
        self.refused(1, attach(1), 2, "cache_lost");
        self.rollback(1, 0, 2);
        self.ctl(1, 0, attach(1), 2);
    }
    fn fork(&mut self, vol: Vol, from: Source) {
        self.ctl(0, vol, Control::Fork { on: 0, from }, 1);
    }
    fn snapshot(&mut self) {
        let s = self.call(0, 0, SNAPSHOT, 1);
        self.answer(s, Answer::Snapshot(u64::from(s)));
    }

    fn legal(&self) {
        if let Err(v) = judge(&self.events) {
            panic!("legal, but {v:?}");
        }
    }
    fn illegal(&self, kind: &str) {
        match judge(&self.events) {
            Ok(()) => panic!("{kind} passed"),
            Err(v) => assert_eq!(v.kind, kind, "{}", v.text),
        }
    }
}

/// Run `body` on a new history.
fn story(body: impl FnOnce(&mut H)) -> H {
    let mut h = H::new();
    body(&mut h);
    h
}

#[test]
fn racing_writes_either_wins_and_then_stays() {
    for first in [true, false] {
        let mut h = H::new();
        let (a, b) = (h.open(0), h.open(0));
        h.answer(a, Answer::Ok);
        h.answer(b, Answer::Ok);
        h.read(0, w(if first { a } else { b }));
        h.read(0, w(if first { a } else { b }));
        h.legal();
        h.read(0, w(if first { b } else { a }));
        h.illegal("stale_read");
    }
}

#[test]
fn a_read_beside_a_write_may_see_either_but_never_goes_back() {
    let mut h = H::new();
    let a = h.open(0);
    h.read(0, ZERO);
    h.read(0, w(a));
    h.legal();
    h.read(0, ZERO);
    h.illegal("stale_read");
}

#[test]
fn an_overwritten_value_is_stale() {
    let mut h = H::new();
    let a = h.write(0);
    h.write(0);
    h.read(0, w(a));
    h.illegal("stale_read");
}

#[test]
fn an_error_answer_may_have_happened_but_only_before_it() {
    let mut h = H::new();
    let a = h.write(0);
    let e = h.open(0);
    h.answer(e, Answer::IoError("EIO".into()));
    h.read(0, w(e));
    h.legal();
    let mut h2 = H::new();
    let a2 = h2.write(0);
    let e2 = h2.open(0);
    h2.answer(e2, Answer::IoError("EIO".into()));
    h2.read(0, w(a2));
    h2.legal();
    h2.read(0, w(e2));
    h2.illegal("stale_read");
    h.read(0, w(a));
    h.illegal("stale_read");
}

#[test]
fn an_unanswered_or_timed_out_write_may_land_late() {
    for timed_out in [true, false] {
        let mut h = H::new();
        let a = h.write(0);
        let b = h.open(0);
        if timed_out {
            h.answer(b, Answer::TimedOut);
        }
        h.read(0, w(a));
        h.read(0, w(b));
        h.legal();
    }
}

#[test]
fn zeros_are_one_value_from_many_writes() {
    // The trim may land either side of the write it races.
    let mut h = H::new();
    let a = h.open(0);
    h.zero();
    h.read(0, ZERO);
    h.answer(a, Answer::Ok);
    h.read(0, w(a));
    h.legal();
    // Two trims around a write: a read of zeros after it can only be the second's.
    let h = story(|h| {
        h.zero();
        let a = h.write(0);
        h.zero();
        h.read(0, ZERO);
        h.read(0, w(a));
    });
    h.illegal("stale_read");
    story(|h| {
        h.write(0);
        h.zero();
        h.read(0, ZERO);
    })
    .legal();
}

#[test]
fn garbage_and_foreign_values_are_named() {
    story(|h| h.read(0, Page::Garbage)).illegal("garbage");
    story(|h| {
        h.rot(0, 0, 0);
        h.read(0, Page::Garbage);
    })
    .illegal("damaged_bytes");
    story(|h| {
        h.ctl(0, 1, Control::Create { on: 0 }, 1);
        let other = h.write_at(0, 1);
        h.read(0, w(other));
    })
    .illegal("future_or_foreign_write");
    story(|h| h.read(0, w(99))).illegal("future_or_foreign_write");
}

#[test]
fn a_power_loss_may_lose_what_no_flush_covered() {
    for keeps in [false, true] {
        let mut h = H::new();
        let a = h.write(0);
        h.flush(0);
        let b = h.write(0);
        h.down(0, DiskLeft::SyncedAtLeast);
        h.read(0, w(if keeps { b } else { a }));
        h.legal();
    }
}

#[test]
fn a_kill_keeps_every_answered_write() {
    story(|h| {
        let a = h.write(0);
        h.flush(0);
        h.write(0);
        h.down(0, DiskLeft::Whole);
        h.read(0, w(a));
    })
    .illegal("lost_acked_write");
    story(|h| {
        h.write(0);
        h.down(0, DiskLeft::Whole);
        h.read(0, ZERO);
    })
    .illegal("lost_acked_write");
    story(|h| {
        h.write(0);
        h.down(0, DiskLeft::Whole);
        h.down(0, DiskLeft::Whole);
        h.read(0, ZERO);
    })
    .illegal("lost_acked_write");
    // A handoff: the successor is up when its predecessor goes, and holds what was answered.
    story(|h| {
        h.write(0);
        h.push(What::Up(Boot { node: 0, boot: 2 }));
        h.down(0, DiskLeft::Whole);
        h.read(0, ZERO);
    })
    .illegal("lost_acked_write");
}

#[test]
fn a_write_a_kill_left_unanswered_is_there_or_not() {
    for found in [false, true] {
        for read_before in [false, true] {
            let mut h = H::new();
            let a = h.write(0);
            let b = h.open(0);
            if read_before {
                h.read(0, w(b));
            }
            h.down(0, DiskLeft::Whole);
            let got = if found { b } else { a };
            h.read(0, w(got));
            h.read(0, w(got));
            h.legal();
            // And then settled.
            h.read(0, w(if found { a } else { b }));
            h.illegal("stale_read");
        }
    }
    // Nor does it take anything with it.
    story(|h| {
        h.write(0);
        h.open(0);
        h.down(0, DiskLeft::Whole);
        h.read(0, ZERO);
    })
    .illegal("lost_acked_write");
}

#[test]
fn what_a_kill_kept_is_not_durable_until_a_flush() {
    let lost = |flush: bool| {
        story(|h| {
            h.write(0);
            h.down(0, DiskLeft::Whole);
            if flush {
                h.flush(0);
            }
            h.down(0, DiskLeft::SyncedAtLeast);
            h.read(0, ZERO);
        })
    };
    lost(false).legal();
    lost(true).illegal("lost_flushed_write");
    // What was replayed unanswered is covered by a flush after the restart, whether read before the flush or after it.
    for read_first in [false, true] {
        let mut h = H::new();
        let a = h.write(0);
        h.flush(0);
        let b = h.open(0);
        h.down(0, DiskLeft::Whole);
        if read_first {
            h.read(0, w(b));
            h.flush(0);
        } else {
            h.flush(0);
            h.read(0, w(b));
        }
        h.down(0, DiskLeft::SyncedAtLeast);
        h.read(0, w(a));
        h.illegal("lost_flushed_write");
    }
    // Flushed and never read: either may be what the flush found.
    for found in [false, true] {
        let mut h = H::new();
        let a = h.write(0);
        h.flush(0);
        let b = h.open(0);
        h.down(0, DiskLeft::Whole);
        h.flush(0);
        h.down(0, DiskLeft::SyncedAtLeast);
        h.read(0, w(if found { b } else { a }));
        h.legal();
    }
}

#[test]
fn a_volume_served_elsewhere_after_a_kill_has_only_what_was_uploaded() {
    story(|h| {
        h.write(0);
        h.down(0, DiskLeft::Whole);
        h.takeover();
        h.read(1, ZERO);
    })
    .legal();
    story(|h| {
        h.write(0);
        h.ctl(0, 0, DRAIN, 1);
        h.down(0, DiskLeft::Whole);
        h.takeover();
        h.read(1, ZERO);
    })
    .illegal("lost_flushed_write");
}

#[test]
fn after_a_failed_sync_a_kill_still_keeps_what_was_answered() {
    // A write, a failed sync (`told`: a FLUSH answered the error), a kill.
    let failed = |n: u8, told: bool| {
        let mut h = H::new();
        h.write(0);
        (0..n).for_each(|_| h.push(What::SyncFailed { node: 0, file: "vol-0.cache".into(), vol: Some(0) }));
        if told {
            let f = h.send(0, 0, Io::Flush);
            h.answer(f, Answer::IoError("EIO".into()));
        }
        h.down(0, DiskLeft::Whole);
        h
    };
    // Readable in this boot, never durable.
    for told in [false, true] {
        let mut h = failed(1, told);
        h.read(0, ZERO);
        h.illegal("lost_acked_write");
        let mut h = failed(1, told);
        h.down(0, DiskLeft::SyncedAtLeast);
        h.read(0, ZERO);
        h.legal();
    }
    // With two syncs failing, the record's may be the second: the next open trusts only durable markers.
    let mut h = failed(2, true);
    h.read(0, ZERO);
    h.legal();
    // Killed before it could say so: the next open may not know, and its flush claims nothing of what was there. One that had said so knew:
    // its flush after the restart must not answer Ok and drop it.
    for told in [false, true] {
        let mut h = failed(1, told);
        h.flush(0);
        h.down(0, DiskLeft::SyncedAtLeast);
        h.read(0, ZERO);
        if told { h.illegal("lost_flushed_write") } else { h.legal() }
    }
}

/// What failed is an excuse for the open that follows, of that volume, and not for the ones after it.
#[test]
fn a_failed_sync_excuses_one_open_of_its_own_volume() {
    let two = |vol: Option<Vol>| {
        let mut h = H::new();
        h.write(0);
        (0..2).for_each(|_| h.push(What::SyncFailed { node: 0, file: "a file".into(), vol }));
        h
    };
    for (vol, legal) in [(Some(0), true), (None, true), (Some(1), false)] {
        let mut h = two(vol);
        h.down(0, DiskLeft::Whole);
        h.read(0, ZERO);
        if legal { h.legal() } else { h.illegal("lost_acked_write") }
    }
    let mut h = two(Some(0));
    h.down(0, DiskLeft::Whole);
    h.write(0);
    h.down(0, DiskLeft::Whole);
    h.read(0, ZERO);
    h.illegal("lost_acked_write");
}

/// A damaged `.wal` or `.boot` is refused by GlideFS, never read as fewer records: a flip excuses no lost write.
#[test]
fn a_flipped_wal_or_boot_record_costs_nothing() {
    for file in ["vol-0.wal", "vol-0.boot"] {
        for before in [false, true] {
            let rot = What::Rotted { node: 0, file: file.into(), vol: Some(0), page: None };
            let mut h = H::new();
            h.write(0);
            if before {
                h.push(rot.clone());
            }
            h.down(0, DiskLeft::Whole);
            if !before {
                h.push(rot);
            }
            h.read(0, ZERO);
            h.illegal("lost_acked_write");
        }
    }
}

#[test]
fn a_flush_covers_only_what_was_answered_before_it_was_sent() {
    let mut h = H::new();
    let a = h.open(0);
    let f = h.send(0, 0, Io::Flush);
    h.answer(a, Answer::Ok);
    h.answer(f, Answer::Ok);
    h.down(0, DiskLeft::SyncedAtLeast);
    h.read(0, ZERO);
    h.legal();
    let h = story(|h| {
        h.write(0);
        let f = h.send(0, 0, Io::Flush);
        h.answer(f, Answer::IoError("EIO".into()));
        h.down(0, DiskLeft::SyncedAtLeast);
        h.read(0, ZERO);
    });
    h.legal();
}

#[test]
fn a_power_loss_keeps_what_a_flush_covered() {
    story(|h| {
        h.write(0);
        h.flush(0);
        h.down(0, DiskLeft::SyncedAtLeast);
        h.read(0, ZERO);
    })
    .illegal("lost_flushed_write");
    story(|h| {
        let a = h.write(0);
        h.write(0);
        h.flush(0);
        h.down(0, DiskLeft::SyncedAtLeast);
        h.read(0, w(a));
    })
    .illegal("lost_flushed_write");
}

#[test]
fn fua_covers_itself_and_what_came_before() {
    for lose_first in [false, true] {
        let mut h = H::new();
        let a = h.write(0);
        let s = h.send(0, 0, Io::Write { page: 1, pages: 1, fua: true, fill: Fill::Own });
        h.answer(s, Answer::Ok);
        h.down(0, DiskLeft::SyncedAtLeast);
        if lose_first {
            h.read(0, ZERO);
            h.illegal("lost_flushed_write");
        } else {
            h.read(0, w(a));
            h.legal();
        }
    }
    let h = story(|h| {
        let s = h.send(0, 0, Io::Write { page: 0, pages: 1, fua: true, fill: Fill::Own });
        h.answer(s, Answer::Ok);
        h.down(0, DiskLeft::SyncedAtLeast);
        h.read(0, ZERO);
    });
    h.illegal("lost_flushed_write");
}

#[test]
fn the_first_read_after_a_power_loss_settles_the_page() {
    let mut h = H::new();
    let a = h.write(0);
    h.flush(0);
    let b = h.write(0);
    h.down(0, DiskLeft::SyncedAtLeast);
    h.read(0, w(b));
    h.read(0, w(a));
    h.illegal("unsettled");
}

#[test]
fn an_unread_page_stays_open_through_a_flush_and_is_then_covered() {
    // Flushed after the power loss and never read: whichever is there is there for good.
    for found_a in [true, false] {
        let mut h = H::new();
        let a = h.write(0);
        h.flush(0);
        let b = h.write(0);
        h.down(0, DiskLeft::SyncedAtLeast);
        h.flush(0);
        h.down(0, DiskLeft::SyncedAtLeast);
        h.read(0, w(if found_a { a } else { b }));
        h.down(0, DiskLeft::SyncedAtLeast);
        h.read(0, w(if found_a { a } else { b }));
        h.legal();
    }
    // Read, then flushed: the other one is gone.
    let mut h = H::new();
    let a = h.write(0);
    h.flush(0);
    let b = h.write(0);
    h.down(0, DiskLeft::SyncedAtLeast);
    h.read(0, w(a));
    h.flush(0);
    h.down(0, DiskLeft::SyncedAtLeast);
    h.read(0, w(b));
    h.illegal("unsettled");
}

#[test]
fn a_second_power_loss_may_undo_an_uncovered_survivor() {
    let mut h = H::new();
    let a = h.write(0);
    h.flush(0);
    let b = h.write(0);
    h.down(0, DiskLeft::SyncedAtLeast);
    h.read(0, w(b));
    h.down(0, DiskLeft::SyncedAtLeast);
    h.read(0, w(a));
    h.legal();
    // A kill undoes nothing.
    let mut h = H::new();
    let a = h.write(0);
    h.flush(0);
    let b = h.write(0);
    h.down(0, DiskLeft::SyncedAtLeast);
    h.read(0, w(b));
    h.down(0, DiskLeft::Whole);
    h.read(0, w(a));
    h.illegal("unsettled");
}

#[test]
fn a_torn_page_may_be_published_by_the_background_flush() {
    let mut h = H::new();
    h.write(0);
    h.down(0, DiskLeft::SyncedAtLeast);
    h.takeover();
    h.read(1, Page::Torn);
    h.legal();
}

#[test]
fn only_power_loss_over_an_unflushed_write_may_tear() {
    story(|h| {
        h.write(0);
        h.down(0, DiskLeft::SyncedAtLeast);
        h.read(0, Page::Torn);
    })
    .legal();
    story(|h| {
        h.write(0);
        h.down(0, DiskLeft::SyncedAtLeast);
        h.read(0, Page::Garbage);
    })
    .illegal("garbage");
    story(|h| {
        h.write(0);
        h.flush(0);
        h.down(0, DiskLeft::SyncedAtLeast);
        h.read(0, Page::Torn);
    })
    .illegal("garbage");
    story(|h| {
        h.write(0);
        h.down(0, DiskLeft::Whole);
        h.read(0, Page::Torn);
    })
    .illegal("garbage");
}

#[test]
fn a_lost_disk_must_be_refused() {
    let h = story(|h| {
        h.down(0, DiskLeft::Nothing);
        h.ctl(1, 0, attach(1), 2);
    });
    h.illegal("served_a_lost_cache");
    // The same node with a new disk is another disk.
    let h = story(|h| {
        h.down(0, DiskLeft::Nothing);
        h.ctl(0, 0, attach(0), 2);
    });
    h.illegal("served_a_lost_cache");
    // And it must not go on serving without an attach.
    let h = story(|h| {
        h.down(0, DiskLeft::Nothing);
        h.read(0, ZERO);
    });
    h.illegal("served_a_lost_cache");
    // Bug 29: a drain does not clear the mark.
    let h = story(|h| {
        h.write(0);
        h.ctl(0, 0, DRAIN, 1);
        h.down(0, DiskLeft::Nothing);
        h.ctl(1, 0, attach(1), 2);
    });
    h.illegal("served_a_lost_cache");
    // Nor does a takeover of a node that only stalls.
    story(|h| {
        h.ctl(1, 0, attach(1), 2);
    })
    .illegal("served_a_lost_cache");
}

/// Seed 94251: a stop cleared the mark of a volume that owed nothing, the disk was lost, and the guest read before the attach was answered.
#[test]
fn a_replaced_disk_may_serve_while_its_attach_is_in_flight() {
    let served = |stopped: bool| {
        let mut h = H::new();
        if stopped {
            h.push(What::Fault { step: 90, fault: Fault::Stop { node: 0 } });
        }
        h.down(0, DiskLeft::Nothing);
        let s = h.call(0, 0, attach(0), 2);
        h.read(0, ZERO);
        h.answer(s, Answer::Ok);
        h.read(0, ZERO);
        h
    };
    served(true).legal();
    served(false).illegal("served_a_lost_cache");
}

/// Seed 6010: the answer of a machine that was being replaced arrived just after it.
#[test]
fn an_answer_of_the_machine_that_was_replaced_is_not_its_successors() {
    let mut h = H::new();
    let s = h.send(0, 0, Io::Zero { page: 0, pages: 1, trim: false, fua: false, cut: [0, 0] });
    h.down(0, DiskLeft::Nothing);
    h.answer(s, Answer::Ok);
    h.legal();
}

#[test]
fn a_clean_detach_moves_everything() {
    let mut h = H::new();
    h.write(0);
    let b = h.write(0);
    h.ctl(0, 0, DETACH, 1);
    h.ctl(1, 0, attach(1), 2);
    h.read(1, w(b));
    h.legal();
    h.read(1, ZERO);
    h.illegal("lost_flushed_write");
    let h = story(|h| {
        let a = h.write(0);
        h.write(0);
        h.ctl(0, 0, DETACH, 1);
        h.ctl(1, 0, attach(1), 2);
        h.read(1, w(a));
    });
    h.illegal("lost_flushed_write");
}

#[test]
fn an_unanswered_detach_may_have_cleared_the_mark() {
    let mut h = H::new();
    let a = h.write(0);
    h.call(0, 0, DETACH, 1);
    h.ctl(1, 0, attach(1), 2);
    // Nothing says the detach published.
    h.read(1, ZERO);
    h.legal();
    let mut h = H::new();
    let s = h.call(0, 0, DETACH, 1);
    h.answer(s, Answer::Refused { status: 409, code: "detaching".into() });
    h.ctl(1, 0, attach(1), 2);
    h.illegal("served_a_lost_cache");
    let _ = a;
}

#[test]
fn a_resize_that_fails_may_have_detached() {
    let grow = Control::Resize { grow_pages: 32 };
    let failed = |status| {
        let mut h = H::new();
        let s = h.call(0, 0, grow, 1);
        h.answer(s, Answer::Refused { status, code: "io".into() });
        h
    };
    let mut h = failed(500);
    h.ctl(1, 0, attach(1), 2);
    h.legal();
    // The one that is refused did nothing, and one of a node that never held the volume cannot clear its holder's mark.
    let mut h = failed(400);
    h.ctl(1, 0, attach(1), 2);
    h.illegal("served_a_lost_cache");
    let mut h = H::new();
    let s = h.call(1, 0, grow, 2);
    h.answer(s, Answer::Refused { status: 500, code: "io".into() });
    h.ctl(1, 0, attach(1), 2);
    h.illegal("served_a_lost_cache");
}

#[test]
fn a_refused_fork_leaves_nothing_to_the_next_create() {
    let forked = |statuses: &[u16]| {
        let mut h = H::new();
        let a = h.write(0);
        for &status in statuses {
            let s = h.call(0, 1, Control::Fork { on: 0, from: Source::Volume(0) }, 1);
            h.answer(s, Answer::Refused { status, code: "x".into() });
        }
        h.ctl(0, 1, Control::Create { on: 0 }, 1);
        (h, a)
    };
    let (mut h, _) = forked(&[409, 409]);
    h.read_at(0, 1, ZERO);
    h.legal();
    let (mut h, a) = forked(&[409]);
    h.read_at(0, 1, w(a));
    h.illegal("future_or_foreign_write");
    // One that failed may have made it.
    let (mut h, a) = forked(&[500, 409]);
    h.read_at(0, 1, w(a));
    h.legal();
}

/// Seed 700285: a fork made its head and was never answered, its disk was lost, and a plain create then made another volume of that name.
#[test]
fn a_plain_create_is_not_the_volume_a_lost_fork_made() {
    let after = |first: Control| {
        let mut h = H::new();
        h.call(0, 1, first, 1);
        h.down(0, DiskLeft::Nothing);
        let s = h.call(0, 1, first, 1);
        h.answer(s, Answer::Refused { status: 409, code: "cache_lost".into() });
        h.ctl(0, 1, Control::Create { on: 0 }, 1);
        h
    };
    after(Control::Fork { on: 0, from: Source::Volume(0) }).legal();
    // The same plain create, answered Ok on the empty disk after it was refused there.
    after(Control::Create { on: 0 }).illegal("served_a_lost_cache");
}

#[test]
fn a_rollback_goes_back_no_further_than_the_last_publish() {
    for newer in [false, true] {
        let mut h = H::new();
        let a = h.write(0);
        h.ctl(0, 0, DRAIN, 1);
        let b = h.write(0);
        h.flush(0);
        h.down(0, DiskLeft::Nothing);
        h.takeover();
        // What was flushed but never published may be gone, or the background flush may have published it.
        h.read(1, w(if newer { b } else { a }));
        h.legal();
        h.read(1, w(if newer { a } else { b }));
        h.illegal("unsettled");
    }
    let h = story(|h| {
        h.write(0);
        h.ctl(0, 0, DRAIN, 1);
        h.down(0, DiskLeft::Nothing);
        h.takeover();
        h.read(1, ZERO);
    });
    h.illegal("lost_flushed_write");
}

#[test]
fn a_superseded_owner_may_answer_its_own_guest() {
    let mut h = H::new();
    let a = h.write(0);
    let early = h.open(0);
    h.takeover();
    let b = h.write(0);
    h.answer(early, Answer::Ok);
    h.read(0, w(b));
    h.read(0, w(a));
    // What it was sent before the new attach may have been published.
    h.read(1, w(early));
    h.legal();
}

#[test]
fn a_write_to_a_superseded_owner_never_reaches_the_new_one() {
    let mut h = H::new();
    h.takeover();
    let late = h.write(0);
    h.read(1, w(late));
    h.illegal("future_or_foreign_write");
}

#[test]
fn a_superseded_owner_must_not_say_it_published() {
    for op in [DRAIN, DETACH, SNAPSHOT] {
        let mut h = H::new();
        h.takeover();
        h.write(0);
        h.ctl(0, 0, op, 1);
        h.illegal("old_owner_published");
        // With nothing owed it may drain or detach, which then write nothing. A cut writes the head whatever it owes.
        let mut h = H::new();
        h.write(0);
        h.takeover();
        h.ctl(0, 0, op, 1);
        if op == SNAPSHOT {
            h.illegal("old_owner_published");
        } else {
            h.legal();
        }
        // And refused it may, owing.
        let mut h = H::new();
        h.takeover();
        h.write(0);
        h.refused(0, op, 1, "superseded");
        h.legal();
    }
}

#[test]
fn a_snapshot_holds_one_moment_of_the_volume() {
    let snap = Source::Snapshot(0, 0);
    // A write racing the snapshot is in it or not, and every fork agrees.
    for in_it in [true, false] {
        let mut h = H::new();
        let a = h.write(0);
        let s = h.call(0, 0, SNAPSHOT, 1);
        let b = h.open(0);
        h.answer(s, Answer::Snapshot(1));
        h.answer(b, Answer::Ok);
        let c = h.write(0);
        h.fork(1, snap);
        h.fork(2, snap);
        h.read_at(0, 1, w(if in_it { b } else { a }));
        h.read_at(0, 2, w(if in_it { b } else { a }));
        h.read(0, w(c));
        h.legal();
        h.fork(3, snap);
        h.read_at(0, 3, w(if in_it { a } else { b }));
        h.illegal("copy_changed");
    }
}

#[test]
fn a_snapshot_misses_nothing_answered_before_it() {
    let mut h = H::new();
    let a = h.write(0);
    h.write(0);
    h.snapshot();
    h.fork(1, Source::Snapshot(0, 0));
    h.read_at(0, 1, w(a));
    h.illegal("copy_missed_write");
    let h = story(|h| {
        h.write(0);
        h.fork(1, Source::Volume(0));
        h.read_at(0, 1, ZERO);
    });
    h.illegal("copy_missed_write");
}

#[test]
fn a_copy_never_sees_what_came_after() {
    let mut h = H::new();
    let a = h.write(0);
    h.snapshot();
    let base = Control::Promote { nth: 0, base: 7 };
    h.ctl(0, 0, base, 1);
    let b = h.write(0);
    h.fork(1, Source::Base(7));
    h.read_at(0, 1, w(a));
    h.legal();
    h.read_at(0, 1, w(b));
    h.illegal("copy_changed");
}

/// Seed 44565: a promote that no one answered (its daemon was handed off) stored nothing, and the next one made the base.
#[test]
fn a_base_is_what_the_answered_promote_stored() {
    let mut h = H::new();
    let a = h.write(0);
    h.snapshot();
    let b = h.write(0);
    h.snapshot();
    h.call(0, 0, Control::Promote { nth: 0, base: 7 }, 1);
    h.ctl(0, 0, Control::Promote { nth: 1, base: 7 }, 1);
    h.fork(1, Source::Base(7));
    h.read_at(0, 1, w(b));
    h.legal();
    h.read_at(0, 1, w(a));
    h.illegal("copy_missed_write");
}

#[test]
fn a_fork_lives_its_own_life_and_is_forked_in_turn() {
    let mut h = H::new();
    let a = h.write(0);
    h.fork(1, Source::Volume(0));
    let own = h.write_at(0, 1);
    h.read_at(0, 1, w(own));
    h.read(0, w(a));
    h.fork(2, Source::Volume(1));
    h.read_at(0, 2, w(own));
    h.legal();
    h.read_at(0, 2, w(a));
    h.illegal("copy_missed_write");
}

#[test]
fn a_purged_name_starts_again_blank() {
    let mut h = H::new();
    h.write(0);
    h.ctl(0, 0, Control::Purge, 1);
    h.ctl(0, 0, Control::Create { on: 0 }, 2);
    h.read(0, ZERO);
    h.legal();
}

#[test]
fn a_fork_takes_nothing_of_a_source_made_anew_while_it_ran() {
    for from in [Source::Volume(0), Source::Snapshot(0, 0)] {
        let history = || {
            let mut h = H::new();
            let old = h.write(0);
            h.snapshot();
            let fork = h.call(0, 1, Control::Fork { on: 0, from }, 1);
            h.ctl(0, 0, Control::Purge, 1);
            h.ctl(0, 0, Control::Create { on: 0 }, 2);
            let new = h.write(0);
            h.answer(fork, Answer::Ok);
            (h, old, new)
        };
        let (mut h, old, _) = history();
        h.read_at(0, 1, w(old));
        h.legal();
        // The request names the incarnation it was sent for.
        let (mut h, _, new) = history();
        h.read_at(0, 1, w(new));
        h.illegal("copy_changed");
    }
}

#[test]
fn a_fork_outlives_a_source_purged_before_it_answered() {
    for from in [Source::Volume(0), Source::Snapshot(0, 0)] {
        let history = || {
            let mut h = H::new();
            let old = h.write(0);
            let copied = h.write(0);
            h.snapshot();
            let fork = h.call(0, 1, Control::Fork { on: 0, from }, 1);
            h.ctl(0, 0, Control::Purge, 1);
            h.answer(fork, Answer::Ok);
            (h, old, copied)
        };
        let (mut h, _, copied) = history();
        h.read_at(0, 1, w(copied));
        h.legal();
        let (mut h, old, _) = history();
        h.read_at(0, 1, w(old));
        h.illegal("copy_missed_write");
    }
}

#[test]
fn a_plain_create_after_a_fork_that_failed_may_be_blank_or_the_copy() {
    let history = |refused: bool| {
        let mut h = H::new();
        let (old, copied) = (h.write(0), h.write(0));
        let fork = h.call(0, 1, Control::Fork { on: 0, from: Source::Volume(0) }, 1);
        h.answer(fork, Answer::Refused { status: if refused { 409 } else { 500 }, code: "unnamed".into() });
        h.ctl(0, 1, Control::Create { on: 0 }, 1);
        (h, old, copied)
    };
    for blank in [true, false] {
        let (mut h, _, copied) = history(false);
        h.read_at(0, 1, if blank { ZERO } else { w(copied) });
        h.legal();
    }
    let (mut h, old, _) = history(false);
    h.read_at(0, 1, w(old));
    h.illegal("copy_missed_write");
    // A fork that certainly did nothing leaves nothing.
    let (mut h, _, copied) = history(true);
    h.read_at(0, 1, w(copied));
    h.illegal("future_or_foreign_write");
}

/// Seed 203420: a fork of a snapshot failed, the snapshot went, and the name was then forked from a base. A head made for the first would have
/// refused the second (`name_exists`), so what was answered Ok is the second's copy and never the first's.
#[test]
fn a_fork_is_of_the_source_its_own_request_named() {
    for second in [true, false] {
        let mut h = H::new();
        let first = h.write(0);
        h.snapshot();
        let other = h.write(0);
        h.snapshot();
        h.ctl(0, 0, Control::Promote { nth: 1, base: 7 }, 1);
        let failed = h.call(0, 1, Control::Fork { on: 0, from: Source::Snapshot(0, 0) }, 1);
        h.answer(failed, Answer::Refused { status: 500, code: "unnamed".into() });
        h.fork(1, Source::Base(7));
        h.read_at(0, 1, w(if second { other } else { first }));
        if second { h.legal() } else { h.illegal("copy_missed_write") }
    }
}

/// Two forks of different sources failed, and either may have made what a plain create then answers.
#[test]
fn a_plain_create_after_two_forks_that_failed_may_be_either() {
    for pick in 0..4 {
        let mut h = H::new();
        let a = h.write(0);
        h.snapshot();
        let b = h.write(0);
        h.snapshot();
        let c = h.write(0);
        for nth in [0, 1] {
            let failed = h.call(0, 1, Control::Fork { on: 0, from: Source::Snapshot(0, nth) }, 1);
            h.answer(failed, Answer::Refused { status: 500, code: "unnamed".into() });
        }
        h.ctl(0, 1, Control::Create { on: 0 }, 1);
        h.read_at(0, 1, [w(a), w(b), ZERO, w(c)][pick]);
        if pick < 3 { h.legal() } else { h.illegal("copy_changed") }
    }
}

#[test]
fn a_fork_of_a_volume_purged_before_it_was_asked_for_is_refused() {
    let mut h = H::new();
    h.write(0);
    h.ctl(0, 0, Control::Purge, 1);
    h.fork(1, Source::Volume(0));
    h.illegal("fork_of_nothing");
}

#[test]
fn a_crash_of_the_disk_does_not_take_from_the_store() {
    // `b` may have been published by the background flush before the crash put the disk back to the drained `a`.
    let mut h = H::new();
    let a = h.write(0);
    h.ctl(0, 0, DRAIN, 1);
    let b = h.write(0);
    h.down(0, DiskLeft::SyncedAtLeast);
    h.read(0, w(a));
    h.down(0, DiskLeft::Nothing);
    h.takeover();
    h.read(1, w(b));
    h.legal();
}

// Calls that overlap: a replaced holder's and the new owner's.

fn takeover_to(to: NodeId) -> Control {
    Control::Takeover { to, accept_loss: true }
}

/// Node 0 is replaced by node 1, and `while_attaching` runs while the attach is in flight.
fn overlapped(h: &mut H, while_attaching: impl FnOnce(&mut H) -> StepId) -> StepId {
    h.refused(1, attach(1), 2, "cache_lost");
    h.rollback(1, 0, 2);
    let a = h.call(1, 0, takeover_to(1), 2);
    let other = while_attaching(h);
    h.answer(a, Answer::Ok);
    other
}

#[test]
fn a_replaced_holders_detach_clears_no_mark_but_its_own() {
    let history = || {
        let mut h = H::new();
        let d = overlapped(&mut h, |h| h.call(0, 0, DETACH, 1));
        h.answer(d, Answer::Ok);
        h
    };
    // Node 1's mark stands, whenever the detach ran.
    let mut h = history();
    h.ctl(1, 0, attach(1), 2);
    h.legal();
    h.ctl(2, 0, attach(2), 3);
    h.illegal("served_a_lost_cache");
}

#[test]
fn an_attach_may_run_after_a_detach_sent_after_it() {
    let mut h = H::new();
    let a = h.call(1, 0, attach(1), 2);
    let d = h.call(0, 0, DETACH, 1);
    h.answer(a, Answer::Ok);
    h.answer(d, Answer::Ok);
    h.legal();
    // The detach cannot have run after it: node 1 holds the mark.
    h.ctl(2, 0, attach(2), 3);
    h.illegal("served_a_lost_cache");
}

#[test]
fn a_refused_attach_does_not_take_back_a_detach_it_crossed() {
    let mut h = H::new();
    let d = h.call(0, 0, DETACH, 1);
    let a = h.call(1, 0, attach(1), 2);
    h.answer(d, Answer::Ok);
    h.answer(a, Answer::Refused { status: 409, code: "cache_lost".into() });
    h.ctl(1, 0, attach(1), 3);
    h.legal();
}

#[test]
fn an_unanswered_call_has_run_or_not_when_its_node_is_gone() {
    let mut h = H::new();
    h.call(0, 0, DETACH, 1);
    h.down(0, DiskLeft::Whole);
    h.ctl(1, 0, attach(1), 2);
    h.legal();
    let mut h = H::new();
    h.call(1, 0, attach(1), 2);
    h.down(1, DiskLeft::Whole);
    // It never took the mark from node 0.
    h.ctl(2, 0, attach(2), 3);
    h.illegal("served_a_lost_cache");
}

#[test]
fn what_was_sent_to_a_holder_says_nothing_once_another_has_served() {
    for op in [DRAIN, DETACH] {
        let mut h = H::new();
        let a = h.write(0);
        h.ctl(0, 0, DRAIN, 1);
        h.takeover();
        h.stale();
        let d = h.call(0, 0, op, 1);
        let b = h.write(1);
        h.flush(1);
        // Back to node 0, and the old call's answer arrives.
        h.refused(0, attach(0), 3, "cache_lost");
        h.rollback(0, 0, 3);
        h.ctl(0, 0, attach(0), 3);
        h.answer(d, Answer::Ok);
        // Node 1's write was flushed to its own disk and never published.
        h.read(0, w(a));
        h.legal();
        h.read(0, w(b));
        h.illegal("unsettled");
    }
}

#[test]
fn a_write_answered_after_its_holder_was_replaced_forces_nothing() {
    for found_new in [false, true] {
        let mut h = H::new();
        let a = h.write(0);
        h.ctl(0, 0, DRAIN, 1);
        let b = h.open(0);
        h.takeover();
        h.answer(b, Answer::Ok);
        h.read(1, w(if found_new { b } else { a }));
        h.legal();
    }
}

#[test]
fn a_read_answered_after_its_holder_was_replaced_is_not_judged() {
    let mut h = H::new();
    let a = h.write(0);
    h.write(0);
    let r = h.send(0, 0, Io::Read { page: 0, pages: 1 });
    h.takeover();
    h.answer(r, Answer::Pages(vec![w(a)]));
    h.legal();
}

#[test]
fn a_detach_that_says_what_it_dropped_promises_nothing() {
    // Of a replaced holder: its writes were lost at the takeover.
    let mut h = H::new();
    h.takeover();
    h.write(0);
    let d = h.request(0, 0, DETACH, Request::Detach, 1);
    h.answer(d, Answer::Dropped(1));
    h.read(1, ZERO);
    h.legal();
    // Of the owner, whom nobody replaced: saying so does not excuse the loss.
    let mut h = H::new();
    h.write(0);
    h.flush(0);
    let d = h.request(0, 0, DETACH, Request::Detach, 1);
    h.answer(d, Answer::Dropped(1));
    h.illegal("owner_dropped_writes");
}

#[test]
fn a_replaced_holder_must_not_say_it_cut_or_tagged() {
    for op in [SNAPSHOT, Control::Detach] {
        let request = if op == SNAPSHOT { Request::Snapshot } else { Request::Tag };
        let mut h = H::new();
        h.takeover();
        h.stale();
        let s = h.request(0, 0, op, request, 1);
        h.answer(s, Answer::Ok);
        h.illegal("old_owner_published");
        // Sent before the newer attach was answered, it may have run before it.
        let mut h = H::new();
        let s = overlapped(&mut h, |h| h.request(0, 0, op, request, 1));
        h.answer(s, Answer::Ok);
        h.legal();
    }
    // A drain or a detach that owes nothing has nothing to say no to.
    let mut h = H::new();
    h.takeover();
    h.ctl(0, 0, DRAIN, 1);
    h.ctl(0, 0, DETACH, 1);
    h.legal();
}

#[test]
fn a_replaced_holders_snapshot_is_no_snapshot_of_the_volume() {
    let mut h = H::new();
    let s = overlapped(&mut h, |h| {
        h.stale();
        h.call(0, 0, SNAPSHOT, 1)
    });
    h.answer(s, Answer::Snapshot(7));
    // The plan's first snapshot is the next one, taken by node 1.
    let b = h.write(1);
    let n = h.call(1, 0, SNAPSHOT, 2);
    h.answer(n, Answer::Snapshot(8));
    h.ctl(1, 1, Control::Fork { on: 1, from: Source::Snapshot(0, 0) }, 1);
    h.read_at(1, 1, w(b));
    h.legal();
}

// Equal bytes: `Fill::Like` puts one write's value wherever another asks.

fn like(h: &mut H, vol: Vol, other: StepId) -> StepId {
    let s = h.send(0, vol, Io::Write { page: 0, pages: 1, fua: false, fill: Fill::Like(other) });
    h.answer(s, Answer::Ok);
    s
}

#[test]
fn a_write_of_equal_bytes_is_read_as_the_value_it_repeats() {
    let h = |found: fn(StepId, StepId) -> StepId| {
        let mut h = H::new();
        h.ctl(0, 1, Control::Create { on: 0 }, 1);
        let a = h.write(0);
        let b = like(&mut h, 1, a);
        h.read_at(0, 1, w(found(a, b)));
        h
    };
    h(|a, _| a).legal();
    h(|_, b| b).illegal("future_or_foreign_write");
    // Written over and then back: the old value is the newest again.
    let mut h = H::new();
    let a = h.write(0);
    let b = h.write(0);
    like(&mut h, 0, a);
    h.read(0, w(a));
    h.legal();
    h.read(0, w(b));
    h.illegal("stale_read");
}

#[test]
fn a_copy_is_judged_by_what_its_source_held() {
    // The source wrote the value the fork finds before the cut: the cut missed the write over it.
    let mut h = H::new();
    let a = h.write(0);
    h.write(0);
    h.fork(1, Source::Volume(0));
    h.read_at(0, 1, w(a));
    h.illegal("copy_missed_write");
    // Another volume wrote the value before the cut; the source only after it: the copy changed.
    let mut h = H::new();
    h.ctl(0, 2, Control::Create { on: 0 }, 1);
    let other = h.write_at(0, 2);
    h.write(0);
    h.fork(1, Source::Volume(0));
    like(&mut h, 0, other);
    h.read_at(0, 1, w(other));
    h.illegal("copy_changed");
    // A fork that wrote equal bytes itself has its own write, not a fault of the copy.
    let mut h = H::new();
    let a = h.write(0);
    h.fork(1, Source::Volume(0));
    like(&mut h, 1, a);
    h.zero();
    h.read_at(0, 1, w(a));
    h.legal();
}

/// A rollback that timed out (`to` is stalled) and a takeover by node 1 that is refused while the mark still stands.
fn timed_out_rollback(h: &mut H, answer: Answer) {
    h.refused(2, attach(2), 2, "cache_lost");
    let s = h.request(2, 0, takeover_to(2), Request::Rollback, 2);
    h.answer(s, answer);
    h.refused(1, attach(1), 3, "cache_lost");
}

#[test]
fn a_rollback_that_timed_out_may_land_after_a_refusal() {
    let mut h = H::new();
    timed_out_rollback(&mut h, Answer::TimedOut);
    h.ctl(1, 0, attach(1), 4);
    h.legal();
    // It lands once: it cannot clear node 1's mark as well.
    h.ctl(2, 0, attach(2), 5);
    h.illegal("served_a_lost_cache");
}

#[test]
fn only_a_rollback_still_in_its_node_lands_late() {
    for answer in [Answer::Refused { status: 409, code: "still_attached".into() }, Answer::Refused { status: 500, code: "unnamed".into() }] {
        let mut h = H::new();
        timed_out_rollback(&mut h, answer);
        h.ctl(1, 0, attach(1), 4);
        h.illegal("served_a_lost_cache");
    }
    // The node died after the deadline and before the refusal.
    let mut h = H::new();
    h.refused(2, attach(2), 2, "cache_lost");
    let s = h.request(2, 0, takeover_to(2), Request::Rollback, 2);
    h.answer(s, Answer::TimedOut);
    h.down(2, DiskLeft::Whole);
    h.refused(1, attach(1), 3, "cache_lost");
    h.ctl(1, 0, attach(1), 4);
    h.illegal("served_a_lost_cache");
}

#[test]
fn a_rollback_nobody_heard_of_may_have_dropped_the_holders_writes() {
    let history = |answer: Option<Answer>| {
        let mut h = H::new();
        h.write(0);
        h.refused(1, attach(1), 2, "cache_lost");
        let s = h.request(1, 0, takeover_to(1), Request::Rollback, 2);
        if let Some(answer) = answer {
            h.answer(s, answer);
        }
        h.down(1, DiskLeft::Nothing);
        h.ctl(0, 0, attach(0), 3);
        h
    };
    for answer in [None, Some(Answer::TimedOut), Some(Answer::Refused { status: 500, code: "unnamed".into() })] {
        let mut h = history(answer);
        h.read(0, Page::Zero);
        h.legal();
        // It ran once at most: the next attach finds what is written from here on.
        h.write(0);
        h.ctl(0, 0, attach(0), 4);
        h.read(0, Page::Zero);
        h.illegal("stale_read");
    }
    let mut h = history(Some(Answer::Refused { status: 409, code: "mark_moved".into() }));
    h.read(0, Page::Zero);
    h.illegal("stale_read");
}

#[test]
fn a_rollback_named_before_the_writer_came_back_may_not_be_accepted() {
    let history = |comes_back: bool| {
        let mut h = H::new();
        h.write(0);
        h.refused(1, attach(1), 2, "cache_lost");
        if comes_back {
            h.push(What::Fault { step: 90, fault: Fault::Kill { node: 0, down_ms: 0 } });
            h.down(0, DiskLeft::Whole);
        }
        h.write(0);
        let s = h.request(1, 0, Control::RollbackLate, Request::Rollback, 2);
        h.answer(s, Answer::Ok);
        h
    };
    history(false).legal();
    history(true).illegal("rolled_back_a_returned_writer");
}

/// A fork of volume 0 is asked for and not answered; the volume is written and `then` happens; the create is sent again and answered.
fn retried_fork(h: &mut H, then: impl FnOnce(&mut H) -> NodeId) {
    let fork = Control::Fork { on: 0, from: Source::Volume(0) };
    h.call(0, 1, fork, 1);
    h.write(0);
    let node = then(h);
    h.ctl(node, 1, Control::Fork { on: node, from: Source::Volume(0) }, 2);
}

#[test]
fn a_retried_fork_may_hold_what_a_crash_has_since_removed() {
    // Its first attempt stored the child, and the retry adopts it.
    for lose_the_disk in [false, true] {
        let history = || {
            let mut h = H::new();
            let before = h.write(0);
            h.flush(0);
            let replaced = h.write(0);
            h.flush(0);
            let mut during = 0;
            retried_fork(&mut h, |h| {
                during = h.events.len();
                h.ctl(0, 0, DRAIN, 1);
                if lose_the_disk {
                    h.down(0, DiskLeft::Nothing);
                    h.takeover();
                    1
                } else {
                    h.flush(0);
                    h.down(0, DiskLeft::Whole);
                    0
                }
            });
            (h, before, replaced)
        };
        // What the source held when the fork was first asked for.
        let (mut h, _, replaced) = history();
        h.read_at(u8::from(lose_the_disk), 1, w(replaced));
        h.legal();
        // What it had replaced before that.
        let (mut h, before, _) = history();
        h.read_at(u8::from(lose_the_disk), 1, w(before));
        h.illegal("copy_missed_write");
        // What was written after the answer.
        let (mut h, ..) = history();
        let after = h.write(u8::from(lose_the_disk));
        h.read_at(u8::from(lose_the_disk), 1, w(after));
        h.illegal("copy_changed");
    }
}

#[test]
fn a_fork_refused_and_asked_again_starts_its_window_again() {
    let mut h = H::new();
    let a = h.write(0);
    let fork = Control::Fork { on: 0, from: Source::Volume(0) };
    let first = h.call(0, 1, fork, 1);
    h.write(0);
    h.flush(0);
    h.down(0, DiskLeft::Whole);
    h.answer(first, Answer::Refused { status: 409, code: "name_exists".into() });
    h.fork(1, Source::Volume(0));
    h.read_at(0, 1, w(a));
    h.illegal("copy_missed_write");
}

/// `fsck` finds the index entry of volume 0's snapshot `sequence` naming nothing.
fn leftover(h: &mut H, sequence: u64) {
    let index = format!("snapshot-index:vol-0/1f/{sequence:020}");
    let finding = Finding {
        severity: Severity::Missing,
        family: "snapshot".into(),
        key: "k".into(),
        name: format!("snapshot:vol-0/vol-0@1f@{sequence}"),
        via: format!("{index}: not there"),
    };
    h.push(What::Stored { settled: true, findings: vec![finding], gc_error: None });
}

/// Snapshots 1 and 2, and a delete of the first that is answered `answer` (`None`: never).
fn deleted_snapshot(answer: Option<Answer>) -> H {
    let mut h = H::new();
    for sequence in [1, 2] {
        let s = h.call(0, 0, SNAPSHOT, 1);
        h.answer(s, Answer::Snapshot(sequence));
    }
    let delete = h.call(0, 0, Control::DeleteSnapshot { nth: 0 }, 1);
    if let Some(answer) = answer {
        h.answer(delete, answer);
    }
    h
}

#[test]
fn a_snapshot_delete_never_answered_ok_may_leave_its_index_entry() {
    let unnamed = Answer::Refused { status: 500, code: "unnamed".into() };
    for answer in [None, Some(Answer::TimedOut), Some(unnamed)] {
        let mut h = deleted_snapshot(answer);
        leftover(&mut h, 1);
        h.legal();
        // Nobody asked for the other one.
        leftover(&mut h, 2);
        h.illegal("missing_snapshot");
    }
}

#[test]
fn an_answered_or_refused_snapshot_delete_leaves_nothing_behind() {
    for answer in [Answer::Ok, Answer::Refused { status: 409, code: "superseded".into() }] {
        let mut h = deleted_snapshot(Some(answer));
        leftover(&mut h, 1);
        h.illegal("missing_snapshot");
    }
    // A retry that was answered Ok removed the entry.
    let mut h = deleted_snapshot(Some(Answer::TimedOut));
    h.ctl(0, 0, Control::DeleteSnapshot { nth: 0 }, 1);
    leftover(&mut h, 1);
    h.illegal("missing_snapshot");
    // A new volume of the name counts its sequences from the start.
    let mut h = deleted_snapshot(None);
    h.ctl(0, 0, Control::Purge, 1);
    h.ctl(0, 0, Control::Create { on: 0 }, 2);
    leftover(&mut h, 1);
    h.illegal("missing_snapshot");
}

#[test]
fn a_fork_never_answered_ok_may_leave_the_entry_of_the_cut_it_made() {
    let forked = |answer| {
        let mut h = H::new();
        let s = h.call(0, 0, SNAPSHOT, 1);
        h.answer(s, Answer::Snapshot(1));
        let fork = h.call(0, 1, Control::Fork { on: 0, from: Source::Volume(0) }, 1);
        h.answer(fork, answer);
        h
    };
    // Sequence 2 was told to nobody: it is the fork's own.
    let mut h = forked(Answer::TimedOut);
    leftover(&mut h, 2);
    h.legal();
    leftover(&mut h, 1);
    h.illegal("missing_snapshot");
    let mut h = forked(Answer::Ok);
    leftover(&mut h, 2);
    h.illegal("missing_snapshot");
}

impl H {
    /// A flip in the data file of `vol` on `node`, at `page`.
    fn rot(&mut self, node: NodeId, vol: Vol, page: u32) {
        self.push(What::Rotted { node, file: format!("vol-{vol}.cache"), vol: Some(vol), page: Some(page) });
    }
    fn power_cycle(&mut self, node: NodeId) {
        self.down(node, DiskLeft::Whole);
        self.push(What::Up(self.boot(node)));
    }
}

fn flip(step: StepId) -> Page {
    Page::Flipped(Some(step))
}

#[test]
fn a_flip_in_a_data_file_may_be_read_on_its_disk_at_that_page() {
    let hit = |vol, page| {
        let mut h = H::new();
        h.ctl(0, 1, Control::Create { on: 0 }, 1);
        let a = h.write(0);
        h.rot(0, vol, page);
        h.read(0, flip(a));
        h
    };
    hit(0, 0).legal();
    hit(0, 1).illegal("damaged_bytes");
    hit(1, 0).illegal("damaged_bytes");
}

#[test]
fn a_flip_never_excuses_old_bytes_zeros_or_another_page() {
    let after = |found: fn(StepId) -> Page| {
        let mut h = H::new();
        let a = h.write(0);
        h.write(0);
        h.rot(0, 0, 0);
        h.read(0, found(a));
        h
    };
    after(flip).illegal("stale_read");
    after(|_| Page::Flipped(None)).illegal("stale_read");
    after(|_| ZERO).illegal("stale_read");
    after(|_| Page::Garbage).illegal("damaged_bytes");
    // Zeros with a flipped bit, on a page that may hold zeros.
    story(|h| {
        h.rot(0, 0, 0);
        h.read(0, Page::Flipped(None));
    })
    .legal();
}

#[test]
fn a_flip_is_read_elsewhere_only_once_its_disk_may_have_uploaded_it() {
    let moved = |restarts: bool, lost: bool| {
        let mut h = H::new();
        let a = h.write(0);
        h.flush(0);
        h.down(0, DiskLeft::Whole);
        h.rot(0, 0, 0);
        if restarts {
            h.push(What::Up(h.boot(0)));
        }
        if lost {
            h.down(0, DiskLeft::Nothing);
        }
        h.takeover();
        h.read(1, flip(a));
        h
    };
    moved(true, false).legal();
    moved(true, true).legal();
    moved(false, false).illegal("damaged_bytes");
    moved(false, true).illegal("damaged_bytes");
    // A hit on a disk that does not hold the volume is uploaded by nobody.
    let mut h = H::new();
    let a = h.write(0);
    h.ctl(0, 0, DRAIN, 1);
    h.takeover();
    h.rot(0, 0, 0);
    h.power_cycle(0);
    h.read(1, flip(a));
    h.illegal("damaged_bytes");
}

#[test]
fn a_handoffs_successor_keeps_the_node_up_when_its_predecessor_goes() {
    let mut h = H::new();
    let a = h.write(0);
    h.flush(0);
    h.push(What::Up(Boot { node: 0, boot: 2 }));
    h.down(0, DiskLeft::Whole);
    h.rot(0, 0, 0);
    h.takeover();
    h.read(1, flip(a));
    h.legal();
}

#[test]
fn a_copy_carries_the_flips_uploaded_before_it_was_cut() {
    for (hit_first, nth) in [(true, 1), (false, 1), (true, 2), (false, 2)] {
        let mut h = H::new();
        let a = h.write(0);
        if hit_first {
            h.rot(0, 0, 0);
        }
        h.snapshot();
        if !hit_first {
            h.rot(0, 0, 0);
        }
        h.fork(1, Source::Snapshot(0, 0));
        let of = if nth == 2 {
            h.fork(2, Source::Volume(1));
            2
        } else {
            1
        };
        h.read_at(0, of, flip(a));
        if hit_first { h.legal() } else { h.illegal("damaged_bytes") }
    }
}

#[test]
fn a_flipped_unwitnessed_record_may_cost_unpublished_writes_of_its_volume_after_a_power_loss() {
    // `publish`: a drain covers the write before the cut. `lost`: the volume whose WAL's end was damaged, if any.
    let after = |publish: bool, lost: Option<Vol>, found: fn(StepId) -> Page| {
        let mut h = H::new();
        let a = h.write(0);
        h.flush(0);
        if publish {
            h.snapshot();
        }
        h.down(0, DiskLeft::SyncedAtLeast);
        if let Some(vol) = lost {
            h.push(What::LostTail { node: 0, vol });
        }
        h.push(What::Up(h.boot(0)));
        h.read(0, found(a));
        h
    };
    after(false, Some(0), |_| ZERO).legal();
    after(false, Some(0), w).legal();
    after(false, None, |_| ZERO).illegal("lost_flushed_write");
    after(false, Some(1), |_| ZERO).illegal("lost_flushed_write");
    after(true, Some(0), |_| ZERO).illegal("lost_flushed_write");
    after(false, Some(0), |_| Page::Garbage).illegal("garbage");
}

/// Every file of the cache directory that is not a data file, and a stored object, which no `Rotted` names.
#[test]
fn a_flip_anywhere_else_excuses_no_wrong_bytes() {
    for file in ["vol-0.wal", "vol-0.meta", "vol-0.token", "vol-0.attach", "vol-0.rotation", "vol-0.pool", ".node-holder", "a stored object"] {
        for found in [None, Some(Page::Flipped(None)), Some(ZERO), Some(Page::Garbage)] {
            let mut h = H::new();
            let a = h.write(0);
            h.flush(0);
            let in_store = file == "a stored object";
            if !in_store {
                let vol = file.starts_with("vol-0").then_some(0);
                h.push(What::Rotted { node: 0, file: file.into(), vol, page: None });
            }
            h.power_cycle(0);
            h.read(0, found.unwrap_or(flip(a)));
            let kind = match found {
                Some(Page::Zero) => "lost_flushed_write",
                _ if in_store => "garbage",
                _ => "damaged_bytes",
            };
            h.illegal(kind);
        }
    }
}

#[test]
fn a_read_tells_a_flipped_page_from_the_rest() {
    use crate::history::{PAGE, fill, read_stamp};
    let flipped = |from: [u8; PAGE], bits: &[usize]| {
        let mut b = from;
        bits.iter().for_each(|at| b[at / 8] ^= 1 << (at % 8));
        read_stamp(&b, 3)
    };
    for kind in [Fill::Own, Fill::Noise] {
        let page = fill(7, 3, kind);
        assert_eq!(flipped(page, &[]), w(7));
        // The last: in the step the header says.
        for at in [0, 9000, 8 * PAGE - 1, 33] {
            assert_eq!(flipped(page, &[at]), flip(7), "{kind:?}, bit {at}");
        }
    }
    assert_eq!(flipped([0; PAGE], &[77]), Page::Flipped(None));
    assert_eq!(read_stamp(&fill(7, 4, Fill::Own), 3), Page::Garbage, "another place");
    let mut torn = fill(7, 3, Fill::Own);
    torn[..512].copy_from_slice(&fill(8, 3, Fill::Own)[..512]);
    assert_eq!(read_stamp(&torn, 3), Page::Torn);
    torn[512..1024].copy_from_slice(&fill(8, 3, Fill::Noise)[512..1024]);
    torn[1024..1536].fill(0);
    assert_eq!(read_stamp(&torn, 3), Page::Torn);
    let mut moved = torn;
    moved[2048..2560].copy_from_slice(&fill(7, 4, Fill::Own)[2048..2560]);
    assert_eq!(read_stamp(&moved, 3), Page::Garbage, "a sector of another page");
    torn[2048..2304].copy_from_slice(&fill(8, 3, Fill::Own)[2048..2304]);
    torn[2304..2560].fill(0);
    assert_eq!(read_stamp(&torn, 3), Page::Garbage, "half a sector");
}

impl H {
    /// The operator's `glidefs bless`, answered or not.
    fn bless(&mut self, base: u8, image: u8, answer: Option<Answer>) {
        self.step += 1;
        let step = self.step;
        self.push(What::Bless { step, base, image });
        if let Some(answer) = answer {
            self.answer(step, answer);
        }
    }
}

/// `ARCHITECTURE.md`, "A bless never replaces another writer's base" and "a fork reads them via the parent manifest".
#[test]
fn a_fork_of_a_blessed_base_reads_the_image_and_nothing_else() {
    let forked = |page| {
        let mut h = H::new();
        h.bless(0, 1, Some(Answer::Ok));
        h.fork(1, Source::Base(0));
        h.read_at(0, 1, page);
        h
    };
    forked(w(crate::history::IMAGE)).legal();
    forked(ZERO).illegal("copy_missed_write");
}

#[test]
fn a_base_answered_published_is_never_answered_with_other_content() {
    let twice = |image| {
        let mut h = H::new();
        h.bless(0, 1, Some(Answer::Ok));
        h.bless(0, image, Some(Answer::Ok));
        h
    };
    twice(1).legal();
    twice(2).illegal("base_replaced");
}

/// Seed 97973: the write raced the first snapshot, so both snapshots may hold it, and the second promote found its own content there.
#[test]
fn a_base_promoted_twice_may_hold_what_raced_the_first_snapshot() {
    let twice = |raced: bool| {
        let mut h = H::new();
        let s = h.open(0);
        if !raced {
            h.answer(s, Answer::Ok);
        }
        h.snapshot();
        if raced {
            h.answer(s, Answer::Ok);
        } else {
            h.write(0);
        }
        h.snapshot();
        h.ctl(0, 0, Control::Promote { nth: 0, base: 7 }, 1);
        h.ctl(0, 0, Control::Promote { nth: 1, base: 7 }, 1);
        h
    };
    twice(true).legal();
    twice(false).illegal("base_replaced");
}

#[test]
fn a_bless_that_was_refused_or_killed_promises_nothing() {
    for answer in [None, Some(Answer::Refused { status: 500, code: "x".into() }), Some(Answer::TimedOut)] {
        let mut h = H::new();
        h.bless(0, 1, answer);
        h.bless(0, 2, Some(Answer::Ok));
        h.legal();
    }
}
