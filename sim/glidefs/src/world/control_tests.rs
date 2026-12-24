//! The caller against real nodes: each act on a healthy world, each refusal produced by a second caller, and each lost answer.
//! Each scenario runs in its own process, as there is one simulation per process.
use super::*;
use crate::history::{DiskLeft, Event, Page};
use crate::plan::{Control as Op, Io};
use crate::world::{IoReply, World, done};
use std::cell::Cell;
use std::process::Command;
use std::time::Duration;

/// Longer than any answer of a healthy node.
const IO_WITHIN: Duration = Duration::from_secs(30);

struct Stage {
    world: World,
    step: Cell<StepId>,
}

/// The calls one step made, with their answers.
type Calls = Vec<(Request, Option<Answer>)>;

impl Stage {
    fn run(&self, control: &Control, vol: Vol, op: Op) -> Calls {
        self.step.set(self.step.get() + 1);
        let id = self.step.get();
        control.step(&self.world, &plan::Step { id, gap_ms: 0, act: plan::Act::Control(vol, op), when: None }, vol, op);
        let events: Vec<Event> = self.world.history.events();
        events
            .iter()
            .filter_map(|e| match &e.what {
                What::Control { step, call, request, .. } if *step == id => {
                    let answer = events.iter().find_map(|a| match &a.what {
                        What::Answer { step, call: c, answer } if *step == id && c == call => Some(answer.clone()),
                        _ => None,
                    });
                    Some((*request, answer))
                }
                _ => None,
            })
            .collect()
    }

    /// Run a step whose every call succeeds.
    fn ok(&self, control: &Control, vol: Vol, op: Op) -> Vec<Request> {
        let calls = self.run(control, vol, op);
        assert!(
            !calls.is_empty() && calls.iter().all(|(_, a)| a.as_ref().is_some_and(|a| done(a) || matches!(a, Answer::Listed(_)))),
            "{op:?}: {calls:?}"
        );
        calls.into_iter().map(|c| c.0).collect()
    }

    fn io(&self, node: NodeId, vol: Vol, io: Io) -> Answer {
        self.step.set(self.step.get() + 1);
        match self.world.node(node).expect("a node").io(vol, self.step.get(), io, IO_WITHIN) {
            Some(IoReply::Answered(a)) => a,
            other => panic!("{io:?} of volume {vol} on node {node}: {other:?}"),
        }
    }

    /// Write one page and flush it, and say what was written.
    fn write(&self, node: NodeId, vol: Vol) -> Page {
        assert_eq!(self.io(node, vol, Io::Write { page: 3, pages: 1, fua: false, fill: plan::Fill::Own }), Answer::Ok);
        let wrote = Page::Written(self.step.get());
        assert_eq!(self.io(node, vol, Io::Flush), Answer::Ok);
        wrote
    }

    fn read(&self, node: NodeId, vol: Vol) -> Page {
        match self.io(node, vol, Io::Read { page: 3, pages: 1 }) {
            Answer::Pages(p) => p[0],
            other => panic!("read: {other:?}"),
        }
    }

    /// Make the next step's id even (a capture's cut) or odd (a volume's snapshot).
    fn parity(&self, even: bool) {
        if (self.step.get() + 1) % 2 == u32::from(even) {
            self.step.set(self.step.get() + 1);
        }
    }
}

fn refused(calls: &Calls, request: Request, code: &str) -> bool {
    calls.iter().any(|(r, a)| *r == request && matches!(a, Some(Answer::Refused { code: c, .. }) if c == code))
}

/// A second caller that knows what `of` knows, to do to GlideFS what `of` has not heard about.
fn rival(of: &Control) -> Control {
    Control { state: Mutex::new(of.state().clone()), replaces: Condvar::new(), rows: Mutex::default(), flying: Mutex::default(), lose: Mutex::default() }
}

fn lose(control: &Control, requests: &[Request]) {
    control.lose.lock().expect("a test's list").extend_from_slice(requests);
}

fn in_sim(name: &str, scenario: fn(&Stage, &Control)) {
    if std::env::var("SIM_SCENARIO").is_ok_and(|s| s == name) {
        let seed = std::env::var("SIM_SEED").expect("a seed").parse().expect("a number");
        let (passed, _) = simos::run(simos::Config { seed, schedule: simos::Schedule::Random { one_in: 2 }, trace: None, limit: Duration::from_secs(24 * 3600) }, || {
            let stage = Stage { world: World::start(seed, 2, Default::default()), step: Cell::new(0) };
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| scenario(&stage, &Control::new()))).is_ok()
        });
        std::process::exit(i32::from(!passed));
    }
    for seed in 0..4 {
        // The nodes' disks are under the temporary directory, so each process has its own.
        let dir = std::env::temp_dir().join(format!("glidefs-sim-{}-{name}-{seed}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("a directory for the disks");
        let out = Command::new(std::env::current_exe().expect("this program"))
            .args(["--exact", &format!("world::control::tests::{name}"), "--nocapture"])
            .env("SIM_SCENARIO", name)
            .env("SIM_SEED", seed.to_string())
            .env("TMPDIR", &dir)
            .output()
            .expect("the scenario runs");
        std::fs::remove_dir_all(&dir).expect("the disks go");
        assert!(out.status.success(), "seed {seed}: {}\n{}", out.status, String::from_utf8_lossy(&out.stderr));
    }
}

#[test]
fn every_act_succeeds_on_a_healthy_world() {
    in_sim("every_act_succeeds_on_a_healthy_world", |s, c| {
        use Request::*;
        assert_eq!(s.ok(c, 0, Op::Create { on: 0 }), [Create, Snapshot]);
        let wrote = s.write(0, 0);
        assert_eq!(s.ok(c, 0, Op::Drain), [Drain]);
        s.parity(false);
        assert_eq!(s.ok(c, 0, Op::Snapshot), [Snapshot]);
        s.parity(true);
        assert_eq!(s.ok(c, 0, Op::Snapshot), [Snapshot]);
        assert_eq!(s.ok(c, 0, Op::Attach { on: 0 }), [Attach]);
        assert_eq!(s.ok(c, 0, Op::Promote { nth: 0, base: 0 }), [Promote]);

        assert_eq!(s.ok(c, 1, Op::Fork { on: 0, from: Source::Volume(0) }), [Create, Attach]);
        assert_eq!(s.ok(c, 2, Op::Fork { on: 1, from: Source::Snapshot(0, 0) }), [Create, Snapshot, Detach, Attach]);
        assert_eq!(s.ok(c, 3, Op::Fork { on: 1, from: Source::Base(0) }), [Create, Snapshot]);
        for (node, vol) in [(0, 1), (1, 2), (1, 3)] {
            assert_eq!((c.attached(vol), s.read(node, vol)), (Some(node), wrote), "volume {vol}");
        }

        assert_eq!(s.ok(c, 0, Op::Detach), [Get, Get, Drain, Tag, Detach]);
        assert_eq!(s.ok(c, 0, Op::Snapshot), [Attach, Snapshot, Get, Drain, Tag, Detach]);
        assert_eq!(s.ok(c, 0, Op::Attach { on: 1 }), [Attach]);
        assert_eq!(s.read(1, 0), wrote);
        assert_eq!(s.ok(c, 0, Op::DeleteSnapshot { nth: 1 }), [DeleteSnapshot]);
        assert!(s.run(c, 0, Op::DeleteSnapshot { nth: 1 }).is_empty(), "deleted already");
        assert!(s.run(c, 0, Op::Purge).is_empty(), "attached");
        s.ok(c, 0, Op::Detach);
        assert_eq!(s.ok(c, 0, Op::Purge), [Purge]);
        assert_eq!(c.live(), [1, 2, 3]);
        assert_eq!(s.ok(c, 0, Op::Create { on: 0 }), [Create, Snapshot]);
        assert_eq!(s.read(0, 0), Page::Zero);
    });
}

#[test]
fn a_takeover_of_unpublished_writes_needs_the_loss_accepted() {
    in_sim("a_takeover_of_unpublished_writes_needs_the_loss_accepted", |s, c| {
        s.ok(c, 0, Op::Create { on: 0 });
        s.write(0, 0);
        let calls = s.run(c, 0, Op::Takeover { to: 1, accept_loss: false });
        assert!(refused(&calls, Request::Attach, "cache_lost") && calls.len() == 1, "{calls:?}");
        assert_eq!(c.attached(0), None);
        let calls = s.run(c, 0, Op::Attach { on: 1 });
        assert!(refused(&calls, Request::Attach, "cache_lost") && calls.len() == 1, "{calls:?}");
        let calls = s.run(c, 0, Op::Takeover { to: 1, accept_loss: true });
        assert!(refused(&calls, Request::Attach, "cache_lost"), "{calls:?}");
        assert_eq!(calls.iter().map(|c| c.0).collect::<Vec<_>>(), [Request::Attach, Request::Rollback, Request::Attach]);
        assert_eq!((c.attached(0), s.read(1, 0)), (Some(1), Page::Zero));
    });
}

#[test]
fn a_caller_that_was_overtaken_lets_go() {
    in_sim("a_caller_that_was_overtaken_lets_go", |s, c| {
        use Request::*;
        // Unpublished writes: the old holder's drain is refused `superseded`, and its purge `fenced`.
        s.ok(c, 0, Op::Create { on: 0 });
        s.write(0, 0);
        let other = rival(c);
        s.run(&other, 0, Op::Takeover { to: 1, accept_loss: true });
        assert_eq!(other.attached(0), Some(1));
        let calls = s.run(c, 0, Op::Detach);
        assert!(refused(&calls, Drain, "superseded"), "{calls:?}");
        assert_eq!(calls.iter().map(|c| c.0).collect::<Vec<_>>(), [Get, Get, Drain, Detach]);
        // GlideFS lets a superseded export go, and says that it owed blocks.
        assert!(matches!(calls.last(), Some((Detach, Some(Answer::Dropped(1..))))), "{calls:?}");
        let calls = s.run(c, 0, Op::Purge);
        assert!(refused(&calls, Purge, "fenced"), "{calls:?}");
        assert!(c.live().is_empty());
        // The volume still exists, and instd still has its reference: a create of that name attaches it, and never makes a second one.
        assert!(!s.run(c, 0, Op::Create { on: 0 }).iter().any(|call| call.0 == Create));

        // Nothing unpublished: the drain has nothing to do, and the tag is refused.
        s.ok(c, 1, Op::Create { on: 0 });
        s.run(&rival(c), 1, Op::Takeover { to: 1, accept_loss: true });
        let calls = s.run(c, 1, Op::Detach);
        assert!(refused(&calls, Tag, "fenced"), "{calls:?}");
        assert_eq!(calls.last().map(|c| c.0), Some(Detach));

        // An attach overtaken on its way: the newer placement has the higher lease.
        s.ok(c, 2, Op::Create { on: 0 });
        s.ok(c, 2, Op::Detach);
        let other = rival(c);
        s.ok(&other, 2, Op::Attach { on: 1 });
        s.ok(&other, 2, Op::Detach);
        let calls = s.run(c, 2, Op::Attach { on: 0 });
        assert!(refused(&calls, Attach, "fenced"), "{calls:?}");
        assert_eq!(c.attached(2), None);
    });
}

/// A new disk is a new holder, which GlideFS never lets adopt another's head: instd purges what the create made instead of sending it for ever.
#[test]
fn a_create_cut_short_whose_disk_is_lost_is_purged() {
    in_sim("a_create_cut_short_whose_disk_is_lost_is_purged", |s, c| {
        use Request::*;
        s.ok(c, 0, Op::Create { on: 0 });
        // The record as a node's death between the reply and the tag leaves it.
        let made = Making { op: Op::Create { on: 0 }, on: 0, from: Origin::Blank, token: c.volume(0).token };
        c.state().vols.get_mut(&0).expect("the record").life = Life::Making(made);
        let node = &s.world.nodes[0];
        node.power_off(DiskLeft::Nothing);
        node.new_holder();
        node.power_on();
        assert!(node.wait_up(IO_WITHIN));
        let calls = s.run(c, 0, Op::Drain);
        assert!(refused(&calls, Create, "name_exists"), "{calls:?}");
        assert_eq!(calls.iter().map(|c| c.0).collect::<Vec<_>>(), [Create, Purge]);
        assert_eq!(s.ok(c, 0, Op::Create { on: 0 }), [Create, Snapshot]);
    });
}

#[test]
fn a_resize_of_a_placed_volume_grows_it() {
    in_sim("a_resize_of_a_placed_volume_grows_it", |s, c| {
        s.ok(c, 0, Op::Create { on: 0 });
        let wrote = s.write(0, 0);
        s.ok(c, 0, Op::Resize { grow_pages: 64 });
        assert_eq!(c.attached(0), Some(0));
        assert_eq!(s.read(0, 0), wrote);
    });
}

#[test]
fn what_another_caller_removed_is_refused() {
    in_sim("what_another_caller_removed_is_refused", |s, c| {
        s.ok(c, 0, Op::Create { on: 0 });
        s.parity(false);
        s.ok(c, 0, Op::Snapshot);
        s.ok(&rival(c), 0, Op::DeleteSnapshot { nth: 0 });
        let calls = s.run(c, 1, Op::Fork { on: 0, from: Source::Snapshot(0, 0) });
        assert!(refused(&calls, Request::Create, "source_not_found") && calls.len() == 1, "{calls:?}");
        assert_eq!(c.live(), [0]);

        s.ok(c, 0, Op::Detach);
        let other = rival(c);
        s.ok(&other, 0, Op::Purge);
        let calls = s.run(c, 0, Op::Attach { on: 1 });
        assert!(refused(&calls, Request::Attach, "lineage_lost"), "{calls:?}");
        assert_eq!(c.attached(0), None);
    });
}

#[test]
fn a_lost_answer_converges() {
    in_sim("a_lost_answer_converges", |s, c| {
        use Request::*;
        // Delivered again at once; lost twice, the next step finishes it.
        lose(c, &[Create]);
        let calls = s.run(c, 0, Op::Create { on: 0 });
        assert_eq!(calls.iter().map(|c| c.0).collect::<Vec<_>>(), [Create, Create, Snapshot]);
        assert_eq!(c.attached(0), Some(0));
        lose(c, &[Create, Create]);
        s.run(c, 1, Op::Create { on: 0 });
        assert_eq!((c.attached(1), c.live()), (None, vec![0, 1]));
        assert_eq!(s.ok(c, 1, Op::Drain), [Create, Snapshot, Drain]);

        lose(c, &[Drain]);
        let calls = s.run(c, 0, Op::Detach);
        assert_eq!(calls.iter().map(|c| c.0).collect::<Vec<_>>(), [Get, Get, Drain, Drain, Tag, Detach]);

        lose(c, &[Attach, Attach]);
        s.run(c, 0, Op::Attach { on: 1 });
        assert_eq!(c.attached(0), None);
        s.ok(c, 0, Op::Attach { on: 1 });

        lose(c, &[Detach]);
        s.run(c, 0, Op::Detach);
        assert!(s.run(c, 0, Op::Drain).is_empty(), "a detach that failed leaves no guest");
        assert_eq!(s.ok(c, 0, Op::Detach), [Get, Get, Attach, Drain, Tag, Detach]);

        lose(c, &[Purge]);
        s.run(c, 0, Op::Purge);
        assert_eq!(c.live(), [1]);
        assert_eq!(s.ok(c, 0, Op::Create { on: 0 }), [Purge, Create, Snapshot]);

        s.parity(true);
        lose(c, &[Snapshot]);
        s.run(c, 0, Op::Snapshot);
        assert_eq!(s.ok(c, 0, Op::Drain), [CloseOwner, ListOwned, DeleteSnapshot, ListOwned, Drain]);
        assert_eq!(s.ok(c, 0, Op::Drain), [Drain]);

        s.write(0, 0);
        lose(c, &[Rollback]);
        let calls = s.run(c, 0, Op::Takeover { to: 1, accept_loss: true });
        assert_eq!(calls.iter().map(|c| c.0).collect::<Vec<_>>(), [Attach, Rollback, Rollback, Attach]);
        assert_eq!(c.attached(0), Some(1));
    });
}

/// What the operator was answered for the step it took: `None` if it was killed.
fn operated(s: &Stage, run: impl FnOnce(&World, StepId)) -> Option<Answer> {
    s.step.set(s.step.get() + 1);
    let id = s.step.get();
    run(&s.world, id);
    s.world.history.events().iter().find_map(|e| match &e.what {
        What::Answer { step, answer, .. } if *step == id => Some(answer.clone()),
        _ => None,
    })
}

fn bless(s: &Stage, base: u8, image: u8, kill_ms: Option<u32>) -> Option<Answer> {
    operated(s, |world, step| super::super::bless::bless(world, step, base, image, kill_ms))
}

fn abandon(s: &Stage, base: u8) -> Option<Answer> {
    operated(s, |world, step| super::super::bless::abandon(world, step, base))
}

/// What `fsck` still finds once the collector has settled.
fn left_in_the_store(s: &Stage) -> usize {
    super::super::gc::until_quiet(&s.world, 0);
    s.world.history.events().iter().rev().find_map(|e| match &e.what {
        What::Stored { settled: true, findings, gc_error } => {
            assert_eq!(*gc_error, None);
            Some(findings.len())
        }
        _ => None,
    })
    .expect("a settled store")
}

#[test]
fn a_blessed_image_is_forked_and_read() {
    in_sim("a_blessed_image_is_forked_and_read", |s, _| {
        assert_eq!(bless(s, 0, 1, None), Some(Answer::Ok));
        // Run again by its caller.
        assert_eq!(bless(s, 0, 1, None), Some(Answer::Ok));
        // The name keeps what it was first given.
        assert!(matches!(bless(s, 0, 2, None), Some(Answer::Refused { .. })));
        s.ok(&s.world.control, 0, Op::Fork { on: 0, from: Source::Base(0) });
        assert_eq!(s.read(0, 0), Page::Written(crate::history::IMAGE));
    });
}

#[test]
fn two_blesses_of_one_name_at_once_make_one_base() {
    in_sim("two_blesses_of_one_name_at_once_make_one_base", |s, _| {
        std::thread::scope(|scope| {
            let world = &s.world;
            let other = scope.spawn(move || super::super::bless::bless(world, 101, 0, 1, None));
            super::super::bless::bless(world, 102, 0, 1, None);
            other.join().expect("the other operator");
        });
        let answers = s.world.history.events().iter().filter(|e| matches!(e.what, What::Answer { answer: Answer::Ok, .. })).count();
        assert!(answers >= 1, "neither was answered");
        s.ok(&s.world.control, 0, Op::Fork { on: 0, from: Source::Base(0) });
        assert_eq!(s.read(0, 0), Page::Written(crate::history::IMAGE));
    });
}

#[test]
fn what_a_killed_bless_left_goes_once_it_is_abandoned() {
    in_sim("what_a_killed_bless_left_goes_once_it_is_abandoned", |s, _| {
        // Killed with a pack uploaded and no manifest yet.
        assert_eq!(bless(s, 0, 1, Some(100)), None);
        assert!(left_in_the_store(s) > 0, "the kill left nothing to abandon");
        // Its lease stands, so the operator is refused.
        assert!(matches!(abandon(s, 0), Some(Answer::Refused { .. })));
        std::thread::sleep(Duration::from_secs(1300));
        assert_eq!(abandon(s, 0), Some(Answer::Ok));
        assert_eq!(left_in_the_store(s), 0);
    });
}

#[test]
fn an_abandon_waits_for_the_bless_of_its_base() {
    in_sim("an_abandon_waits_for_the_bless_of_its_base", |s, _| {
        std::thread::scope(|scope| {
            let world = &s.world;
            let blessing = scope.spawn(move || super::super::bless::bless(world, 101, 0, 1, None));
            std::thread::sleep(Duration::from_millis(1));
            super::super::bless::abandon(world, 102, 0);
            blessing.join().expect("the bless");
        });
        assert!(s.world.history.events().iter().any(|e| matches!(e.what, What::Skipped { step: 102, .. })));
    });
}

#[test]
fn settle_abandons_what_an_unfinished_bless_left() {
    in_sim("settle_abandons_what_an_unfinished_bless_left", |s, _| {
        assert_eq!(bless(s, 0, 1, Some(100)), None);
        s.step.set(super::super::bless::clean_up(&s.world, s.step.get() + 1));
        assert_eq!(left_in_the_store(s), 0);
    });
}

/// Every request the step put on the wire, its own or one the network delivered for it, with its answer.
fn delivered(s: &Stage, c: &Control, vol: Vol, op: Op) -> Calls {
    let from = s.world.history.events().len();
    s.run(c, vol, op);
    let events = s.world.history.events().split_off(from);
    let answer = |key| {
        events.iter().find_map(|e| match &e.what {
            What::Answer { step, call, answer } if (*step, *call) == key => Some(answer.clone()),
            _ => None,
        })
    };
    let calls = events.iter().filter_map(|e| match &e.what {
        What::Control { step, call, request, .. } => Some((*request, answer((*step, *call)))),
        _ => None,
    });
    calls.collect()
}

#[test]
fn a_cut_the_network_kept_arrives_after_its_tag_closed() {
    in_sim("a_cut_the_network_kept_arrives_after_its_tag_closed", |s, c| {
        use Request::*;
        s.ok(c, 0, Op::Create { on: 0 });
        s.run(c, 0, Op::Hold { nth: 0 });
        s.parity(true);
        let calls = s.run(c, 0, Op::Snapshot);
        assert_eq!(calls, [(Snapshot, Some(Answer::TimedOut))]);
        // The caller pays what it owes, then the cut arrives.
        assert_eq!(s.ok(c, 0, Op::Drain), [CloseOwner, ListOwned, ListOwned, Drain]);
        let calls = delivered(s, c, 0, Op::Deliver { back: 0, with_next: false });
        assert!(calls.len() == 1 && refused(&calls, Snapshot, "owner_closed"), "{calls:?}");
        crate::check::judge(&s.world.history.events()).expect("no promise is broken");
    });
}

#[test]
fn a_request_arrives_a_second_time_and_after_later_ones() {
    in_sim("a_request_arrives_a_second_time_and_after_later_ones", |s, c| {
        use Request::*;
        s.ok(c, 0, Op::Create { on: 0 });
        s.ok(c, 0, Op::Detach);
        s.ok(c, 0, Op::Attach { on: 0 });
        // The attach again, at once: the same placement.
        let calls = delivered(s, c, 0, Op::Deliver { back: 0, with_next: false });
        assert_eq!(calls, [(Attach, Some(Answer::Ok))]);
        // And again after the volume moved on: the fence refuses it.
        s.ok(c, 0, Op::Detach);
        s.ok(c, 0, Op::Attach { on: 1 });
        // Behind: that attach, then the detach's drain, tag and delete.
        let calls = delivered(s, c, 0, Op::Deliver { back: 4, with_next: false });
        // The writer mark is looked at before the token (`block/router.rs`, `attach_go_on`), so it names that.
        assert!(refused(&calls, Attach, "cache_lost") || refused(&calls, Attach, "fenced"), "{calls:?}");
        assert!(delivered(s, c, 1, Op::Deliver { back: 0, with_next: false }).is_empty(), "nothing was ever sent of it");
        crate::check::judge(&s.world.history.events()).expect("no promise is broken");
    });
}

#[test]
fn a_caller_that_is_gone_finishes_nothing() {
    in_sim("a_caller_that_is_gone_finishes_nothing", |s, c| {
        use Request::*;
        lose(c, &[Create, Create]);
        s.run(c, 0, Op::Create { on: 0 });
        s.run(c, 0, Op::GiveUp);
        assert!(c.live().is_empty());
        assert!(s.run(c, 0, Op::Drain).is_empty() && s.run(c, 0, Op::Create { on: 0 }).is_empty(), "nothing is asked of it again");
        // A cut it owes, and a detach that failed.
        s.ok(c, 1, Op::Create { on: 0 });
        s.parity(true);
        lose(c, &[Snapshot]);
        s.run(c, 1, Op::Snapshot);
        s.run(c, 1, Op::GiveUp);
        assert_eq!(s.ok(c, 1, Op::Drain), [Drain]);
        lose(c, &[Detach]);
        s.run(c, 1, Op::Detach);
        s.run(c, 1, Op::GiveUp);
        assert!(s.run(c, 1, Op::Detach).is_empty());
        assert!(s.run(c, 2, Op::GiveUp).is_empty(), "nothing is unfinished");
    });
}

#[test]
fn a_restarted_instd_finishes_a_failed_detach_and_a_failed_abort_is_asked_again() {
    in_sim("a_restarted_instd_finishes_a_failed_detach_and_a_failed_abort_is_asked_again", |s, c| {
        use Request::*;
        s.ok(c, 0, Op::Create { on: 0 });
        lose(c, &[Detach]);
        s.run(c, 0, Op::Detach);
        let node = s.world.node(0).expect("a node");
        node.power_off(crate::history::DiskLeft::SyncedAtLeast);
        std::sync::Arc::clone(&s.world.nodes[0]).power_on();
        assert!(node.wait_up(IO_WITHIN));
        let calls = s.run(c, 0, Op::Drain);
        assert_eq!(calls.last().map(|c| c.0), Some(Detach), "{calls:?}");

        // A create whose tag and purge both go unanswered: the purge is asked until it is answered, and the create never again.
        lose(c, &[Snapshot, Purge]);
        s.run(c, 2, Op::Create { on: 0 });
        assert_eq!(s.ok(c, 2, Op::Drain), [Purge]);
    });
}

#[test]
fn a_delivery_goes_out_beside_the_next_request() {
    in_sim("a_delivery_goes_out_beside_the_next_request", |s, c| {
        use Request::*;
        s.ok(c, 0, Op::Create { on: 0 });
        s.ok(c, 0, Op::Detach);
        s.ok(c, 0, Op::Attach { on: 0 });
        assert!(delivered(s, c, 0, Op::Deliver { back: 0, with_next: true }).is_empty(), "nothing has left yet");
        let from = s.world.history.events().len();
        s.ok(c, 0, Op::Snapshot);
        c.network_heals();
        let events = s.world.history.events().split_off(from);
        let late = events.iter().position(|e| matches!(e.what, What::Late { .. })).expect("delivered");
        let answered = events.iter().position(|e| matches!(e.what, What::Answer { .. })).expect("answered");
        assert!(late < answered, "both were in flight: {events:?}");
        crate::check::judge(&s.world.history.events()).expect("no promise is broken");
    });
}
