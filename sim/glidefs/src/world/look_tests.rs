//! The look is shown to fail: the store loses one flushed pack behind GlideFS's back, the volume's, a snapshot's or a base's. Reading where the
//! volume is served does not see it, for that node holds what it wrote; reading what is stored does.
//! Each scenario runs in its own process, as there is one simulation per process.
use super::*;
use crate::check::{self, Rule};
use crate::history::{Answer, Event, Page, What};
use crate::plan::{Control as Op, Source, Step};
use crate::world::lanes;
use futures::TryStreamExt;
use object_store::ObjectStore;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

/// Longer than any step of a healthy world.
const GAP: u32 = 60_000;

struct Stage {
    world: Arc<World>,
    plan: Plan,
}

impl Stage {
    fn run(&mut self, act: Act) {
        let step = Step { id: self.plan.steps.len() as StepId + 1, gap_ms: GAP, act, when: None };
        lanes::run(&self.world, std::slice::from_ref(&step));
        self.plan.steps.push(step);
    }

    fn control(&mut self, op: Op) {
        self.run(Act::Control(0, op));
    }

    fn write(&mut self, vol: Vol, page: u32) -> Page {
        self.run(Act::Guest(vol, Io::Write { page, pages: 4, fua: false, fill: Fill::Noise }));
        Page::Written(self.plan.steps.len() as StepId)
    }

    fn write_and_drain(&mut self) {
        self.run(Act::Guest(0, Io::Write { page: 8, pages: 4, fua: false, fill: Fill::Noise }));
        self.control(Op::Drain);
    }

    fn packs(&self) -> BTreeSet<String> {
        let store = self.world.cloud.truth().0;
        let listed = block_on(store.list(None).try_collect::<Vec<_>>()).expect("the true store answers");
        listed.into_iter().map(|o| o.location.to_string()).filter(|k| k.contains("/p/") || k.ends_with(".pack")).collect()
    }

    /// Lose `lost`, then judge the look's two halves by what they read, without fsck.
    fn look_without(&self, lost: &BTreeSet<String>) {
        assert!(!lost.is_empty(), "the story flushed a pack");
        let free = self.world.quiet(&self.plan);
        let store = self.world.cloud.truth().0;
        for key in lost {
            block_on(store.delete(&object_store::path::Path::from(key.as_str()))).expect("the true store answers");
        }
        let judged = || {
            let read: Vec<Event> = self.world.history.events().into_iter().filter(|e| !matches!(e.what, What::Stored { .. })).collect();
            check::judge(&read)?;
            // Whether an EIO of a healthy world is a broken promise is the progress rule's, which stories do not judge yet.
            let mut progress = check::progress::Progress::default();
            read.iter().try_for_each(|e| progress.see(e))?;
            progress.end()
        };
        let mut look = Look::new(&self.world, &self.plan, free);
        let worked = look.where_it_is();
        assert_eq!(judged(), Ok(()), "the node that wrote it still reads it");
        look.as_stored(&worked);
        let found = judged().expect_err("the store lost it");
        println!("the look found {}/{}: {}", found.rule, found.kind, found.text);
    }
}

fn block_on<T>(f: impl Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread().enable_time().build().expect("a runtime").block_on(f)
}

fn in_sim(name: &str, scenario: fn(&mut Stage)) {
    if std::env::var("SIM_SCENARIO").is_ok_and(|s| s == name) {
        let (passed, _) = simos::run(simos::Config { seed: 1, schedule: simos::Schedule::Random { one_in: 2 }, trace: None, limit: Duration::from_secs(24 * 3600) }, || {
            let plan = Plan { seed: 1, nodes: 1, setup: Default::default(), steps: Vec::new() };
            let mut stage = Stage { world: Arc::new(World::start(plan.seed, plan.nodes, plan.setup)), plan };
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| scenario(&mut stage))).is_ok()
        });
        std::process::exit(i32::from(!passed));
    }
    let dir = std::env::temp_dir().join(format!("glidefs-sim-{}-{name}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("a directory for the disks");
    let out = Command::new(std::env::current_exe().expect("this program"))
        .args(["--exact", &format!("world::look::tests::{name}"), "--nocapture"])
        .env("SIM_SCENARIO", name)
        .env("TMPDIR", &dir)
        .output()
        .expect("the test runs itself");
    std::fs::remove_dir_all(&dir).expect("the disks go");
    let said = format!("{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
    print!("{said}");
    assert!(out.status.success(), "{said}");
}

#[test]
fn a_lost_pack_of_a_volume_is_seen() {
    in_sim("a_lost_pack_of_a_volume_is_seen", |s| {
        s.control(Op::Create { on: 0 });
        let before = s.packs();
        s.write_and_drain();
        let lost = &s.packs() - &before;
        s.look_without(&lost);
    });
}

/// The volume writes over what the snapshot holds, so only the snapshot names the lost pack.
#[test]
fn a_lost_pack_of_a_snapshot_is_seen() {
    in_sim("a_lost_pack_of_a_snapshot_is_seen", |s| {
        s.control(Op::Create { on: 0 });
        let before = s.packs();
        s.write_and_drain();
        let lost = &s.packs() - &before;
        s.control(Op::Snapshot);
        s.write_and_drain();
        s.look_without(&lost);
    });
}

/// The snapshot it was promoted from is deleted, so only the base names the lost pack.
#[test]
fn a_lost_pack_of_a_base_is_seen() {
    in_sim("a_lost_pack_of_a_base_is_seen", |s| {
        s.control(Op::Create { on: 0 });
        let before = s.packs();
        s.write_and_drain();
        let lost = &s.packs() - &before;
        s.control(Op::Snapshot);
        s.control(Op::Promote { nth: 0, base: 0 });
        s.write_and_drain();
        s.control(Op::DeleteSnapshot { nth: 0 });
        s.look_without(&lost);
    });
}

/// A copy the look makes is a copy to the rules: here of a snapshot of a fork of a base, which holds the base's page and the fork's own. The same
/// history, but for one read that returns a write made after the snapshot, breaks the copies rule.
#[test]
fn a_copy_the_look_makes_is_judged_as_one() {
    in_sim("a_copy_the_look_makes_is_judged_as_one", |s| {
        s.control(Op::Create { on: 0 });
        let of_base = s.write(0, 8);
        s.control(Op::Snapshot);
        s.control(Op::Promote { nth: 0, base: 0 });
        s.run(Act::Control(1, Op::Fork { on: 0, from: Source::Base(0) }));
        let own = s.write(1, 64);
        s.run(Act::Control(1, Op::Snapshot));
        let later = s.write(1, 8);
        let free = s.world.quiet(&s.plan);
        s.world.look(&s.plan, free);
        let mut history = s.world.history.events();
        assert_eq!(check::judge(&history), Ok(()));
        // The look's forks are numbered from the top. Its reads of the fork's snapshot are those that show the fork's own write.
        let copy: BTreeSet<StepId> = history
            .iter()
            .filter_map(|e| match e.what {
                What::Io { step, vol, io: Io::Read { .. }, .. } if vol > 1 => Some(step),
                _ => None,
            })
            .collect();
        let pages = |e: &Event| match &e.what {
            What::Answer { step, answer: Answer::Pages(p), .. } if copy.contains(step) => Some(p.clone()),
            _ => None,
        };
        assert!(history.iter().filter_map(pages).any(|p| p.contains(&own)), "the fork of the snapshot was read");
        let at = history.iter().rposition(|e| pages(e).is_some_and(|p| p.contains(&of_base))).expect("the base's page was read");
        let What::Answer { answer: Answer::Pages(read), .. } = &mut history[at].what else { unreachable!("found by its pages") };
        read.iter_mut().filter(|p| **p == of_base).for_each(|p| *p = later);
        let found = check::judge(&history).expect_err("a write after the snapshot");
        assert_eq!(found.rule, "copies", "{}", found.text);
        println!("the look found {}/{}: {}", found.rule, found.kind, found.text);
    });
}
