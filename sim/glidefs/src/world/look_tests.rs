//! The look is shown to fail: the store loses one flushed pack behind GlideFS's back, the volume's, a snapshot's or a base's. Reading where the
//! volume is served does not see it, for that node holds what it wrote; reading what is stored does.
//! Each scenario runs in its own process, as there is one simulation per process.
use super::*;
use crate::check;
use crate::history::{Event, What};
use crate::plan::{Control as Op, Step};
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
        let step = Step { id: self.plan.steps.len() as StepId + 1, gap_ms: GAP, act };
        lanes::run(&self.world, std::slice::from_ref(&step));
        self.plan.steps.push(step);
    }

    fn control(&mut self, op: Op) {
        self.run(Act::Control(0, op));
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
        self.world.quiet();
        let store = self.world.cloud.truth().0;
        for key in lost {
            block_on(store.delete(&object_store::path::Path::from(key.as_str()))).expect("the true store answers");
        }
        let judged = || {
            let read: Vec<Event> = self.world.history.events().into_iter().filter(|e| !matches!(e.what, What::Stored { .. })).collect();
            check::judge(&read)
        };
        let mut look = Look::new(&self.world, &self.plan);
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
            let mut stage = Stage { world: Arc::new(World::start(plan.seed, plan.nodes)), plan };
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
