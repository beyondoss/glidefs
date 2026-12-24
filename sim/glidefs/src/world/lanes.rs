//! A plan's steps run in lanes (`ARCHITECTURE.md`): a lane's steps start in order, lanes race.
use super::World;
use super::gc::COLLECTORS;
use crate::plan::{Act, BLESSES, Control, Lane, Step, StepId, Vol, When};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::time::Duration;

/// How many requests a guest keeps in flight. Two of them may touch the same page: nothing stops a guest.
const QUEUE_DEPTH: usize = 4;

/// How often a wait for a machine's requests or syncs looks: less than one takes.
const LOOK: Duration = Duration::from_micros(500);

/// Which steps have begun and which have ended, for those that wait ([`When`]). Only the world's threads touch it.
#[derive(Default)]
pub struct Moments {
    /// The steps that began, and whether they ended.
    steps: Mutex<BTreeMap<StepId, bool>>,
    moved: Condvar,
}

impl Moments {
    fn mark(&self, step: StepId, ended: bool) {
        self.steps.lock().expect("the world's threads do not die").insert(step, ended);
        self.moved.notify_all();
    }

    fn wait(&self, until: impl Fn(&BTreeMap<StepId, bool>) -> bool) {
        let steps = self.steps.lock().expect("the world's threads do not die");
        drop(self.moved.wait_while(steps, |s| !until(s)).expect("the world's threads do not die"));
    }

    fn ended(&self, step: StepId) -> bool {
        self.steps.lock().expect("the world's threads do not die").get(&step) == Some(&true)
    }

    /// Wait until `count` has risen by `nth` since `step` began, or the step has ended.
    fn count(&self, step: StepId, nth: u32, count: impl Fn() -> u32) {
        self.wait(|s| s.contains_key(&step));
        let from = count();
        while count() - from < nth && !self.ended(step) {
            std::thread::sleep(LOOK);
        }
    }

    fn wait_for(&self, world: &World, when: When) {
        match when {
            When::Began(step) => self.wait(|s| s.contains_key(&step)),
            When::Ended(step) => self.wait(|s| s.get(&step) == Some(&true)),
            When::Asked { step, by, nth } => self.count(step, nth, || world.cloud.asked(by)),
            When::Synced { step, by, nth } => self.count(step, nth, || world.node(by).map_or(0, super::Node::syncs)),
        }
    }
}

/// Run every step and wait for all of them.
pub fn run(world: &Arc<World>, steps: &[Step]) {
    let mut lanes: BTreeMap<Lane, Vec<(Step, Option<StepId>)>> = BTreeMap::new();
    let mut takeovers: BTreeMap<Vol, StepId> = BTreeMap::new();
    // A step waits only for one that stands before it, as a lane's do: so no two wait for each other.
    let mut before = BTreeSet::new();
    for s in steps {
        let mut s = s.clone();
        s.when = s.when.filter(|w| before.contains(&w.step()));
        before.insert(s.id);
        // A replaced holder's doings are planned after the takeover, which may start much later than planned: they wait for it.
        let after = match s.act {
            Act::Control(vol, Control::Takeover { .. }) => {
                takeovers.insert(vol, s.id);
                None
            }
            Act::Stale(vol, _) => takeovers.get(&vol).copied(),
            _ => None,
        };
        lanes.entry(s.act.lane()).or_default().push((s, after));
    }
    let running: Vec<_> = lanes
        .into_iter()
        .map(|(lane, steps)| {
            let world = Arc::clone(world);
            let depth = match lane {
                Lane::Guest(_) => QUEUE_DEPTH,
                Lane::Gc => COLLECTORS,
                Lane::Bless => BLESSES,
                _ => 1,
            };
            std::thread::spawn(move || lane_of(&world, steps, depth))
        })
        .collect();
    for lane in running {
        lane.join().expect("a lane does not panic");
    }
}

/// `depth` workers take the lane's steps as they fall free; the hand-over waits for one.
fn lane_of(world: &Arc<World>, steps: Vec<(Step, Option<StepId>)>, depth: usize) {
    let (hand, take) = mpsc::sync_channel::<Step>(0);
    let take = Arc::new(Mutex::new(take));
    let workers: Vec<_> = (0..depth)
        .map(|_| {
            let (world, take) = (Arc::clone(world), Arc::clone(&take));
            std::thread::spawn(move || {
                loop {
                    let next = take.lock().expect("the world's threads do not die").recv();
                    let Ok(step) = next else { break };
                    world.moments.mark(step.id, false);
                    world.step(&step);
                    world.moments.mark(step.id, true);
                }
            })
        })
        .collect();
    for (step, after) in steps {
        if let Some(when) = step.when {
            world.moments.wait_for(world, when);
        }
        std::thread::sleep(Duration::from_millis(u64::from(step.gap_ms)));
        if let Some(takeover) = after {
            world.control.wait_replaced(takeover);
        }
        hand.send(step).expect("a worker takes it");
    }
    drop(hand);
    for w in workers {
        w.join().expect("a step does not panic");
    }
}
