//! A plan's steps run in lanes (`ARCHITECTURE.md`): a lane's steps start in order, lanes race.
use super::World;
use super::gc::COLLECTORS;
use crate::plan::{Act, BLESSES, Control, Lane, Step, StepId, Vol};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

/// How many requests a guest keeps in flight. Two of them may touch the same page: nothing stops a guest.
const QUEUE_DEPTH: usize = 4;

/// Run every step and wait for all of them.
pub fn run(world: &Arc<World>, steps: &[Step]) {
    let mut lanes: BTreeMap<Lane, Vec<(Step, Option<StepId>)>> = BTreeMap::new();
    let mut takeovers: BTreeMap<Vol, StepId> = BTreeMap::new();
    for s in steps {
        // A replaced holder's doings are planned after the takeover, which may start much later than planned: they wait for it.
        let after = match s.act {
            Act::Control(vol, Control::Takeover { .. }) => {
                takeovers.insert(vol, s.id);
                None
            }
            Act::Stale(vol, _) => takeovers.get(&vol).copied(),
            _ => None,
        };
        lanes.entry(s.act.lane()).or_default().push((s.clone(), after));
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
                    world.step(&step);
                }
            })
        })
        .collect();
    for (step, after) in steps {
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
