//! The world a plan runs in: nodes, their disks, the cloud and the control plane. It does what the plan says and writes down what happened.
mod cloud;
mod gc;
mod node;

use crate::history::{Answer, Boot, History, Token, What};
use crate::plan::{Act, Control, Lane, Plan, Step};
use node::Node;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

/// The database prefix every node and the collector share.
const DB: &str = "sim";

pub struct World {
    pub history: History,
    cloud: Arc<cloud::Cloud>,
    collector: gc::Collector,
    node: Node,
}

/// Run `plan` to its end and return what happened. Call inside a simulation.
pub fn execute(plan: &Plan) -> Vec<crate::history::Event> {
    let cloud = cloud::Cloud::new(plan.seed);
    let node = Node::start(Boot { node: 0, boot: 1 }, cloud.link(0));
    // The collector's network is its own: the number after the last node's.
    let collector = gc::Collector::new(cloud.link(plan.nodes));
    let world = Arc::new(World { history: History::default(), cloud, collector, node });
    let mut lanes: BTreeMap<Lane, Vec<Step>> = BTreeMap::new();
    for s in &plan.steps {
        lanes.entry(s.act.lane()).or_default().push(s.clone());
    }
    let running: Vec<_> = lanes
        .into_values()
        .map(|steps| {
            let world = Arc::clone(&world);
            std::thread::spawn(move || {
                for s in steps {
                    std::thread::sleep(Duration::from_millis(u64::from(s.gap_ms)));
                    world.step(&s);
                }
            })
        })
        .collect();
    for lane in running {
        lane.join().expect("a lane does not panic");
    }
    gc::until_quiet(&world);
    world.history.push(What::Settled);
    world.history.events()
}

impl World {
    fn step(&self, s: &Step) {
        let on = self.node.boot;
        let answer = match &s.act {
            Act::Guest(vol, io) => {
                self.history.push(What::Io { step: s.id, vol: *vol, on, io: *io });
                self.node.io(*vol, s.id, *io)
            }
            Act::Control(vol, op @ Control::Create { .. }) => {
                self.history.push(What::Control { step: s.id, call: 0, vol: *vol, on, op: *op, request: crate::history::Request::Create, token: Token::default() });
                self.node.create(*vol)
            }
            Act::Gc => Some(gc::pass(self, s.id)),
            _ => None,
        };
        self.history.push(match answer {
            Some(answer) => What::Answer { step: s.id, call: 0, answer },
            None => What::Skipped { step: s.id },
        });
    }
}

/// Whether an answer says the thing was done.
pub fn done(a: &Answer) -> bool {
    matches!(a, Answer::Ok | Answer::Pages(_) | Answer::Snapshot(_))
}
