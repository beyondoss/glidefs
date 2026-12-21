//! The world a plan runs in: nodes, their disks, the cloud and the control plane. It does what the plan says and writes down what happened.
mod cloud;
mod control;
mod node;

use crate::history::{Answer, Boot, History, What};
use crate::plan::{Act, Lane, NodeId, Plan, Step};
use node::{Node, Reply};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

pub struct World {
    pub history: History,
    nodes: Vec<Node>,
    control: control::Control,
}

/// Run `plan` to its end and return what happened. Call inside a simulation.
pub fn execute(plan: &Plan) -> Vec<crate::history::Event> {
    let world = Arc::new(World::start(plan.nodes));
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
    world.history.push(What::Settled);
    world.history.events()
}

impl World {
    fn start(nodes: NodeId) -> World {
        let cloud = cloud::Cloud::default();
        let nodes = (0..nodes).map(|node| Node::start(Boot { node, boot: 1 }, &cloud)).collect();
        World { history: History::default(), nodes, control: control::Control::new(16 << 20) }
    }

    fn node(&self, id: NodeId) -> Option<&Node> {
        self.nodes.get(usize::from(id))
    }

    fn step(&self, s: &Step) {
        match &s.act {
            Act::Guest(vol, io) => {
                let answer = self.control.attached(*vol).and_then(|id| self.node(id)).and_then(|node| {
                    self.history.push(What::Io { step: s.id, vol: *vol, on: node.boot()?, io: *io });
                    node.io(*vol, s.id, *io)
                });
                self.history.push(match answer {
                    Some(answer) => What::Answer { step: s.id, call: 0, answer },
                    None => What::Skipped { step: s.id },
                });
            }
            Act::Control(vol, op) => self.control.step(self, s, *vol, *op),
            _ => self.history.push(What::Skipped { step: s.id }),
        }
    }
}

/// Whether an answer says the thing was done.
pub fn done(a: &Answer) -> bool {
    matches!(a, Answer::Ok | Answer::Pages(_) | Answer::Snapshot(_))
}
