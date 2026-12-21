//! The world a plan runs in: nodes, their disks, the cloud and the control plane. It does what the plan says and writes down what happened.
mod cloud;
mod control;
mod lanes;
mod node;

use crate::history::{Answer, History, What};
use crate::plan::{Act, NodeId, Plan, Step};
pub use node::{IoReply, Node, Reply};
use std::sync::Arc;
use std::time::Duration;

/// How long a caller waits for any one answer.
const DEADLINE: Duration = Duration::from_secs(120);

pub struct World {
    pub history: Arc<History>,
    pub nodes: Vec<Arc<Node>>,
    control: control::Control,
}

/// Run `plan` to its end and return what happened. Call inside a simulation.
pub fn execute(plan: &Plan) -> Vec<crate::history::Event> {
    let world = Arc::new(World::start(plan.nodes));
    lanes::run(&world, &plan.steps);
    world.history.push(What::Settled);
    world.history.events()
}

impl World {
    /// Nodes that are up, one cloud between them and a caller that knows of no volume.
    fn start(nodes: NodeId) -> World {
        let cloud = Arc::new(cloud::Cloud::default());
        let history = Arc::new(History::default());
        let dir = std::env::temp_dir().join(format!("glidefs-sim-{}", std::process::id()));
        let nodes: Vec<_> = (0..nodes).map(|n| Node::new(n, dir.join(format!("node{n}")), Arc::clone(&cloud), Arc::clone(&history))).collect();
        for n in &nodes {
            n.start();
            assert!(n.wait_up(DEADLINE), "a healthy node starts");
        }
        World { history, nodes, control: control::Control::new() }
    }

    fn node(&self, id: NodeId) -> Option<&Node> {
        self.nodes.get(usize::from(id)).map(|n| &**n)
    }

    fn step(&self, s: &Step) {
        match &s.act {
            Act::Guest(vol, io) => {
                let Some(node) = self.control.attached(*vol).and_then(|id| self.node(id)) else {
                    return self.history.push(What::Skipped { step: s.id });
                };
                let Some(on) = node.boot() else { return self.history.push(What::Skipped { step: s.id }) };
                // No hooked call between the boot read above and the call: the event names the boot that gets it.
                self.history.push(What::Io { step: s.id, vol: *vol, on, io: *io });
                match node.io(*vol, s.id, *io, DEADLINE) {
                    Some(IoReply::Answered(answer)) => self.history.push(What::Answer { step: s.id, call: 0, answer }),
                    Some(IoReply::TimedOut) => self.history.push(What::Answer { step: s.id, call: 0, answer: Answer::TimedOut }),
                    Some(IoReply::Died) => {}
                    None => self.history.push(What::Skipped { step: s.id }),
                }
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
