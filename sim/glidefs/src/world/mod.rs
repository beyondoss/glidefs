//! The world a plan runs in: nodes, their disks, the cloud and the control plane. It does what the plan says and writes down what happened.
mod cloud;
mod lanes;
mod node;

use crate::history::{Answer, History, Token, What};
use crate::plan::{Act, Control, Plan, Step};
pub use node::{IoReply, Node, Reply};
use std::sync::Arc;
use std::time::Duration;

/// How long a caller waits for any one answer.
const DEADLINE: Duration = Duration::from_secs(120);

pub struct World {
    pub history: Arc<History>,
    pub nodes: Vec<Arc<Node>>,
}

/// Run `plan` to its end and return what happened. Call inside a simulation.
pub fn execute(plan: &Plan) -> Vec<crate::history::Event> {
    let cloud = Arc::new(cloud::Cloud::default());
    let history = Arc::new(History::default());
    let dir = std::env::temp_dir().join(format!("glidefs-sim-{}", std::process::id()));
    let nodes: Vec<_> = (0..plan.nodes).map(|n| Node::new(n, dir.join(format!("node{n}")), Arc::clone(&cloud), Arc::clone(&history))).collect();
    for n in &nodes {
        n.start();
        assert!(n.wait_up(DEADLINE), "a healthy node starts");
    }
    let world = Arc::new(World { history, nodes });
    lanes::run(&world, &plan.steps);
    world.history.push(What::Settled);
    world.history.events()
}

impl World {
    fn step(&self, s: &Step) {
        match &s.act {
            Act::Guest(vol, io) => {
                let node = &self.nodes[0];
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
            Act::Control(vol, op @ Control::Create { on }) => {
                let Some(node) = self.nodes.get(usize::from(*on)) else { return self.history.push(What::Skipped { step: s.id }) };
                let Some(boot) = node.boot() else { return self.history.push(What::Skipped { step: s.id }) };
                self.history.push(What::Control { step: s.id, call: 0, vol: *vol, on: boot, op: *op, token: Token::default() });
                let uri = format!("/api/exports/{}?intent=create&holder={on}:{}&class=instance", node::name(*vol), boot.boot);
                let answer = match node.http(hyper::Method::PUT, uri, br#"{"size_gb":0.01}"#.to_vec(), DEADLINE) {
                    Reply::Answered(200 | 201, _) => Answer::Ok,
                    Reply::Answered(status, body) => Answer::Refused { status, code: body },
                    Reply::TimedOut => Answer::TimedOut,
                    Reply::Died => return,
                };
                self.history.push(What::Answer { step: s.id, call: 0, answer });
            }
            _ => self.history.push(What::Skipped { step: s.id }),
        }
    }
}

/// Whether an answer says the thing was done.
pub fn done(a: &Answer) -> bool {
    matches!(a, Answer::Ok | Answer::Pages(_) | Answer::Snapshot(_))
}
