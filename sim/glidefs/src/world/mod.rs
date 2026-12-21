//! The world a plan runs in: nodes, their disks, the cloud and the control plane. It does what the plan says and writes down what happened.
mod chaos;
mod cloud;
mod lanes;
mod node;
mod pending;

use crate::history::{Answer, History, PAGE, Request, Token, What};
use crate::plan::{Act, Control, Io, Plan, RECOVERY, Step, StepId, VOLUME_PAGES, Vol};
use cloud::{Cloud, Link};
pub use node::{IoReply, Node, Reply};
use std::collections::BTreeMap;
use std::sync::atomic::AtomicU32;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

/// How long a caller waits for any one answer.
const DEADLINE: Duration = Duration::from_secs(120);
/// How much of a volume one read of the final look asks for, and how much it writes first.
const LOOK_PAGES: u32 = 256;
const LOOK_WRITE: u32 = 4;

pub struct World {
    pub history: Arc<History>,
    pub nodes: Vec<Arc<Node>>,
    /// Each node's network, and after them the collector's.
    lines: Vec<Line>,
    /// The threads that end the faults still running.
    healers: Mutex<Vec<JoinHandle<()>>>,
}

struct Line {
    link: Link,
    /// Counts the faults this link has had, so that only the newest one's end heals it.
    newest: AtomicU32,
}

/// Run `plan` to its end and return what happened. Call inside a simulation.
pub fn execute(plan: &Plan) -> Vec<crate::history::Event> {
    // Rayon's one pool is the process's. Its threads must be the world's: a flush hashes on it (`write_cache/flush.rs:96`), and a pool born to
    // one node would die with it under every other.
    rayon::ThreadPoolBuilder::new().num_threads(2).build_global().expect("nothing has used rayon yet");
    let cloud = Cloud::new(plan.seed);
    let history = Arc::new(History::default());
    let dir = std::env::temp_dir().join("nodes");
    let lines: Vec<_> = (0..=plan.nodes).map(|n| Line { link: cloud.link(n), newest: AtomicU32::new(0) }).collect();
    let nodes: Vec<_> = (0..plan.nodes)
        .map(|n| Node::new(n, dir.join(format!("node{n}")), lines[usize::from(n)].link.clone(), Arc::clone(&history)))
        .collect();
    for n in &nodes {
        n.start();
        assert!(n.wait_up(DEADLINE), "a healthy node starts");
    }
    let world = Arc::new(World { history, nodes, lines, healers: Mutex::default() });
    lanes::run(&world, &plan.steps);
    world.settle(&cloud, plan);
    world.history.events()
}

impl World {
    fn step(self: &Arc<Self>, s: &Step) {
        match &s.act {
            Act::Guest(vol, io) => self.guest(&self.nodes[0], s.id, *vol, *io),
            Act::Chaos(fault) => chaos::inject(self, s.id, *fault),
            Act::Gc => self.history.push(What::NotSimulated { step: s.id }),
            Act::Control(vol, op @ Control::Create { on }) => {
                let Some(node) = self.nodes.get(usize::from(*on)) else { return self.history.push(What::Skipped { step: s.id }) };
                let Some(boot) = node.boot() else { return self.history.push(What::Skipped { step: s.id }) };
                self.history.push(What::Control { step: s.id, call: 0, vol: *vol, on: boot, op: *op, request: Request::Create, token: Token::default() });
                let uri = format!("/api/exports/{}?intent=create&holder={on}:{}&class=instance", node::name(*vol), boot.boot);
                let answer = match node.http(hyper::Method::PUT, uri, format!(r#"{{"size_gb":{}}}"#, f64::from(VOLUME_PAGES) * PAGE as f64 / f64::from(1 << 30)).into_bytes(), DEADLINE) {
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

    fn guest(&self, node: &Node, step: StepId, vol: Vol, io: Io) {
        let Some(on) = node.boot() else { return self.history.push(What::Skipped { step }) };
        // No hooked call between the boot read above and the call, so the event names the boot that gets it.
        self.history.push(What::Io { step, vol, on, io });
        let answer = match node.io(vol, step, io, DEADLINE) {
            Some(IoReply::Answered(answer)) => answer,
            Some(IoReply::TimedOut) => Answer::TimedOut,
            Some(IoReply::Died) => return,
            None => return self.history.push(What::Skipped { step }),
        };
        self.history.push(What::Answer { step, call: 0, answer });
    }

    /// Heal everything and let owed work finish. Then each attached volume takes a write, a flush and a read of it, and is read in full, so
    /// the rules see that it still works and what it ended up holding.
    fn settle(&self, cloud: &Cloud, plan: &Plan) {
        self.healed();
        cloud.heal();
        for n in &self.nodes {
            n.skew_clock(0);
            n.fail_syncs(0);
            // A node that does not come up stays without an `Up`: the rules see that.
            n.wait_up(DEADLINE);
        }
        std::thread::sleep(RECOVERY);
        self.history.push(What::Settled);
        let mut step = plan.steps.iter().map(|s| s.id).max().unwrap_or(0);
        for (vol, node) in self.attached(plan) {
            let Some(size) = node.volume_pages(vol, DEADLINE) else { continue };
            let write = Io::Write { page: 0, pages: LOOK_WRITE, fua: false };
            let mut ios = vec![write, Io::Flush, Io::Read { page: 0, pages: LOOK_WRITE }];
            ios.extend((0..size).step_by(LOOK_PAGES as usize).map(|page| Io::Read { page, pages: LOOK_PAGES.min(size - page) }));
            for io in ios {
                step += 1;
                self.guest(node, step, vol, io);
            }
        }
    }

    /// Where each volume is attached: the node its create named.
    fn attached(&self, plan: &Plan) -> BTreeMap<Vol, &Node> {
        let creates = plan.steps.iter().filter_map(|s| match s.act {
            Act::Control(vol, Control::Create { on }) => Some((vol, &**self.nodes.get(usize::from(on))?)),
            _ => None,
        });
        creates.collect()
    }
}

/// Whether an answer says the thing was done.
pub fn done(a: &Answer) -> bool {
    matches!(a, Answer::Ok | Answer::Pages(_) | Answer::Snapshot(_))
}
