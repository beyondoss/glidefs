//! The world a plan runs in: nodes, their disks, the cloud and the control plane. It does what the plan says and writes down what happened.
mod chaos;
mod cloud;
mod control;
mod gc;
mod lanes;
mod node;
mod stale;

use crate::history::{Answer, History, What};
use crate::plan::{Act, Fill, Io, NodeId, Plan, RECOVERY, Setup, Step, StepId, VOLUME_PAGES, Vol};
use cloud::{Cloud, Link};
pub use node::{IoReply, Node, Reply};
use std::sync::atomic::AtomicU32;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

/// The database prefix every node and the collector share.
const DB: &str = "sim";
/// How long a caller waits for any one answer.
const DEADLINE: Duration = Duration::from_secs(120);
/// The most one read of the final look asks for, and how much it writes first.
const LOOK_PAGES: u32 = 256;
const LOOK_WRITE: u32 = 4;

pub struct World {
    pub history: Arc<History>,
    cloud: Arc<Cloud>,
    collector: gc::Collector,
    pub nodes: Vec<Arc<Node>>,
    /// Each node's network, and after them the collector's.
    lines: Vec<Line>,
    /// The threads that end the faults still running.
    healers: Mutex<Vec<JoinHandle<()>>>,
    control: control::Control,
}

struct Line {
    link: Link,
    /// Counts the faults each side of this link has had (the objects', the heads'), so that only the newest one's end heals it.
    newest: [AtomicU32; 2],
}

/// Run `plan` to its end and return what happened. Call inside a simulation.
pub fn execute(plan: &Plan) -> Vec<crate::history::Event> {
    let world = Arc::new(World::start(plan.seed, plan.nodes, plan.setup));
    lanes::run(&world, &plan.steps);
    world.settle(plan);
    world.history.push(What::Multipart { uploads: world.cloud.multipart_uploads() });
    world.history.events()
}

impl World {
    /// Nodes that are up, one cloud between them and a caller that knows of no volume. Once per simulation.
    fn start(seed: u64, nodes: NodeId, setup: Setup) -> World {
        // Rayon's one pool is the process's. Its threads must be the world's: a flush hashes on it (`write_cache/flush.rs:96`), and a pool born
        // to one node would die with it under every other.
        rayon::ThreadPoolBuilder::new().num_threads(2).build_global().expect("nothing has used rayon yet");
        simos::on_run(node::runs);
        let cloud = Cloud::new(seed, setup.heads);
        let history = Arc::new(History::default());
        // Only what this world honours: a story must not claim a configuration it did not run.
        history.push(What::Built(Setup { heads: setup.heads, ..Setup::default() }));
        let dir = std::env::temp_dir().join("nodes");
        let lines: Vec<_> = (0..=nodes).map(|n| Line { link: cloud.link(n), newest: Default::default() }).collect();
        let collector = gc::Collector::new(lines[usize::from(nodes)].link.clone());
        let nodes: Vec<_> = (0..nodes)
            .map(|n| Node::new(n, dir.join(format!("node{n}")), lines[usize::from(n)].link.clone(), Arc::clone(&history)))
            .collect();
        for n in &nodes {
            n.start();
            assert!(n.wait_up(DEADLINE), "a healthy node starts");
        }
        World { history, cloud, collector, nodes, lines, healers: Mutex::default(), control: control::Control::new() }
    }

    fn node(&self, id: NodeId) -> Option<&Node> {
        self.nodes.get(usize::from(id)).map(|n| &**n)
    }

    fn step(self: &Arc<Self>, s: &Step) {
        match &s.act {
            Act::Guest(vol, io) => match self.control.attached(*vol).and_then(|id| self.node(id)) {
                Some(node) => self.guest(node, s.id, *vol, *io),
                None => self.history.push(What::Skipped { step: s.id }),
            },
            Act::Chaos(fault) => chaos::inject(self, s.id, *fault),
            Act::Stale(vol, op) => stale::act(self, s.id, *vol, *op),
            Act::Gc { .. } => {
                let answer = gc::pass(self, s.id);
                self.history.push(What::Answer { step: s.id, call: 0, answer });
            }
            Act::Control(vol, op) => self.control.step(self, s, *vol, *op),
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
            // The guest runs on and its device is there, so a daemon that serves no such volume fails the request.
            None if self.control.running(vol) == Some((node.id, node.restarts())) => Answer::IoError("no export serves the device".into()),
            None => return self.history.push(What::Skipped { step }),
        };
        self.history.push(What::Answer { step, call: 0, answer });
    }

    /// Heal everything, let owed work finish and collect the garbage. Then each attached volume takes a write, a flush and a read of it, and every
    /// range the plan wrote on it is read, so the rules see that it still works, what it ended up holding and what the collector took from it.
    fn settle(&self, plan: &Plan) {
        self.healed();
        self.cloud.heal();
        for n in &self.nodes {
            n.skew_clock(0);
            n.fail_syncs(0);
            // A node that does not come up stays without an `Up`: the rules see that.
            n.wait_up(DEADLINE);
        }
        std::thread::sleep(RECOVERY);
        let mut step = self.control.finish(self, plan.steps.iter().map(|s| s.id).max().unwrap_or(0) + 1);
        gc::until_quiet(self);
        self.history.push(What::Settled);
        for vol in self.control.live() {
            let Some(node) = self.control.attached(vol).and_then(|id| self.node(id)) else { continue };
            let size = node.volume_pages(vol, DEADLINE).unwrap_or(VOLUME_PAGES);
            let write = Io::Write { page: 0, pages: LOOK_WRITE, fua: false, fill: Fill::Own };
            let mut ios = vec![write, Io::Flush, Io::Read { page: 0, pages: LOOK_WRITE }];
            ios.extend(looked_at(plan, vol, size).into_iter().map(|(page, pages)| Io::Read { page, pages }));
            for io in ios {
                self.guest(node, step, vol, io);
                step += 1;
            }
        }
    }
}

/// What the final look reads of a volume of `size` pages: each range the plan wrote to it, and its last pages, which most plans leave untouched
/// and which must still read zeros. The whole volume would cost a scheduling step for every block of it.
fn looked_at(plan: &Plan, vol: Vol, size: u32) -> Vec<(u32, u32)> {
    let mut wrote: Vec<(u32, u32)> = plan
        .steps
        .iter()
        .filter_map(|s| match s.act {
            Act::Guest(v, Io::Write { page, pages, .. } | Io::Zero { page, pages, .. }) if v == vol => Some((page, page.saturating_add(pages))),
            _ => None,
        })
        .chain([(size.saturating_sub(LOOK_WRITE), size)])
        .collect();
    wrote.sort_unstable();
    let mut ranges: Vec<(u32, u32)> = Vec::new();
    for (from, to) in wrote.into_iter().map(|(from, to)| (from, to.min(size))).filter(|(from, to)| from < to) {
        match ranges.last_mut() {
            Some((_, end)) if from <= *end => *end = to.max(*end),
            _ => ranges.push((from, to)),
        }
    }
    ranges.into_iter().flat_map(|(from, to)| (from..to).step_by(LOOK_PAGES as usize).map(move |p| (p, LOOK_PAGES.min(to - p)))).collect()
}

/// Whether an answer says the thing was done.
#[cfg(test)]
pub fn done(a: &Answer) -> bool {
    matches!(a, Answer::Ok | Answer::Pages(_) | Answer::Snapshot(_))
}
