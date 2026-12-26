//! The world a plan runs in: nodes, their disks, the cloud and the control plane. It does what the plan says and writes down what happened.
mod bless;
mod chaos;
mod cloud;
mod control;
mod gc;
mod guest;
mod lanes;
mod look;
mod node;
mod stale;
mod tail;

use crate::history::{Answer, History, What};
use crate::plan::{Act, Io, NodeId, Plan, RECOVERY, Setup, Step, StepId, Vol};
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
/// Longer than any fault keeps a machine off, with the time a start takes.
const COMES_BACK: Duration = Duration::from_secs(10);
/// How long the settle waits for a daemon that is starting. A start's request on a link that was cut waits out the object store client's whole
/// timeout (`parse_object_store.rs`, `DEFAULT_REQUEST_TIMEOUT`, 300 s) though the link has healed; instd's sweep waits for as long as it takes.
const BOOT_DEADLINE: Duration = Duration::from_secs(900);

pub struct World {
    pub history: Arc<History>,
    cloud: Arc<Cloud>,
    collector: gc::Collector,
    pub nodes: Vec<Arc<Node>>,
    /// The final look's machine, off until then.
    spare: Arc<Node>,
    /// Each node's network, and after them the collector's.
    lines: Vec<Line>,
    /// The threads that end the faults still running.
    healers: Mutex<Vec<JoinHandle<()>>>,
    control: control::Control,
    moments: lanes::Moments,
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
        crate::history::story(Arc::clone(&history));
        history.push(What::Built(setup));
        let dir = std::env::temp_dir().join("nodes");
        let lines: Vec<_> = (0..=nodes).map(|n| Line { link: cloud.link(n), newest: Default::default() }).collect();
        let collector = gc::Collector::new(lines[usize::from(nodes)].link.clone());
        // The collector's link is number `nodes`.
        let spare_id = nodes + 1;
        let nodes: Vec<_> = (0..nodes)
            .map(|n| Node::new(n, dir.join(format!("node{n}")), setup, lines[usize::from(n)].link.clone(), Arc::clone(&history)))
            .collect();
        let spare = Node::new(spare_id, dir.join("spare"), setup, cloud.link(spare_id), Arc::clone(&history));
        for n in &nodes {
            n.start();
            assert!(n.wait_up(DEADLINE), "a healthy node starts");
        }
        World { history, cloud, collector, nodes, spare, lines, healers: Mutex::default(), control: control::Control::new(), moments: Default::default() }
    }

    fn node(&self, id: NodeId) -> Option<&Node> {
        self.nodes.get(usize::from(id)).or_else(|| (id == self.spare.id).then_some(&self.spare)).map(|n| &**n)
    }

    fn step(self: &Arc<Self>, s: &Step) {
        match &s.act {
            Act::Guest(vol, io) => match self.guests_node(*vol) {
                Some(node) => self.guest(node, s.id, *vol, *io),
                None => self.history.push(What::Skipped { step: s.id, why: format!("the volume is {}, so no guest runs", self.control.stands(*vol)) }),
            },
            Act::Chaos(fault) => chaos::inject(self, s.id, *fault),
            Act::Stale(vol, op) => stale::act(self, s.id, *vol, *op),
            Act::Gc { grace_ms } => {
                if let Some(answer) = gc::pass(self, s.id, Duration::from_millis(u64::from(*grace_ms))) {
                    self.history.push(What::Answer { step: s.id, call: 0, answer });
                }
            }
            Act::Control(vol, op) => self.control.step(self, s, *vol, *op),
            Act::Bless { base, image, kill_ms } => bless::bless(self, s.id, *base, *image, *kill_ms),
            Act::AbandonBless { base } => bless::abandon(self, s.id, *base),
        }
    }

    /// Where the volume's guest runs, once it does. A guest whose daemon died waits for the next one, as its device keeps what it asked
    /// (`UBLK_F_USER_RECOVERY`); one whose machine died runs again when instd has attached its volume there, and one of a volume being made when it
    /// is. `None`: the volume has no guest.
    fn guests_node(&self, vol: Vol) -> Option<&Node> {
        let running = || {
            let (id, restarts) = self.control.running(vol)?;
            self.node(id).filter(|n| n.takes_io(COMES_BACK) && n.restarts() == restarts)
        };
        running().or_else(|| {
            self.control.sweep(self, vol);
            running()
        })
    }

    fn guest(&self, node: &Node, step: StepId, vol: Vol, io: Io) {
        // Between a handoff's two daemons the device holds what its guest sends.
        if node.succeeding() {
            node.wait_up(DEADLINE);
        }
        let Some(on) = node.boot() else {
            return self.history.push(What::Skipped { step, why: "the daemon is down".into() });
        };
        // No hooked call between the boot read above and the call, so the event names the boot that gets it.
        self.history.push(What::Io { step, vol, on, io });
        let sent = node.io(vol, step, io, DEADLINE);
        for (step, request) in guest::take_asked() {
            self.history.push(What::TrimAsked { step, request });
        }
        let answer = match sent {
            Some(IoReply::Answered(answer)) => answer,
            Some(IoReply::TimedOut) => Answer::TimedOut,
            Some(IoReply::Died) => return,
            // The guest runs on and its device is there, so a daemon that serves no such volume fails the request.
            None if self.control.running(vol) == Some((node.id, node.restarts())) => Answer::IoError("no export serves the device".into()),
            None => return self.history.push(What::Skipped { step, why: "the guest stopped while it was sent".into() }),
        };
        self.history.push(What::Answer { step, call: 0, answer });
    }

    /// Make the world quiet, then look at what there is ([`look`]).
    fn settle(&self, plan: &Plan) {
        let step = self.quiet(plan);
        self.look(plan, step);
    }

    /// What each node still owes and cannot serve, all its retries since the world healed included (`RECOVERY`), and the files it has of each volume.
    fn withheld(&self, plan: &Plan) {
        let vols: std::collections::BTreeSet<_> = plan.steps.iter().filter_map(|s| if let crate::plan::Act::Control(vol, _) = s.act { Some(vol) } else { None }).collect();
        for n in &self.nodes {
            for &vol in &vols {
                if let (Some(on), Some(why)) = (n.boot(), n.withholds(vol, DEADLINE)) {
                    self.history.push(What::Withheld { on, vol, why });
                }
                let files = n.files_of(vol);
                if let Some(on) = n.boot().filter(|_| !files.is_empty()) {
                    self.history.push(What::Files { on, vol, files });
                }
            }
        }
    }

    /// Heal everything, let owed work finish and collect the garbage. Returns the first step id still free.
    fn quiet(&self, plan: &Plan) -> StepId {
        self.healed();
        self.cloud.heal();
        for n in &self.nodes {
            n.skew_clock(0);
            n.fail_syncs(0);
            // A node that does not come up stays without an `Up`: the rules see that.
            n.wait_up(BOOT_DEADLINE);
        }
        std::thread::sleep(RECOVERY);
        self.control.network_heals();
        let step = self.control.finish(self, plan.steps.iter().map(|s| s.id).max().unwrap_or(0) + 1);
        let step = bless::clean_up(self, step);
        gc::until_quiet(self, 0);
        self.withheld(plan);
        self.history.push(What::Settled);
        step
    }
}

/// Whether an answer says the thing was done.
#[cfg(test)]
pub fn done(a: &Answer) -> bool {
    matches!(a, Answer::Ok | Answer::Pages(_) | Answer::Snapshot(_) | Answer::Dropped(_))
}
