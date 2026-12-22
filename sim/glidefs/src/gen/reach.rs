//! How often each rare situation truly happened in a story, from its history alone. One that stays at zero over many seeds is a hole in the
//! simulator, and says more than line coverage. The list follows "What a story must reach" in `sim/ARCHITECTURE.md`, line by line.
use crate::history::{Answer, Boot, DiskLeft, Event, Request, Token, What};
use crate::plan::{Act, Control, Fault, Fill, GuestPath, Heads, Io, LinkFault, NodeId, Plan, Setup, Source, StepId, Store, Vol};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

/// Every situation, so a zero shows, with the part of the world it cannot happen without, as [`unbuilt`] names it (empty: none).
const SITUATIONS: [(&str, &str); 52] = [
    // Guests write over ublk.
    ("guest write through the handler", ""),
    ("guest write through zero-copy", "zero copy"),
    // Flushes, compaction and large packs.
    ("wrote past the flush threshold", "flush threshold"),
    ("wrote bytes that do not compress", ""),
    ("upload sent in parts", ""),
    // Collection while guests write.
    ("gc deleted something", ""),
    ("write during a gc pass", ""),
    ("gc pass with no grace", "gc grace"),
    ("gc deleted something with no grace", "gc grace"),
    ("collector killed during a pass", "collector kill"),
    // Equal content.
    ("equal bytes written again", ""),
    ("equal bytes written during a gc pass", ""),
    // A replaced node whose guest runs.
    ("takeover from a live owner", ""),
    ("takeover from a stalled owner", ""),
    ("superseded owner acked a write", "stale"),
    ("superseded owner acked a flush", "stale"),
    ("old holder's call during the new one's", "stale"),
    ("attached back to an earlier holder", ""),
    // The daemon restarts under guests.
    ("handoff reached a new boot", "handoff"),
    ("handoff under writes", "handoff"),
    ("stop reached a new boot", "stop"),
    ("crash with unflushed writes", ""),
    ("crash during a write", ""),
    ("crash during a flush", ""),
    ("crash during a call", ""),
    ("crash during an attach", ""),
    // Two head stores, which fail apart from the objects.
    ("story with DynamoDB heads", ""),
    ("story with S3 heads", "s3 heads"),
    ("one store's link failed", "one store's link"),
    // Blessed bases.
    ("base blessed", ""),
    ("base forked", ""),
    // Damage.
    ("bits flipped on a disk", "flipped bits"),
    ("disk reads failed", "failed reads"),
    ("replies damaged", "damaged replies"),
    // Data kept: read with no cache to lean on.
    ("read on an empty disk at the end", ""),
    ("copy read on an empty disk at the end", ""),
    // The seams between calls.
    ("attach answered cache_lost", ""),
    ("loss accepted", ""),
    ("refused as superseded or fenced", ""),
    ("write racing a snapshot", ""),
    ("write racing a fork", ""),
    ("purged name created again", ""),
    ("purge during a gc pass", ""),
    ("create cut off by a crash", ""),
    ("flush answered after a failed one", ""),
    ("power loss", ""),
    ("disk lost", ""),
    ("disk full", ""),
    ("syncs failed", ""),
    ("clock skewed", ""),
    ("store link failed", ""),
    ("no answer in time", ""),
];

/// The part a situation that never happened may be waiting for.
pub fn needs(situation: &str) -> &'static str {
    SITUATIONS.iter().find(|s| s.0 == situation).map_or("", |s| s.1)
}

/// The parts of the plan the world did not do as asked: what it said it does not simulate, and where what it ran with is not what was asked.
pub fn unbuilt(plan: &Plan, history: &[Event]) -> BTreeSet<&'static str> {
    let act = |id: StepId| plan.steps.iter().find(|s| s.id == id).map(|s| &s.act);
    let mut parts = BTreeSet::new();
    for e in history {
        match e.what {
            What::NotSimulated { step } => {
                parts.insert(match act(step) {
                    Some(Act::Stale(..)) => "stale",
                    Some(Act::Chaos(Fault::Handoff { .. })) => "handoff",
                    Some(Act::Chaos(Fault::Stop { .. })) => "stop",
                    Some(Act::Chaos(Fault::FailReads { .. })) => "failed reads",
                    Some(Act::Chaos(Fault::FlipBits { .. })) => "flipped bits",
                    Some(Act::Chaos(Fault::Link { what: LinkFault::Damaged { .. }, .. })) => "damaged replies",
                    Some(Act::Chaos(Fault::Link { .. })) => "one store's link",
                    _ => "another act",
                });
            }
            What::Skipped { step } => {
                if let Some(Act::Chaos(Fault::Kill { node, .. })) = act(step)
                    && *node == plan.nodes
                {
                    parts.insert("collector kill");
                }
            }
            What::Built(built) => {
                let Setup { heads, path, flush_blocks } = plan.setup;
                if built.heads != heads {
                    parts.insert("s3 heads");
                }
                if built.path != path {
                    parts.insert("zero copy");
                }
                if built.flush_blocks != flush_blocks {
                    parts.insert("flush threshold");
                }
            }
            What::GcBegan { step, grace_ms } => {
                if matches!(act(step), Some(Act::Gc { grace_ms: asked }) if *asked != grace_ms) {
                    parts.insert("gc grace");
                }
            }
            _ => {}
        }
    }
    parts
}

/// What an event is about. Neither: the whole story (the collector, the setup).
type Who = (Option<Vol>, Option<NodeId>);

/// The volumes and nodes a situation has been met on so far, a bit each.
#[derive(Clone, Copy, Default)]
struct Met {
    vols: u64,
    nodes: u64,
    whole: bool,
}

impl Met {
    fn add(&mut self, (vol, node): Who) {
        self.vols |= vol.map_or(0, |v| 1 << (v % 64));
        self.nodes |= node.map_or(0, |n| 1 << (n % 64));
        self.whole |= vol.is_none() && node.is_none();
    }

    /// Whether something about `who` comes after this on the same volume or node. The whole story is every volume and node.
    fn meets(self, (vol, node): Who) -> bool {
        self.whole
            || (vol.is_none() && node.is_none() && (self.vols | self.nodes) != 0)
            || vol.is_some_and(|v| self.vols & 1 << (v % 64) != 0)
            || node.is_some_and(|n| self.nodes & 1 << (n % 64) != 0)
    }
}

#[derive(Default)]
struct Seen {
    counts: BTreeMap<&'static str, u32>,
    /// What the event being looked at is about.
    about: Who,
    /// By situation.
    met: Vec<Met>,
    /// `(a, b)`: `b` happened on a volume or node after `a` had.
    pairs: BTreeSet<(usize, usize)>,
    built: Setup,
    nodes: NodeId,
    /// Writes and calls sent and not answered.
    ios: BTreeMap<StepId, (Boot, Vol, Io)>,
    calls: BTreeMap<(StepId, u32), (Boot, Vol, Control, Request, Token)>,
    /// The blocks with acknowledged writes no flush covers, by the boot that took them.
    dirty: BTreeMap<(Boot, Vol), BTreeSet<u32>>,
    /// Where each volume was last attached, and at what token.
    owner: BTreeMap<Vol, (Boot, Token)>,
    /// Every node that has held the volume since it was made.
    held: BTreeMap<Vol, BTreeSet<NodeId>>,
    stalled: BTreeMap<NodeId, Duration>,
    handoff: BTreeSet<NodeId>,
    stopping: BTreeSet<NodeId>,
    purged: BTreeSet<Vol>,
    /// The collector run going on, and its grace.
    gc: Option<(StepId, u32)>,
    failed_flush: BTreeSet<Vol>,
    settled: bool,
    /// The nodes whose disk was emptied, or which first came up, after settle; and the volumes forked since.
    empty: BTreeSet<NodeId>,
    forked_late: BTreeSet<Vol>,
}

/// Blocks of a volume, as the daemon counts them against its flush threshold (128 KiB).
const BLOCK_PAGES: u32 = 32;

impl Seen {
    fn hit(&mut self, what: &'static str) {
        *self.counts.get_mut(what).expect("a listed situation") += 1;
        let b = SITUATIONS.iter().position(|s| s.0 == what).expect("a listed situation");
        let about = self.about;
        self.pairs.extend(self.met.iter().enumerate().filter(|(_, a)| a.meets(about)).map(|(a, _)| (a, b)));
        self.met[b].add(about);
    }

    fn about(&self, what: &What) -> Who {
        match what {
            What::Io { vol, on, .. } | What::Control { vol, on, .. } => (Some(*vol), Some(on.node)),
            What::Answer { step, call, .. } => {
                let call = self.calls.get(&(*step, *call)).map(|c| (Some(c.1), Some(c.0.node)));
                call.or_else(|| self.ios.get(step).map(|i| (Some(i.1), Some(i.0.node)))).unwrap_or_default()
            }
            What::Up(boot) | What::Down { boot, .. } => (None, Some(boot.node)),
            What::Fault { fault, .. } => (None, Some(faulted(*fault))),
            _ => (None, None),
        }
    }

    fn down(&mut self, boot: Boot, disk: DiskLeft) {
        match disk {
            DiskLeft::Whole => {}
            DiskLeft::SyncedAtLeast => self.hit("power loss"),
            DiskLeft::Nothing => {
                self.hit("disk lost");
                if self.settled {
                    self.empty.insert(boot.node);
                }
            }
        }
        if self.dirty.iter().any(|((b, _), blocks)| *b == boot && !blocks.is_empty()) {
            self.hit("crash with unflushed writes");
        }
        let ios: Vec<Io> = self.ios.values().filter(|i| i.0 == boot).map(|i| i.2).collect();
        if ios.iter().any(|io| matches!(io, Io::Write { .. } | Io::Zero { .. })) {
            self.hit("crash during a write");
        }
        if ios.contains(&Io::Flush) {
            self.hit("crash during a flush");
        }
        let calls: Vec<Request> = self.calls.values().filter(|c| c.0 == boot).map(|c| c.3).collect();
        if !calls.is_empty() {
            self.hit("crash during a call");
        }
        if calls.contains(&Request::Attach) {
            self.hit("crash during an attach");
        }
        if calls.contains(&Request::Create) {
            self.hit("create cut off by a crash");
        }
        self.ios.retain(|_, i| i.0 != boot);
        self.calls.retain(|_, c| c.0 != boot);
        self.dirty.retain(|(b, _), _| *b != boot);
    }

    fn superseded(&self, vol: Vol, on: Boot) -> bool {
        self.owner.get(&vol).is_some_and(|(o, _)| o.node != on.node)
    }

    fn answered(&mut self, step: StepId, call: u32, answer: &Answer) {
        if self.gc.is_some_and(|(g, _)| g == step) {
            self.gc = None;
        }
        if *answer == Answer::TimedOut {
            self.hit("no answer in time");
        }
        let ok = matches!(answer, Answer::Ok | Answer::Pages(_) | Answer::Snapshot(_) | Answer::Dropped(_));
        if let Some((boot, vol, op, request, token)) = self.calls.remove(&(step, call)) {
            match answer {
                Answer::Refused { code, .. } if code == "cache_lost" => self.hit("attach answered cache_lost"),
                Answer::Refused { code, .. } if code == "superseded" || code == "fenced" => self.hit("refused as superseded or fenced"),
                _ => {}
            }
            if !ok {
                return;
            }
            match request {
                Request::Create | Request::Attach => {
                    if request == Request::Create {
                        if self.purged.remove(&vol) {
                            self.hit("purged name created again");
                        }
                        if matches!(op, Control::Fork { from: Source::Base(_), .. }) {
                            self.hit("base forked");
                        }
                        if self.settled && matches!(op, Control::Fork { .. }) {
                            self.forked_late.insert(vol);
                        }
                        self.held.remove(&vol);
                    }
                    let elsewhere = self.owner.get(&vol).is_some_and(|(o, _)| o.node != boot.node);
                    if request == Request::Attach && elsewhere && self.held.get(&vol).is_some_and(|h| h.contains(&boot.node)) {
                        self.hit("attached back to an earlier holder");
                    }
                    self.held.entry(vol).or_default().insert(boot.node);
                    self.owner.insert(vol, (boot, token));
                }
                // The owner stays on record: an attach after a detach may still go back to an earlier holder.
                Request::Detach => {
                    self.dirty.remove(&(boot, vol));
                }
                Request::Purge => {
                    self.owner.remove(&vol);
                    self.held.remove(&vol);
                    self.dirty.remove(&(boot, vol));
                    self.purged.insert(vol);
                }
                Request::Rollback => self.hit("loss accepted"),
                Request::Promote => self.hit("base blessed"),
                _ => {}
            }
        } else if let Some((boot, vol, io)) = self.ios.remove(&step) {
            if io == Io::Flush && !ok {
                self.failed_flush.insert(vol);
            }
            if !ok {
                return;
            }
            match io {
                Io::Write { page, pages, fua, fill } => {
                    self.hit(match self.built.path {
                        GuestPath::Handler => "guest write through the handler",
                        GuestPath::ZeroCopy => "guest write through zero-copy",
                    });
                    match fill {
                        Fill::Own => {}
                        Fill::Noise => self.hit("wrote bytes that do not compress"),
                        Fill::Like(_) => self.hit("equal bytes written again"),
                    }
                    self.wrote(boot, vol, page, pages, fua);
                }
                Io::Zero { page, pages, .. } => self.wrote(boot, vol, page, pages, false),
                Io::Flush => {
                    if self.failed_flush.remove(&vol) {
                        self.hit("flush answered after a failed one");
                    }
                    if self.superseded(vol, boot) {
                        self.hit("superseded owner acked a flush");
                    }
                    self.dirty.remove(&(boot, vol));
                }
                Io::Read { .. } => {
                    if self.settled && self.empty.contains(&boot.node) {
                        self.hit("read on an empty disk at the end");
                        if self.forked_late.contains(&vol) {
                            self.hit("copy read on an empty disk at the end");
                        }
                    }
                }
            }
        }
    }

    fn wrote(&mut self, boot: Boot, vol: Vol, page: u32, pages: u32, fua: bool) {
        if self.superseded(vol, boot) {
            self.hit("superseded owner acked a write");
        }
        if fua {
            return;
        }
        let dirty = self.dirty.entry((boot, vol)).or_default();
        let before = dirty.len();
        dirty.extend(page / BLOCK_PAGES..=(page + pages - 1) / BLOCK_PAGES);
        let now = dirty.len();
        if self.built.flush_blocks.is_some_and(|n| before < usize::from(n) && now >= usize::from(n)) {
            self.hit("wrote past the flush threshold");
        }
    }

    fn io(&mut self, step: StepId, vol: Vol, on: Boot, io: Io) {
        if matches!(io, Io::Write { .. } | Io::Zero { .. }) {
            if self.calls.values().any(|c| c.1 == vol && c.3 == Request::Snapshot) {
                self.hit("write racing a snapshot");
            }
            if self.calls.values().any(|c| matches!(c.2, Control::Fork { from: Source::Volume(s), .. } if s == vol)) {
                self.hit("write racing a fork");
            }
            if self.gc.is_some() {
                self.hit("write during a gc pass");
                if matches!(io, Io::Write { fill: Fill::Like(_), .. }) {
                    self.hit("equal bytes written during a gc pass");
                }
            }
        }
        if self.superseded(vol, on) && self.calls.values().any(|c| c.1 == vol && c.0.node != on.node) {
            self.hit("old holder's call during the new one's");
        }
        self.ios.insert(step, (on, vol, io));
    }

    fn fault(&mut self, at: Duration, fault: Fault) {
        match fault {
            Fault::Stall { node, for_ms } => {
                self.stalled.insert(node, at + Duration::from_millis(u64::from(for_ms)));
            }
            Fault::Handoff { node } => {
                let writing = self.ios.values().any(|i| i.0.node == node && matches!(i.2, Io::Write { .. }));
                if writing || self.dirty.iter().any(|((b, _), blocks)| b.node == node && !blocks.is_empty()) {
                    self.hit("handoff under writes");
                }
                self.handoff.insert(node);
            }
            Fault::Stop { node } => {
                self.stopping.insert(node);
            }
            Fault::Kill { node, .. } if node >= self.nodes => {
                if self.gc.is_some() {
                    self.hit("collector killed during a pass");
                }
            }
            Fault::DiskFull { .. } => self.hit("disk full"),
            Fault::FailSyncs { .. } => self.hit("syncs failed"),
            Fault::ClockSkew { .. } => self.hit("clock skewed"),
            Fault::FlipBits { .. } => self.hit("bits flipped on a disk"),
            Fault::FailReads { .. } => self.hit("disk reads failed"),
            Fault::Link { store, what, .. } => {
                self.hit("store link failed");
                if store != Store::Both {
                    self.hit("one store's link failed");
                }
                if matches!(what, LinkFault::Damaged { .. }) {
                    self.hit("replies damaged");
                }
            }
            // A node that dies first restarts for that, not because it was handed over.
            Fault::Kill { node, .. } | Fault::PowerLoss { node, .. } | Fault::LoseDisk { node, .. } => {
                self.handoff.remove(&node);
            }
            Fault::KillSuccessor { .. } => {}
        }
    }

    fn see(&mut self, e: &Event) {
        self.about = self.about(&e.what);
        match &e.what {
            What::Built(setup) => {
                self.built = *setup;
                self.hit(match setup.heads {
                    Heads::Dynamo => "story with DynamoDB heads",
                    Heads::S3 => "story with S3 heads",
                });
            }
            What::Io { step, vol, on, io } => self.io(*step, *vol, *on, *io),
            What::Control { step, call, vol, on, op, request, token } => {
                if let (Control::Takeover { .. }, Request::Attach, Some(&(old, _))) = (op, request, self.owner.get(vol))
                    && old.node != on.node
                {
                    let stalled = self.stalled.get(&old.node).is_some_and(|&until| e.at < until);
                    self.hit(if stalled { "takeover from a stalled owner" } else { "takeover from a live owner" });
                }
                if self.calls.values().any(|c| c.1 == *vol && c.0.node != on.node && c.4 != *token) {
                    self.hit("old holder's call during the new one's");
                }
                if *request == Request::Purge && self.gc.is_some() {
                    self.hit("purge during a gc pass");
                }
                self.calls.insert((*step, *call), (*on, *vol, *op, *request, *token));
            }
            What::Answer { step, call, answer } => self.answered(*step, *call, answer),
            What::Skipped { step } => {
                self.ios.remove(step);
            }
            What::Fault { fault, .. } => self.fault(e.at, *fault),
            What::Rotted { .. } => {}
            What::GcBegan { step, grace_ms } => {
                self.gc = Some((*step, *grace_ms));
                if *grace_ms == 0 {
                    self.hit("gc pass with no grace");
                }
                if self.ios.values().any(|i| matches!(i.2, Io::Write { .. } | Io::Zero { .. })) {
                    self.hit("write during a gc pass");
                }
            }
            What::GcPass { deleted, .. } => {
                if *deleted > 0 {
                    self.hit("gc deleted something");
                    if self.gc.is_some_and(|(_, grace)| grace == 0) {
                        self.hit("gc deleted something with no grace");
                    }
                }
            }
            What::Multipart { uploads } => {
                if *uploads > 0 {
                    self.hit("upload sent in parts");
                }
            }
            What::Up(boot) => {
                if boot.boot == 1 && !self.settled {
                    self.nodes = self.nodes.max(boot.node + 1);
                }
                if boot.boot == 1 && self.settled {
                    self.empty.insert(boot.node);
                }
                if self.handoff.remove(&boot.node) {
                    self.hit("handoff reached a new boot");
                }
                if self.stopping.remove(&boot.node) {
                    self.hit("stop reached a new boot");
                }
            }
            What::Down { boot, disk } => self.down(*boot, *disk),
            What::Settled => self.settled = true,
            What::NotSimulated { .. } | What::Stale { .. } | What::Stored { .. } => {}
        }
    }
}

fn faulted(fault: Fault) -> NodeId {
    match fault {
        Fault::Kill { node, .. }
        | Fault::PowerLoss { node, .. }
        | Fault::LoseDisk { node, .. }
        | Fault::Stall { node, .. }
        | Fault::Handoff { node }
        | Fault::KillSuccessor { node }
        | Fault::Stop { node }
        | Fault::DiskFull { node, .. }
        | Fault::FailSyncs { node, .. }
        | Fault::FailReads { node, .. }
        | Fault::FlipBits { node, .. }
        | Fault::ClockSkew { node, .. }
        | Fault::Link { node, .. } => node,
    }
}

fn seen(history: &[Event]) -> Seen {
    let met = vec![Met::default(); SITUATIONS.len()];
    let mut seen = Seen { counts: SITUATIONS.iter().map(|s| (s.0, 0)).collect(), met, ..Seen::default() };
    history.iter().for_each(|e| seen.see(e));
    seen
}

pub fn reach(history: &[Event]) -> BTreeMap<&'static str, u32> {
    seen(history).counts
}

/// One thing a story showed. A situation so many times over (1, 2, 3-4, 5-8, ...), or one situation after another on a volume or node.
pub type Feature = u32;
const PAIR: Feature = 1 << 16;

/// What a story reached, from its history alone: what `explore` tells stories apart by. In order, each once.
pub fn signal(history: &[Event]) -> Vec<Feature> {
    let seen = seen(history);
    let index = |what: &str| SITUATIONS.iter().position(|s| s.0 == what).expect("a listed situation") as Feature;
    let mut all: Vec<Feature> = seen.counts.iter().filter(|(_, n)| **n > 0).map(|(what, &n)| index(what) * 64 + bucket(n)).collect();
    all.extend(seen.pairs.iter().map(|&(a, b)| PAIR + (a * SITUATIONS.len() + b) as Feature));
    all.sort_unstable();
    all
}

/// 1, 2, 3-4, 5-8, ... are 0, 1, 2, 3, ...
fn bucket(n: u32) -> u32 {
    u32::BITS - (n - 1).leading_zeros()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::history::What;
    use crate::plan::Step;

    fn told(whats: Vec<What>) -> Vec<Event> {
        whats.into_iter().map(|what| Event { at: Duration::ZERO, what }).collect()
    }

    fn reached(whats: Vec<What>) -> Vec<(&'static str, u32)> {
        reach(&told(whats)).into_iter().filter(|(_, n)| *n > 0).collect()
    }

    const N0: Boot = Boot { node: 0, boot: 1 };
    const WRITE: Io = Io::Write { page: 0, pages: 1, fua: false, fill: Fill::Own };

    #[test]
    fn a_signal_is_how_often_and_what_came_after_what_on_one_volume_or_node() {
        assert_eq!([1, 2, 3, 4, 5, 8, 9].map(bucket), [0, 1, 2, 2, 3, 3, 4]);
        let (one, two) = (N0, Boot { node: 1, boot: 1 });
        let wrote = |step, vol, on| {
            let io = Io::Write { page: 0, pages: 1, fua: false, fill: Fill::Noise };
            [What::Io { step, vol, on, io }, What::Answer { step, call: 0, answer: Answer::Ok }]
        };
        let history = |apart: bool| {
            let mut whats = vec![What::Fault { step: 1, fault: Fault::FailSyncs { node: 0, n: 1 } }];
            whats.extend(wrote(2, 0, if apart { two } else { one }));
            signal(&told(whats))
        };
        let pairs = |signal: Vec<Feature>| signal.into_iter().filter(|f| *f >= PAIR).count();
        // On one node the write comes after the failed syncs; on two it does not. Noise comes after the handler's write either way.
        assert!(pairs(history(false)) > pairs(history(true)));
        assert_eq!(history(false).len() - pairs(history(false)), 3);
    }

    #[test]
    fn a_crash_is_counted_by_what_it_cut() {
        let seen = reached(vec![
            What::Io { step: 1, vol: 0, on: N0, io: WRITE },
            What::Answer { step: 1, call: 0, answer: Answer::Ok },
            What::Io { step: 2, vol: 0, on: N0, io: Io::Flush },
            What::Down { boot: N0, disk: DiskLeft::SyncedAtLeast },
        ]);
        let want = [("crash during a flush", 1), ("crash with unflushed writes", 1), ("guest write through the handler", 1), ("power loss", 1)];
        assert_eq!(seen, want);
    }

    #[test]
    fn a_collector_run_is_what_happens_between_its_start_and_its_answer() {
        let like = Io::Write { page: 0, pages: 1, fua: false, fill: Fill::Like(1) };
        let seen = reached(vec![
            What::Up(N0),
            What::GcBegan { step: 3, grace_ms: 0 },
            What::Fault { step: 4, fault: Fault::Kill { node: 1, down_ms: 1 } },
            What::Io { step: 5, vol: 0, on: N0, io: like },
            What::GcPass { step: 3, deleted: 2 },
            What::Answer { step: 3, call: 0, answer: Answer::Ok },
            What::Io { step: 6, vol: 0, on: N0, io: WRITE },
        ]);
        let want = [
            ("collector killed during a pass", 1),
            ("equal bytes written during a gc pass", 1),
            ("gc deleted something", 1),
            ("gc deleted something with no grace", 1),
            ("gc pass with no grace", 1),
            ("write during a gc pass", 1),
        ];
        assert_eq!(seen, want);
    }

    #[test]
    fn what_was_asked_and_not_built_is_named() {
        let setup = Setup { heads: Heads::S3, path: GuestPath::ZeroCopy, flush_blocks: Some(2) };
        let acts = [Act::Gc { grace_ms: 0 }, Act::Chaos(Fault::Kill { node: 1, down_ms: 1 }), Act::Chaos(Fault::Handoff { node: 0 })];
        let steps = acts.into_iter().zip(1..).map(|(act, id)| Step { id, gap_ms: 0, act }).collect();
        let plan = Plan { seed: 0, nodes: 1, setup, steps };
        let history = told(vec![
            What::Built(Setup { heads: Heads::S3, ..Setup::default() }),
            What::GcBegan { step: 1, grace_ms: 9 },
            What::Skipped { step: 2 },
            What::NotSimulated { step: 3 },
        ]);
        let want = BTreeSet::from(["collector kill", "flush threshold", "gc grace", "handoff", "zero copy"]);
        assert_eq!(unbuilt(&plan, &history), want);
    }

    #[test]
    fn every_part_a_situation_waits_for_can_be_named() {
        let parts = [
            "", "stale", "handoff", "stop", "failed reads", "flipped bits", "damaged replies", "one store's link", "collector kill", "s3 heads",
            "zero copy", "flush threshold", "gc grace",
        ];
        for (what, part) in SITUATIONS {
            assert!(parts.contains(&part), "{what} waits for {part}");
        }
        assert_eq!(SITUATIONS.iter().map(|s| s.0).collect::<BTreeSet<_>>().len(), SITUATIONS.len());
    }
}
