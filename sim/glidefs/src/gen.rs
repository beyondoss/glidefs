//! A plan from a seed, made to reach rare states often. Uniform choice does not: it makes long, dull stories.
//!
//! Each seed first draws a **profile** (swarm testing, Groce et al., ISSTA 2012: each story switches a random subset of acts and faults on, and
//! draws its rates), then the steps. Few volumes and nodes, most I/O on a handful of blocks, faults placed while a call is in flight, and a few
//! scripted shapes at the seams: a fork with collection between its steps, a snapshot deleted while it is forked, a takeover from a stalled owner.
//!
//! The generator keeps its own guess of where each volume is, so most steps find their target. Nothing relies on the guess: a wrong one is a step
//! the world skips.
mod reach;

pub use reach::reach;

use crate::plan::{Act, Control, Fault, Fill, Io, Lane, LinkFault, NodeId, Plan, Setup, Source, Stale, Step, Store, VOLUME_PAGES, Vol};
use simos::Rng;
use std::collections::BTreeMap;

const GRACE_MS: u32 = 600_000;
const BLOCK_PAGES: u32 = 32;
const CHUNK_PAGES: u32 = 32 * 1024;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Home {
    Absent,
    On(NodeId),
    Detached,
}

#[derive(Clone, Copy)]
struct Guess {
    home: Home,
    snapshots: u8,
    grown: u32,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Kill,
    PowerLoss,
    LoseDisk,
    Stall,
    Handoff,
    Stop,
    DiskFull,
    FailSyncs,
    ClockSkew,
    Link,
}

const KINDS: [Kind; 10] =
    [Kind::Kill, Kind::PowerLoss, Kind::LoseDisk, Kind::Stall, Kind::Handoff, Kind::Stop, Kind::DiskFull, Kind::FailSyncs, Kind::ClockSkew, Kind::Link];

#[derive(Clone, Copy, PartialEq, Eq)]
enum Shape {
    ForkAndCollect,
    DeleteWhileForking,
    Recreate,
    StalledTakeover,
    CrashInFlush,
    SnapshotRace,
}

const SHAPES: [Shape; 6] =
    [Shape::ForkAndCollect, Shape::DeleteWhileForking, Shape::Recreate, Shape::StalledTakeover, Shape::CrashInFlush, Shape::SnapshotRace];

/// What one story switches on.
struct Profile {
    faults: Vec<Kind>,
    shapes: Vec<Shape>,
    /// Out of 100, per beat.
    control: usize,
    fault: usize,
    gc: usize,
    /// Which of the optional guest and control acts happen at all, one bit each.
    acts: u64,
    /// The first pages of the blocks most I/O goes to.
    hot: Vec<u32>,
}

struct Gen {
    rng: Rng,
    profile: Profile,
    nodes: NodeId,
    vols: Vec<Guess>,
    bases: u8,
    /// Where the story has got to, and when each lane is free, in virtual milliseconds.
    now: u32,
    free: BTreeMap<Lane, u32>,
    steps: Vec<Step>,
}

/// About how long a step takes on a healthy world: what decides whether the next one waits for it.
fn takes(act: &Act) -> u32 {
    match act {
        Act::Guest(_, Io::Read { .. }) => 20,
        Act::Guest(..) => 1,
        Act::Control(..) => 200,
        Act::Stale(_, Stale::Io(_)) => 1,
        Act::Stale(..) => 200,
        Act::Gc { .. } => 300,
        Act::Chaos(_) => 0,
    }
}

impl Gen {
    fn below(&mut self, n: usize) -> u32 {
        self.rng.below(n) as u32
    }
    fn chance(&mut self, percent: usize) -> bool {
        self.rng.below(100) < percent
    }
    fn pick<T: Copy>(&mut self, from: &[T]) -> Option<T> {
        (!from.is_empty()).then(|| from[self.rng.below(from.len())])
    }
    fn on(&mut self, bit: u32) -> bool {
        self.profile.acts & (1 << bit) != 0
    }
    fn node(&mut self) -> NodeId {
        self.rng.below(usize::from(self.nodes)) as NodeId
    }
    fn other_node(&mut self, not: NodeId) -> Option<NodeId> {
        (self.nodes > 1).then(|| (not + 1 + self.rng.below(usize::from(self.nodes) - 1) as NodeId) % self.nodes)
    }

    /// Add `act` to start at `at`, or as soon after as its lane is free.
    fn at(&mut self, at: u32, act: Act) {
        let free = self.free.entry(act.lane()).or_default();
        let gap_ms = at.saturating_sub(*free);
        *free = at.max(*free) + takes(&act);
        let id = self.steps.len() as u32 + 1;
        self.steps.push(Step { id, gap_ms, act });
    }

    fn emit(&mut self, act: Act) {
        self.at(self.now, act);
    }

    fn fault(&mut self, kind: Kind, node: NodeId) -> Fault {
        let down_ms = 10 + self.below(3000);
        // Short enough to be a hiccup, or long enough that others give up on the node.
        let stall_ms = if self.chance(50) { 10 + self.below(1000) } else { 20_000 + self.below(70_000) };
        match kind {
            Kind::Kill => Fault::Kill { node, down_ms },
            Kind::PowerLoss => Fault::PowerLoss { node, down_ms },
            Kind::LoseDisk => Fault::LoseDisk { node, down_ms },
            Kind::Stall => Fault::Stall { node, for_ms: stall_ms },
            Kind::Handoff => Fault::Handoff { node },
            Kind::Stop => Fault::Stop { node },
            Kind::DiskFull => Fault::DiskFull { node, for_ms: 100 + self.below(5000) },
            Kind::FailSyncs => Fault::FailSyncs { node, n: 1 + self.below(3) as u8 },
            Kind::ClockSkew => {
                let ms = 100 + self.below(600_000) as i32;
                Fault::ClockSkew { node, ms: if self.chance(50) { ms } else { -ms } }
            }
            Kind::Link => {
                // One past the nodes is the collector's link.
                let node = if self.chance(15) { self.nodes } else { node };
                let what = match self.below(4) {
                    0 => LinkFault::Down,
                    1 => LinkFault::Errors { one_in: 2 + self.below(8) as u8 },
                    2 => LinkFault::LostReplies { one_in: 2 + self.below(8) as u8 },
                    _ => LinkFault::Slow { ms: if self.chance(20) { 12_000 } else { 50 + self.below(3000) } },
                };
                Fault::Link { node, store: Store::Both, what, for_ms: 100 + self.below(40_000) }
            }
        }
    }

    /// A fault of an enabled kind, if any, landing within 50 ms of now on `node`.
    fn trouble(&mut self, node: NodeId, percent: usize) {
        if !self.chance(percent) {
            return;
        }
        let Some(kind) = self.pick(&self.profile.faults.clone()) else { return };
        let fault = self.fault(kind, node);
        let at = self.now + self.below(50);
        self.at(at, Act::Chaos(fault));
        // Either side of a handoff may die at any point of it: the successor alone, or the daemon, which takes the successor with it.
        if kind == Kind::Handoff && self.chance(30) {
            let then = if self.chance(60) { Fault::KillSuccessor { node } } else { self.fault(Kind::Kill, node) };
            let at = at + 1 + self.below(400);
            self.at(at, Act::Chaos(then));
        }
    }

    /// A page range: mostly small and on a hot block, sometimes over a block edge, a whole block, or several.
    fn range(&mut self, vol: Vol) -> (u32, u32) {
        let end = VOLUME_PAGES + self.vols[usize::from(vol)].grown;
        let block = self.pick(&self.profile.hot.clone()).expect("a hot block");
        let (page, pages) = match self.below(20) {
            0..11 => (block + self.below(8), 1 + self.below(4)),
            11..13 => ((block + BLOCK_PAGES).saturating_sub(1 + self.below(2)), 2 + self.below(4)),
            13..16 => (block, BLOCK_PAGES),
            16 => (block, 2 * BLOCK_PAGES + self.below(BLOCK_PAGES as usize)),
            17 => (CHUNK_PAGES - 1 - self.below(3), 4 + self.below(4)),
            18 if end > VOLUME_PAGES => (VOLUME_PAGES + self.below((end - VOLUME_PAGES) as usize), 1),
            _ => (self.below(end as usize), 1 + self.below(8)),
        };
        let page = page.min(end - 1);
        (page, pages.min(end - page))
    }

    fn io(&mut self, vol: Vol) -> Io {
        let (page, pages) = self.range(vol);
        match self.below(100) {
            0..12 if self.on(0) => Io::Flush,
            12..20 if self.on(1) => Io::Zero { page, pages, trim: true },
            20..25 if self.on(2) => Io::Zero { page, pages, trim: false },
            25..55 => Io::Read { page, pages },
            _ => Io::Write { page, pages, fua: self.on(3) && self.chance(10), fill: Fill::Own },
        }
    }

    fn guest(&mut self) -> bool {
        let attached: Vec<Vol> = (0..self.vols.len()).filter(|&v| matches!(self.vols[v].home, Home::On(_))).map(|v| v as Vol).collect();
        let Some(vol) = self.pick(&attached) else { return false };
        let io = self.io(vol);
        self.emit(Act::Guest(vol, io));
        if io == Io::Flush {
            let Home::On(node) = self.vols[usize::from(vol)].home else { unreachable!("picked from the attached") };
            self.trouble(node, self.profile.fault * 2);
        }
        true
    }

    /// A call, the trouble it may run into, and what it probably leaves.
    fn call(&mut self, vol: Vol, op: Control) {
        let v = usize::from(vol);
        let node = match (op, self.vols[v].home) {
            (Control::Create { on } | Control::Fork { on, .. } | Control::Attach { on } | Control::Takeover { to: on, .. }, _) => on,
            (_, Home::On(n)) => n,
            _ => self.node(),
        };
        self.emit(Act::Control(vol, op));
        self.trouble(node, self.profile.fault * 2);
        let g = &mut self.vols[v];
        match op {
            Control::Create { on } | Control::Fork { on, .. } => *g = Guess { home: Home::On(on), snapshots: 0, grown: 0 },
            Control::Attach { on } | Control::Takeover { to: on, .. } => g.home = Home::On(on),
            Control::Detach => g.home = Home::Detached,
            Control::Purge => g.home = Home::Absent,
            Control::Snapshot => g.snapshots += 1,
            Control::Promote { base, .. } => self.bases = self.bases.max(base + 1),
            Control::Resize { grow_pages } => g.grown += grow_pages,
            Control::Drain | Control::DeleteSnapshot { .. } => {}
        }
    }

    /// Something a fork of a new volume on `on` could be made from, other than `into`.
    fn source(&mut self, into: Vol, on: NodeId) -> Option<Source> {
        let mut from = Vec::new();
        for (v, g) in self.vols.iter().enumerate().filter(|&(v, _)| v != usize::from(into)) {
            // A live volume is forked where it is held; a snapshot anywhere.
            if g.home == Home::On(on) {
                from.push(Source::Volume(v as Vol));
            }
            if g.home != Home::Absent && g.snapshots > 0 {
                from.push(Source::Snapshot(v as Vol, self.rng.below(usize::from(g.snapshots)) as u8));
            }
        }
        from.extend((0..self.bases).map(Source::Base));
        self.pick(&from)
    }

    /// Make an absent volume: blank, or a fork if the story forks and there is something to fork.
    fn make(&mut self, vol: Vol) {
        let on = self.node();
        let fork = if self.on(4) && self.chance(60) { self.source(vol, on) } else { None };
        self.call(vol, fork.map_or(Control::Create { on }, |from| Control::Fork { on, from }));
    }

    fn control(&mut self) {
        let vol = self.below(self.vols.len()) as Vol;
        let g = self.vols[usize::from(vol)];
        let snap = (g.snapshots > 0).then(|| self.rng.below(usize::from(g.snapshots)) as u8);
        match g.home {
            Home::Absent => self.make(vol),
            Home::Detached => {
                let on = self.node();
                match (self.below(10), snap) {
                    (0, _) if self.on(5) => self.call(vol, Control::Purge),
                    (1, Some(nth)) if self.on(6) => self.call(vol, Control::DeleteSnapshot { nth }),
                    _ => self.call(vol, Control::Attach { on }),
                }
            }
            Home::On(n) => {
                let op = match (self.below(16), snap) {
                    (0, _) if self.on(7) => Control::Detach,
                    (1, _) if self.on(8) => Control::Drain,
                    (2..5, _) if self.on(9) => Control::Snapshot,
                    (5..7, _) if self.on(10) => {
                        let Some(to) = self.other_node(n) else { return };
                        Control::Takeover { to, accept_loss: self.chance(80) }
                    }
                    (7, Some(nth)) if self.on(6) => Control::DeleteSnapshot { nth },
                    (8, Some(nth)) if self.on(11) => Control::Promote { nth, base: self.below(2) as u8 },
                    (9, _) if self.on(12) => Control::Resize { grow_pages: BLOCK_PAGES * (1 + self.below(64)) },
                    (10, _) if self.on(5) => Control::Purge,
                    (11, _) => Control::Attach { on: n },
                    _ => {
                        // Another volume, if one is free to be made.
                        let absent = (0..self.vols.len()).find(|&v| self.vols[v].home == Home::Absent);
                        if let Some(v) = absent {
                            self.make(v as Vol);
                        }
                        return;
                    }
                };
                self.call(vol, op);
            }
        }
    }

    /// Wait for the calls in flight, most of the time.
    fn settle_calls(&mut self) {
        if self.chance(80) {
            self.now = self.free.iter().filter(|(lane, _)| matches!(lane, Lane::Control(_))).map(|(_, &t)| t).max().unwrap_or(0).max(self.now);
        }
    }

    fn write(&mut self, vol: Vol, n: u32) {
        for _ in 0..n {
            let (page, pages) = self.range(vol);
            self.emit(Act::Guest(vol, Io::Write { page, pages, fua: false, fill: Fill::Own }));
            self.now += self.below(5);
        }
    }

    fn read(&mut self, vol: Vol) {
        let (page, pages) = self.range(vol);
        self.emit(Act::Guest(vol, Io::Read { page, pages }));
    }

    /// A scripted run of steps around one seam, on an attached volume.
    fn shape(&mut self, shape: Shape) {
        let attached: Vec<(Vol, NodeId)> = self
            .vols
            .iter()
            .enumerate()
            .filter_map(|(v, g)| if let Home::On(n) = g.home { Some((v as Vol, n)) } else { None })
            .collect();
        let Some((vol, node)) = self.pick(&attached) else { return };
        // A second volume, for the shapes that fork.
        let other = (vol + 1) % self.vols.len() as Vol;
        let nth = self.vols[usize::from(vol)].snapshots;
        match shape {
            Shape::ForkAndCollect => {
                self.write(vol, 3);
                self.call(vol, Control::Snapshot);
                self.settle_calls();
                self.emit(Act::Gc { grace_ms: GRACE_MS });
                if other != vol && self.vols[usize::from(other)].home == Home::Absent {
                    self.call(other, Control::Fork { on: node, from: Source::Snapshot(vol, nth) });
                    self.emit(Act::Gc { grace_ms: GRACE_MS });
                    self.settle_calls();
                    self.call(vol, Control::DeleteSnapshot { nth });
                    self.write(vol, 3);
                    self.emit(Act::Gc { grace_ms: GRACE_MS });
                    self.settle_calls();
                    self.read(other);
                }
            }
            Shape::DeleteWhileForking => {
                if other != vol && self.vols[usize::from(other)].home == Home::Absent {
                    self.write(vol, 3);
                    self.call(vol, Control::Snapshot);
                    self.now = self.free[&Lane::Control(vol)].max(self.now);
                    self.call(other, Control::Fork { on: node, from: Source::Snapshot(vol, nth) });
                    self.now += self.below(100);
                    let gone = if self.chance(70) { Control::DeleteSnapshot { nth } } else { Control::Purge };
                    self.call(vol, gone);
                    self.emit(Act::Gc { grace_ms: GRACE_MS });
                    self.settle_calls();
                    self.read(other);
                }
            }
            Shape::Recreate => {
                for _ in 0..=self.below(2) {
                    self.write(vol, 2);
                    self.call(vol, Control::Purge);
                    self.settle_calls();
                    self.call(vol, Control::Create { on: node });
                    self.settle_calls();
                    self.read(vol);
                }
            }
            Shape::StalledTakeover => {
                let Some(to) = self.other_node(node) else { return };
                self.write(vol, 3);
                if self.chance(50) {
                    self.emit(Act::Guest(vol, Io::Flush));
                }
                let for_ms = 2000 + self.below(60_000);
                self.emit(Act::Chaos(Fault::Stall { node, for_ms }));
                self.now += 1 + self.below(500);
                let accept_loss = self.chance(85);
                self.call(vol, Control::Takeover { to, accept_loss });
                self.settle_calls();
                self.write(vol, 3);
                self.now += for_ms;
                self.read(vol);
                self.emit(Act::Guest(vol, Io::Flush));
            }
            Shape::CrashInFlush => {
                self.write(vol, 4);
                self.emit(Act::Guest(vol, Io::Flush));
                let kind = self.pick(&[Kind::Kill, Kind::PowerLoss]).expect("two kinds");
                if self.profile.faults.contains(&kind) {
                    let fault = self.fault(kind, node);
                    let at = self.now + self.below(10);
                    self.at(at, Act::Chaos(fault));
                    self.now += 3500;
                    self.read(vol);
                }
            }
            Shape::SnapshotRace => {
                self.write(vol, 2);
                self.call(vol, Control::Snapshot);
                self.write(vol, 4);
                self.settle_calls();
                if other != vol && self.vols[usize::from(other)].home == Home::Absent {
                    self.call(other, Control::Fork { on: node, from: Source::Snapshot(vol, nth) });
                    self.settle_calls();
                    self.read(other);
                }
            }
        }
    }
}

fn profile(rng: &mut Rng) -> Profile {
    // Three stories in ten have no fault, three one kind, four several.
    let faults = match rng.below(10) {
        0..3 => vec![],
        3..6 => vec![KINDS[rng.below(KINDS.len())]],
        _ => KINDS.into_iter().filter(|_| rng.below(2) == 0).collect(),
    };
    let shapes = SHAPES.into_iter().filter(|_| rng.below(3) == 0).collect();
    let mut hot = vec![0, BLOCK_PAGES, CHUNK_PAGES - BLOCK_PAGES, CHUNK_PAGES, VOLUME_PAGES - BLOCK_PAGES];
    hot.push(rng.below((VOLUME_PAGES / BLOCK_PAGES) as usize) as u32 * BLOCK_PAGES);
    while hot.len() > 2 + rng.below(3) {
        hot.remove(rng.below(hot.len()));
    }
    Profile {
        faults,
        shapes,
        control: 8 + rng.below(25),
        fault: 2 + rng.below(10),
        gc: if rng.below(10) < 6 { 2 + rng.below(8) } else { 0 },
        // Each act on in two stories of three.
        acts: (0..13).filter(|_| rng.below(3) != 0).fold(0, |m, b| m | 1 << b),
        hot,
    }
}

pub fn plan(seed: u64) -> Plan {
    // Not the stream the schedule draws from the same seed.
    let mut rng = Rng::new(seed ^ 0x706c_616e);
    let nodes = [1, 1, 2, 2, 2, 3][rng.below(6)];
    let vols = 1 + rng.below(4);
    // Short stories are common: they are cheap and shrink well.
    let len = 20 + rng.below(131).min(rng.below(131));
    let profile = profile(&mut rng);
    let absent = Guess { home: Home::Absent, snapshots: 0, grown: 0 };
    let mut g = Gen { rng, profile, nodes, vols: vec![absent; vols], bases: 0, now: 0, free: BTreeMap::new(), steps: Vec::new() };
    g.call(0, Control::Create { on: 0 });
    g.settle_calls();
    while g.steps.len() < len {
        let roll = g.below(100) as usize;
        let p = &g.profile;
        let (control, fault, gc) = (p.control, p.fault, p.gc);
        if roll < control {
            g.control();
            g.settle_calls();
        } else if roll < control + fault {
            let node = g.node();
            g.trouble(node, 100);
        } else if roll < control + fault + gc {
            g.emit(Act::Gc { grace_ms: GRACE_MS });
        } else if roll < control + fault + gc + 6 {
            if let Some(shape) = g.pick(&g.profile.shapes.clone()) {
                g.shape(shape);
            }
        } else if !g.guest() {
            g.control();
            g.settle_calls();
        }
        // Rarely a long quiet, for breakers to close, leases to end and reapers to come.
        g.now += if g.chance(1) { 30_000 + g.below(90_000) } else { g.below(20) };
    }
    g.steps.truncate(150);
    // Half of the stories with a handoff have no tokens, so that some of them take a volume over.
    let handoff = g.steps.iter().any(|s| matches!(s.act, Act::Chaos(Fault::Handoff { .. })));
    let setup = Setup { unfenced: handoff && g.chance(50), ..Setup::default() };
    Plan { seed, nodes, setup, steps: g.steps }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    /// When each step starts if every step takes what the generator expects.
    fn timeline(plan: &Plan) -> Vec<(u32, &Act)> {
        let mut free: BTreeMap<Lane, u32> = BTreeMap::new();
        let mut at: Vec<_> = plan
            .steps
            .iter()
            .map(|s| {
                let free = free.entry(s.act.lane()).or_default();
                let start = *free + s.gap_ms;
                *free = start + takes(&s.act);
                (start, &s.act)
            })
            .collect();
        at.sort_by_key(|&(t, _)| t);
        at
    }

    fn name(act: &Act) -> &'static str {
        match act {
            Act::Guest(_, Io::Write { fua: false, .. }) => "write",
            Act::Guest(_, Io::Write { fua: true, .. }) => "fua write",
            Act::Guest(_, Io::Zero { trim: true, .. }) => "trim",
            Act::Guest(_, Io::Zero { trim: false, .. }) => "write zeroes",
            Act::Guest(_, Io::Read { .. }) => "read",
            Act::Guest(_, Io::Flush) => "flush",
            Act::Control(_, op) => match op {
                Control::Create { .. } => "create",
                Control::Fork { from: Source::Volume(_), .. } => "fork a volume",
                Control::Fork { from: Source::Snapshot(..), .. } => "fork a snapshot",
                Control::Fork { from: Source::Base(_), .. } => "fork a base",
                Control::Attach { .. } => "attach",
                Control::Detach => "detach",
                Control::Drain => "drain",
                Control::Takeover { accept_loss: true, .. } => "takeover accepting loss",
                Control::Takeover { accept_loss: false, .. } => "takeover refusing loss",
                Control::Snapshot => "snapshot",
                Control::DeleteSnapshot { .. } => "delete snapshot",
                Control::Promote { .. } => "promote",
                Control::Resize { .. } => "resize",
                Control::Purge => "purge",
            },
            Act::Stale(..) => "stale holder",
            Act::Gc { .. } => "gc",
            Act::Chaos(f) => match f {
                Fault::Kill { .. } => "kill",
                Fault::PowerLoss { .. } => "power loss",
                Fault::LoseDisk { .. } => "lose disk",
                Fault::Stall { .. } => "stall",
                Fault::Handoff { .. } => "handoff",
                Fault::KillSuccessor { .. } => "killed successor",
                Fault::DiskFull { .. } => "disk full",
                Fault::FailSyncs { .. } => "failed syncs",
                Fault::ClockSkew { .. } => "clock skew",
                Fault::Link { what: LinkFault::Down, .. } => "link down",
                Fault::Link { what: LinkFault::Errors { .. }, .. } => "link errors",
                Fault::Link { what: LinkFault::LostReplies { .. }, .. } => "lost replies",
                Fault::Link { what: LinkFault::Slow { .. }, .. } => "slow link",
                Fault::Link { what: LinkFault::Damaged { .. }, .. } => "damaged replies",
                Fault::Stop { .. } => "stop",
                Fault::FailReads { .. } => "failed reads",
                Fault::FlipBits { .. } => "flipped bits",
            },
        }
    }

    /// The interesting pairs a plan holds.
    fn pairs(plan: &Plan) -> BTreeSet<&'static str> {
        let at = timeline(plan);
        let mut found = BTreeSet::new();
        for (i, &(t, a)) in at.iter().enumerate() {
            let soon = at[i + 1..].iter().take_while(|&&(u, _)| u <= t + 100).map(|&(_, b)| b);
            for b in soon {
                match (a, b) {
                    (Act::Control(_, Control::Attach { .. } | Control::Takeover { .. }), Act::Chaos(Fault::Kill { .. })) => found.insert("kill during an attach"),
                    (Act::Guest(_, Io::Flush), Act::Chaos(Fault::Kill { .. } | Fault::PowerLoss { .. })) => found.insert("crash during a flush"),
                    (Act::Control(v, Control::Snapshot), Act::Guest(w, Io::Write { .. })) if v == w => found.insert("write racing a snapshot"),
                    (Act::Control(_, Control::Fork { from: Source::Snapshot(s, n), .. }), Act::Control(v, Control::DeleteSnapshot { nth })) if v == s && nth == n => {
                        found.insert("snapshot deleted while forked")
                    }
                    _ => false,
                };
            }
            let later = at[i + 1..].iter().map(|&(u, b)| (u, b));
            match a {
                Act::Chaos(Fault::Stall { for_ms, .. }) => {
                    if later.take_while(|&(u, _)| u < t + for_ms).any(|(_, b)| matches!(b, Act::Control(_, Control::Takeover { .. }))) {
                        found.insert("takeover while stalled");
                    }
                }
                Act::Control(v, Control::Purge) => {
                    if { later }.any(|(_, b)| matches!(b, Act::Control(w, Control::Create { .. }) if w == v)) {
                        found.insert("purge then create");
                    }
                }
                Act::Control(v, Control::Snapshot) => {
                    let mut rest = later.map(|(_, b)| b).skip_while(|b| !matches!(b, Act::Gc { .. }));
                    if rest.any(|b| matches!(b, Act::Control(_, Control::Fork { from: Source::Snapshot(s, _), .. }) if s == v)) {
                        found.insert("gc between a snapshot and its fork");
                    }
                }
                _ => {}
            }
        }
        found
    }

    #[test]
    fn every_act_and_every_pair_is_reached() {
        let mut seen: BTreeMap<&str, u32> = BTreeMap::new();
        for seed in 0..2000 {
            let p = plan(seed);
            for s in &p.steps {
                *seen.entry(name(&s.act)).or_default() += 1;
            }
            for pair in pairs(&p) {
                *seen.entry(pair).or_default() += 1;
            }
        }
        println!("{seen:#?}");
        let acts = [
            "write", "fua write", "trim", "write zeroes", "read", "flush", "create", "fork a volume", "fork a snapshot", "fork a base", "attach",
            "detach", "drain", "takeover accepting loss", "takeover refusing loss", "snapshot", "delete snapshot", "promote", "resize", "purge", "gc",
            "kill", "power loss", "lose disk", "stall", "handoff", "disk full", "failed syncs", "clock skew", "link down", "link errors",
            "lost replies", "slow link",
        ];
        let pairs = [
            "kill during an attach", "crash during a flush", "write racing a snapshot", "snapshot deleted while forked", "takeover while stalled",
            "purge then create", "gc between a snapshot and its fork",
        ];
        for want in acts.iter().chain(&pairs) {
            assert!(seen.get(want).is_some_and(|&n| n >= 20), "{want}: {:?} in 2000 seeds", seen.get(want));
        }
    }

    #[test]
    fn a_seed_is_one_plan_and_its_steps_stand_alone() {
        let mut lengths = Vec::new();
        for seed in 0..500 {
            let p = plan(seed);
            assert_eq!(p, plan(seed));
            assert!((1..=3).contains(&p.nodes) && (20..=150).contains(&p.steps.len()), "{seed}: {} nodes, {} steps", p.nodes, p.steps.len());
            let ids: BTreeSet<_> = p.steps.iter().map(|s| s.id).collect();
            assert_eq!(ids.len(), p.steps.len());
            for s in &p.steps {
                // What must hold of a step whatever other steps are removed: nothing in it names another step, and its own values are in range.
                match &s.act {
                    Act::Guest(v, Io::Write { page, pages, .. } | Io::Zero { page, pages, .. } | Io::Read { page, pages }) => {
                        assert!(*v < 4 && *pages > 0 && *pages <= 3 * BLOCK_PAGES, "{seed}: {s:?}");
                        assert!(page + pages <= VOLUME_PAGES + 150 * 64 * BLOCK_PAGES, "{seed}: {s:?}");
                    }
                    Act::Control(v, Control::Create { on } | Control::Fork { on, .. } | Control::Attach { on } | Control::Takeover { to: on, .. }) => {
                        assert!(*v < 4 && *on < p.nodes, "{seed}: {s:?}");
                    }
                    Act::Chaos(Fault::Link { node, .. }) => assert!(*node <= p.nodes),
                    Act::Chaos(
                        Fault::Kill { node, .. }
                        | Fault::PowerLoss { node, .. }
                        | Fault::LoseDisk { node, .. }
                        | Fault::Stall { node, .. }
                        | Fault::Handoff { node }
                        | Fault::KillSuccessor { node }
                        | Fault::DiskFull { node, .. }
                        | Fault::FailSyncs { node, .. }
                        | Fault::FailReads { node, .. }
                        | Fault::FlipBits { node, .. }
                        | Fault::Stop { node }
                        | Fault::ClockSkew { node, .. },
                    ) => assert!(*node < p.nodes),
                    _ => {}
                }
            }
            lengths.push(p.steps.len());
        }
        lengths.sort_unstable();
        assert!(lengths[lengths.len() / 2] < 80, "short stories are common: median {}", lengths[lengths.len() / 2]);
    }
}
