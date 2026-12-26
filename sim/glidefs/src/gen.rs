//! A plan from a seed, made to reach rare states often. Uniform choice does not: it makes long, dull stories.
//!
//! Each seed first draws a **profile** (swarm testing, Groce et al., ISSTA 2012: each story switches a random subset of acts and faults on, and
//! draws its rates), then the steps. Few volumes and nodes, most I/O on a handful of blocks, faults placed while a call is in flight, and
//! scripted shapes at the seams that have had bugs: a short run of steps each, on a volume the story already has.
//!
//! The generator keeps its own guess of where each volume is, so most steps find their target. Nothing relies on the guess: a wrong one is a step
//! the world skips.
mod bless;
mod reach;

pub use reach::{needs, reach, unbuilt};

use crate::plan::{
    Act, Control, Fault, Fill, GuestPath, Heads, Io, Lane, LinkFault, NodeId, Plan, Setup, Source, Stale, Step, StepId, Store, VOLUME_PAGES, Vol, When,
};
use simos::Rng;
use std::collections::BTreeMap;

/// The longest grace drawn: far past every request a node makes, so nothing young is taken.
const GRACE_MS: u32 = 600_000;
/// A head left `Creating` is reaped this long after a collector run first saw it (`gc_liveness::CREATING_REAP_MS`), and a minute more.
const CREATING_REAP_MS: u32 = 900_000 + 300_000 + 60_000;
const BLOCK_PAGES: u32 = 32;
const CHUNK_PAGES: u32 = 32 * 1024;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Home {
    Absent,
    On(NodeId),
    Detached,
    /// A create was cut off and the story never asks again, so what it left stays for the collector.
    Abandoned,
}

#[derive(Clone, Copy)]
struct Guess {
    home: Home,
    snapshots: u8,
    grown: u32,
    /// Who held it before a takeover and has not been given it back: it may not know.
    replaced: Option<NodeId>,
}

/// A write of `Own`, which a later write may repeat. `garbage`: every page of it was written over since, or its volume purged.
#[derive(Clone, Copy)]
struct Written {
    step: StepId,
    vol: Vol,
    page: u32,
    pages: u32,
    garbage: bool,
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
    FailReads,
    FlipBits,
    ClockSkew,
    Link,
}

const KINDS: [Kind; 12] = [
    Kind::Kill,
    Kind::PowerLoss,
    Kind::LoseDisk,
    Kind::Stall,
    Kind::Handoff,
    Kind::Stop,
    Kind::DiskFull,
    Kind::FailSyncs,
    Kind::FailReads,
    Kind::FlipBits,
    Kind::ClockSkew,
    Kind::Link,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Shape {
    ForkAndCollect,
    DeleteWhileForking,
    Recreate,
    StalledTakeover,
    CrashInFlush,
    SnapshotRace,
    AttachBack,
    FailedSync,
    EqualBytes,
    PurgeInPass,
    HandoffInWrites,
    CreateCut,
    PromoteAndPurge,
    Parts,
    NarrowUpload,
    CutAfterCheckpoint,
    AttachInUpload,
    ManyUpload,
    WriteInCut,
    RacedAttach,
    ForkAgain,
    CutInRotation,
    ForkInSweep,
    BlessInSweep,
    TrimRewrite,
    TrimWhole,
    TrimCompact,
    TrimUpload,
    TrimCrash,
    TrimCopies,
    TrimFault,
    TrimRace,
    TrimCold,
    TrimHandoff,
}

/// The shapes about deleted blocks, which a story whose guest deletes plays more often than the rest.
const TRIM_SHAPES: [Shape; 10] = [
    Shape::TrimRewrite,
    Shape::TrimWhole,
    Shape::TrimCompact,
    Shape::TrimUpload,
    Shape::TrimCrash,
    Shape::TrimCopies,
    Shape::TrimFault,
    Shape::TrimRace,
    Shape::TrimCold,
    Shape::TrimHandoff,
];

const SHAPES: [Shape; 34] = [
    Shape::ForkAndCollect,
    Shape::DeleteWhileForking,
    Shape::Recreate,
    Shape::StalledTakeover,
    Shape::CrashInFlush,
    Shape::SnapshotRace,
    Shape::AttachBack,
    Shape::FailedSync,
    Shape::EqualBytes,
    Shape::PurgeInPass,
    Shape::HandoffInWrites,
    Shape::CreateCut,
    Shape::PromoteAndPurge,
    Shape::Parts,
    Shape::NarrowUpload,
    Shape::CutAfterCheckpoint,
    Shape::AttachInUpload,
    Shape::ManyUpload,
    Shape::WriteInCut,
    Shape::RacedAttach,
    Shape::ForkAgain,
    Shape::CutInRotation,
    Shape::ForkInSweep,
    Shape::BlessInSweep,
    Shape::TrimRewrite,
    Shape::TrimWhole,
    Shape::TrimCompact,
    Shape::TrimUpload,
    Shape::TrimCrash,
    Shape::TrimCopies,
    Shape::TrimFault,
    Shape::TrimRace,
    Shape::TrimCold,
    Shape::TrimHandoff,
];

/// What one story switches on.
struct Profile {
    faults: Vec<Kind>,
    shapes: Vec<Shape>,
    /// Out of 100, per beat.
    control: usize,
    fault: usize,
    gc: usize,
    /// Out of 100, per beat, beside the rest ([`bless`]).
    bless: usize,
    /// Which of the optional guest and control acts happen at all, one bit each.
    acts: u64,
    /// The first pages of the blocks most I/O goes to.
    hot: Vec<u32>,
}

struct Gen {
    rng: Rng,
    profile: Profile,
    setup: Setup,
    nodes: NodeId,
    vols: Vec<Guess>,
    bases: u8,
    /// Where the story has got to, and when each lane is free, in virtual milliseconds.
    now: u32,
    free: BTreeMap<Lane, u32>,
    steps: Vec<Step>,
    written: Vec<Written>,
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
        Act::Bless { .. } | Act::AbandonBless { .. } => 200,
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
    fn at(&mut self, at: u32, act: Act) -> StepId {
        let free = self.free.entry(act.lane()).or_default();
        let gap_ms = at.saturating_sub(*free);
        *free = at.max(*free) + takes(&act);
        let id = self.steps.len() as u32 + 1;
        self.remember(id, &act);
        self.steps.push(Step { id, gap_ms, act, when: None });
        id
    }

    /// Add `act` to start `gap_ms` after `when`, whatever the lanes have drifted by then. The guess of when that is stays a guess: what follows and
    /// has to come after it names it in turn.
    fn upon(&mut self, when: When, gap_ms: u32, act: Act) -> StepId {
        self.now += gap_ms;
        let id = self.emit(act);
        let step = self.steps.last_mut().expect("the step just added");
        (step.when, step.gap_ms) = (Some(when), gap_ms);
        id
    }

    /// [`Self::upon`] for a caller's order that nothing else troubles.
    fn order(&mut self, when: When, gap_ms: u32, vol: Vol, op: Control) -> StepId {
        let id = self.upon(when, gap_ms, Act::Control(vol, op));
        self.guess(vol, op);
        id
    }

    fn last(&self) -> When {
        When::Ended(self.steps.last().map_or(0, |s| s.id))
    }

    fn emit(&mut self, act: Act) -> StepId {
        self.at(self.now, act)
    }

    /// Note what a later write may repeat, and which of those writes are garbage by now.
    fn remember(&mut self, step: StepId, act: &Act) {
        let (vol, page, pages) = match *act {
            Act::Guest(v, Io::Write { page, pages, .. }) => (v, page, pages),
            Act::Guest(v, Io::Zero { page, pages, trim, cut, .. }) => {
                let gone = crate::plan::zeroed(page, pages, trim, cut);
                (v, gone.start, gone.len() as u32)
            }
            Act::Control(v, Control::Purge) => (v, 0, u32::MAX),
            _ => return,
        };
        for w in &mut self.written {
            w.garbage |= w.vol == vol && page <= w.page && w.page - page < pages && w.page + w.pages - page <= pages;
        }
        if matches!(act, Act::Guest(_, Io::Write { fill: Fill::Own, .. })) {
            self.written.push(Written { step, vol, page, pages, garbage: false });
        }
    }

    fn fault(&mut self, kind: Kind, node: NodeId) -> Fault {
        let down_ms = 10 + self.below(3000);
        // Short enough to be a hiccup, or long enough that others give up on the node.
        let stall_ms = if self.chance(50) { 10 + self.below(1000) } else { 20_000 + self.below(70_000) };
        match kind {
            Kind::Kill => Fault::Kill { node, down_ms },
            Kind::PowerLoss => Fault::PowerLoss { node, down_ms },
            Kind::LoseDisk => Fault::LoseDisk { node, down_ms, keeps_holder: self.below(2) == 0 },
            Kind::Stall => Fault::Stall { node, for_ms: stall_ms },
            Kind::Handoff => Fault::Handoff { node },
            Kind::Stop => Fault::Stop { node },
            Kind::FailReads => Fault::FailReads { node, n: 1 + self.below(3) as u8 },
            Kind::FlipBits => Fault::FlipBits { node, n: 1 + self.below(4) as u8 },
            Kind::DiskFull => Fault::DiskFull { node, for_ms: 100 + self.below(5000) },
            Kind::FailSyncs => Fault::FailSyncs { node, n: 1 + self.below(3) as u8 },
            Kind::ClockSkew => {
                let ms = 100 + self.below(600_000) as i32;
                Fault::ClockSkew { node, ms: if self.chance(50) { ms } else { -ms } }
            }
            Kind::Link => {
                // One past the nodes is the collector's link.
                let node = if self.chance(15) { self.nodes } else { node };
                let store = [Store::Both, Store::Both, Store::Objects, Store::Heads][self.rng.below(4)];
                // With S3 heads both are keys of one bucket, which can fail request by request and cannot be down or slow for one of them.
                let by_request = store != Store::Both && self.setup.heads == Heads::S3;
                // One line carries both, so it is never narrow for one of them.
                let what = match self.below(if by_request { 3 } else if store == Store::Both { 6 } else { 5 }) {
                    0 => LinkFault::Errors { one_in: 2 + self.below(8) as u8 },
                    1 => LinkFault::LostReplies { one_in: 2 + self.below(8) as u8 },
                    2 => LinkFault::Damaged { one_in: 2 + self.below(8) as u8 },
                    3 => LinkFault::Down,
                    5 => self.narrow(),
                    _ => LinkFault::Slow { ms: if self.chance(20) { 12_000 } else { 50 + self.below(3000) } },
                };
                Fault::Link { node, store, what, for_ms: 100 + self.below(40_000) }
            }
        }
    }

    /// From the slowest link GlideFS promises to work on, with some room for the time each request takes, to a fair home uplink.
    fn narrow(&mut self) -> LinkFault {
        LinkFault::Narrow { kib_s: 1_280 + self.below(4_864) }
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
            12..24 if self.on(1) => self.trim_io(vol),
            24..29 if self.on(2) => Io::Zero { page, pages, trim: false, fua: self.on(3) && self.chance(10), cut: [0, 0] },
            29..55 => Io::Read { page, pages },
            _ => {
                let fua = self.on(3) && self.chance(10);
                self.write_io(vol, page, pages, fua)
            }
        }
    }

    /// A discard as guests send them: whole blocks mostly, and the awkward ones: with partial edges, inside one block, across the chunk edge,
    /// a whole chunk, the whole volume, and at 512-byte offsets.
    fn trim_io(&mut self, vol: Vol) -> Io {
        let end = VOLUME_PAGES + self.vols[usize::from(vol)].grown;
        let block = self.pick(&self.profile.hot.clone()).expect("a hot block");
        let (page, pages) = match self.below(32) {
            0..10 => (block, BLOCK_PAGES * (1 + self.below(3))),
            10..15 => (block.saturating_sub(1 + self.below(31)), BLOCK_PAGES + 2 + self.below(2 * BLOCK_PAGES as usize)),
            15..18 => (block + self.below(16), 1 + self.below(16)),
            18..21 => (CHUNK_PAGES - BLOCK_PAGES * (1 + self.below(2)), BLOCK_PAGES * (2 + self.below(3))),
            21 => (self.below(2) * CHUNK_PAGES, CHUNK_PAGES),
            22 if self.chance(30) => (0, end),
            23..27 => (block, BLOCK_PAGES),
            _ => self.range(vol),
        };
        let page = page.min(end - 1);
        let pages = pages.min(end - page);
        let cut = if pages >= 4 && self.chance(12) { [512 * self.below(8) as u16, 512 * self.below(8) as u16] } else { [0, 0] };
        Io::Zero { page, pages, trim: true, fua: self.on(3) && self.chance(10), cut }
    }

    /// A discard of exactly these pages.
    fn trim(&mut self, vol: Vol, page: u32, pages: u32) -> StepId {
        self.emit(Act::Guest(vol, Io::Zero { page, pages, trim: true, fua: false, cut: [0, 0] }))
    }

    /// Read these pages, and a page on each side of them.
    fn read_around(&mut self, vol: Vol, page: u32, pages: u32) {
        let from = page.saturating_sub(1);
        self.emit(Act::Guest(vol, Io::Read { page: from, pages: (page + pages + 1 - from).min(VOLUME_PAGES - from) }));
    }

    /// The first pages of `n` blocks in a row that hold a hot block, inside one chunk.
    fn region(&mut self, n: u32) -> u32 {
        let block = self.pick(&self.profile.hot.clone()).expect("a hot block");
        let chunk = block / CHUNK_PAGES;
        block.min((chunk + 1) * CHUNK_PAGES - n * BLOCK_PAGES)
    }

    /// A write, sometimes of bytes that do not compress or of bytes stored before. A repeat goes to the pages the first write went to.
    fn write_io(&mut self, vol: Vol, page: u32, pages: u32, fua: bool) -> Io {
        if self.on(14) && self.chance(20) {
            let end = VOLUME_PAGES + self.vols[usize::from(vol)].grown;
            let fits: Vec<Written> = self.written.iter().copied().filter(|w| w.page + w.pages <= end).collect();
            let garbage: Vec<Written> = fits.iter().copied().filter(|w| w.garbage).collect();
            let from = if !garbage.is_empty() && self.chance(70) { &garbage } else { &fits };
            if let Some(w) = self.pick(from) {
                return Io::Write { page: w.page, pages: w.pages, fua, fill: Fill::Like(w.step) };
            }
        }
        let fill = if self.on(13) && self.chance(15) { Fill::Noise } else { Fill::Own };
        Io::Write { page, pages, fua, fill }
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
        // instd purges a volume only once it is detached: asked of an attached one, the step does nothing.
        if matches!((op, self.vols[v].home), (Control::Purge, Home::On(_))) {
            self.call(vol, Control::Detach);
        }
        let node = match (op, self.vols[v].home) {
            (Control::Create { on } | Control::Fork { on, .. } | Control::Attach { on } | Control::Takeover { to: on, .. }, _) => on,
            (_, Home::On(n)) => n,
            _ => self.node(),
        };
        let replaces = match (op, self.vols[v].home) {
            (Control::Takeover { to, .. }, Home::On(n)) if n != to => Some(n),
            _ => None,
        };
        // The network keeps one of the requests this makes, instd dies before it has finished, or one of an earlier call's arrives again.
        if self.on(17) && self.chance(10) {
            let nth = self.below(3) as u8;
            self.emit(Act::Control(vol, Control::Hold { nth }));
        }
        self.emit(Act::Control(vol, op));
        self.trouble(node, self.profile.fault * 2);
        if self.on(19) && self.chance(5) {
            self.emit(Act::Control(vol, Control::GiveUp));
        }
        if self.on(18) && self.chance(10) {
            self.deliver(vol);
        }
        if replaces.is_some() {
            self.vols[v].replaced = replaces;
            if self.on(15) && self.chance(60) {
                self.stale_burst(vol);
            }
        }
        self.guess(vol, op);
    }

    /// What `op` makes of the volume, if all goes well.
    fn guess(&mut self, vol: Vol, op: Control) {
        let g = &mut self.vols[usize::from(vol)];
        match op {
            Control::Create { on } | Control::Fork { on, .. } => *g = Guess { home: Home::On(on), snapshots: 0, grown: 0, replaced: None },
            Control::Attach { on } | Control::Takeover { to: on, .. } => {
                g.home = Home::On(on);
                g.replaced = g.replaced.filter(|&former| former != on);
            }
            Control::Detach => g.home = Home::Detached,
            Control::Purge => (g.home, g.replaced) = (Home::Absent, None),
            Control::Snapshot => g.snapshots += 1,
            Control::Promote { base, .. } => self.bases = self.bases.max(base + 1),
            Control::Resize { grow_pages } => g.grown += grow_pages,
            Control::Drain
            | Control::DeleteSnapshot { .. }
            | Control::RollbackLate
            | Control::GiveUp
            | Control::Hold { .. }
            | Control::Deliver { .. } => {}
        }
    }

    fn deliver(&mut self, vol: Vol) {
        let back = self.below(8) as u8;
        let with_next = self.below(2) == 0;
        self.emit(Act::Control(vol, Control::Deliver { back, with_next }));
    }

    /// What the replaced holder's guest and instd do, several at once, while the new holder is at work.
    fn stale_burst(&mut self, vol: Vol) {
        let mut at = self.now + self.below(30);
        for _ in 0..1 + self.below(5) {
            let op = match self.below(10) {
                0..5 => Stale::Io(self.io(vol)),
                5..7 => Stale::Io(Io::Flush),
                7 => Stale::Drain,
                8 => Stale::Snapshot,
                _ => Stale::Detach,
            };
            self.at(at, Act::Stale(vol, op));
            at += self.below(100);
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
        // What the network kept, or an answered request once more, after whatever the volume has done since.
        if self.on(18) && self.chance(8) {
            return self.deliver(vol);
        }
        match g.home {
            Home::Abandoned => {}
            Home::Absent => self.make(vol),
            Home::Detached => {
                let on = self.node();
                match (self.below(10), snap) {
                    (0, _) if self.on(5) => self.call(vol, Control::Purge),
                    (1, Some(nth)) if self.on(6) => self.call(vol, Control::DeleteSnapshot { nth }),
                    // The detach again: it does something only if the last one failed.
                    (2, _) if self.on(20) => self.call(vol, Control::Detach),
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

    /// `n` writes on the volume's usual ranges; returns them.
    fn write(&mut self, vol: Vol, n: u32) -> Vec<(u32, u32)> {
        (0..n)
            .map(|_| {
                let (page, pages) = self.range(vol);
                self.put(vol, page, pages);
                self.now += self.below(5);
                (page, pages)
            })
            .collect()
    }

    /// `n` writes of 3 MiB each that do not compress, one after another from the volume's start; how many pages one has.
    fn fill(&mut self, vol: Vol, n: u32) -> u32 {
        let pages = 24 * BLOCK_PAGES;
        for i in 0..n {
            self.emit(Act::Guest(vol, Io::Write { page: i * pages, pages, fua: false, fill: Fill::Noise }));
        }
        pages
    }

    fn put(&mut self, vol: Vol, page: u32, pages: u32) -> StepId {
        self.emit(Act::Guest(vol, Io::Write { page, pages, fua: false, fill: Fill::Own }))
    }

    fn flush(&mut self, vol: Vol) {
        self.emit(Act::Guest(vol, Io::Flush));
    }

    fn read(&mut self, vol: Vol) {
        let (page, pages) = self.range(vol);
        self.emit(Act::Guest(vol, Io::Read { page, pages }));
    }

    fn read_back(&mut self, vol: Vol, ranges: &[(u32, u32)]) {
        for &(page, pages) in ranges {
            self.emit(Act::Guest(vol, Io::Read { page, pages }));
        }
    }

    /// Go on once the volume's calls have had time to be answered, on a world that is slow.
    fn after(&mut self, vol: Vol) {
        self.now = self.free.get(&Lane::Control(vol)).map_or(self.now, |&free| (free + 1000).max(self.now));
    }

    /// From nothing to what the longest story waits, often nothing: a pack goes in the run after the one that found it dead, once it is that old.
    fn grace(&mut self) -> u32 {
        match self.below(10) {
            0..4 => 0,
            4..6 => 1 + self.below(1000),
            6..8 => 1000 + self.below(60_000),
            _ => GRACE_MS,
        }
    }

    /// A collector run at `at`, sometimes killed on its way.
    fn gc_at(&mut self, at: u32, grace_ms: u32) {
        self.at(at, Act::Gc { grace_ms });
        if self.on(16) && self.chance(10) {
            let start = self.free[&Lane::Gc] - takes(&Act::Gc { grace_ms });
            let (node, down_ms) = (self.nodes, 10 + self.below(3000));
            let at = start + self.below(200);
            self.at(at, Act::Chaos(Fault::Kill { node, down_ms }));
        }
    }

    /// One run, or more often two of one grace close together.
    fn collect(&mut self) {
        let grace = self.grace();
        self.gc_at(self.now, grace);
        if self.chance(60) {
            let at = self.now + grace + self.below(500);
            self.gc_at(at, grace);
        }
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
                self.collect();
                if other != vol && self.vols[usize::from(other)].home == Home::Absent {
                    self.call(other, Control::Fork { on: node, from: Source::Snapshot(vol, nth) });
                    self.collect();
                    self.settle_calls();
                    self.call(vol, Control::DeleteSnapshot { nth });
                    self.write(vol, 3);
                    self.collect();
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
                    self.collect();
                    self.settle_calls();
                    self.read(other);
                }
            }
            Shape::Recreate => {
                for _ in 0..=self.below(2) {
                    self.write(vol, 2);
                    // The machine dies just after the purge is answered: the files must stay gone. Mostly nobody makes the volume again, which would
                    // hide it.
                    if self.profile.faults.contains(&Kind::PowerLoss) && self.chance(40) {
                        self.settle_calls();
                        // A store that is out for as long as the detach is tried leaves the files with blocks nobody published: what a restart
                        // takes up again. Files that owe nothing are only forgotten.
                        let purge = if self.chance(75) {
                            let flush = self.emit(Act::Guest(vol, Io::Flush));
                            let store = if self.chance(50) { Store::Heads } else { Store::Both };
                            let for_ms = 31_000;
                            let link = self.upon(When::Began(flush), 0, Act::Chaos(Fault::Link { node, store, what: LinkFault::Down, for_ms }));
                            self.order(When::Began(link), 1, vol, Control::Detach);
                            let gap = for_ms + 1 + self.below(500);
                            self.order(When::Began(link), gap, vol, Control::Purge)
                        } else {
                            self.call(vol, Control::Detach);
                            self.order(self.last(), 0, vol, Control::Purge)
                        };
                        let (gap, down_ms) = (self.below(200), 10 + self.below(3000));
                        self.upon(When::Ended(purge), gap, Act::Chaos(Fault::PowerLoss { node, down_ms }));
                        self.now += down_ms + 3000;
                        if self.chance(80) {
                            return;
                        }
                    } else {
                        self.call(vol, Control::Purge);
                    }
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
            // The holder is replaced and goes on, the new one writes, and the volume comes back to the first (`router.rs`, the resident attach).
            Shape::AttachBack => {
                let Some(to) = self.other_node(node) else { return };
                let mut ranges = self.write(vol, 2);
                if self.chance(50) {
                    self.flush(vol);
                }
                self.call(vol, Control::Takeover { to, accept_loss: true });
                self.after(vol);
                ranges.extend(self.write(vol, 2));
                self.flush(vol);
                self.call(vol, Control::Detach);
                self.after(vol);
                self.call(vol, Control::Attach { on: node });
                self.after(vol);
                self.read_back(vol, &ranges);
            }
            // A sync fails once, under the guest's flush or a background one; the guest flushes again and the machine dies.
            Shape::FailedSync => {
                let ranges = self.write(vol, 2);
                self.emit(Act::Chaos(Fault::FailSyncs { node, n: 1 }));
                if self.chance(50) {
                    // Past the next checkpoint, or past a flush threshold.
                    self.write(vol, 2);
                    self.now += 5000 + self.below(3000);
                }
                self.flush(vol);
                self.now += 100;
                self.flush(vol);
                self.now += 500;
                let down_ms = 10 + self.below(500);
                self.emit(Act::Chaos(Fault::PowerLoss { node, down_ms }));
                self.now += down_ms + 3000;
                self.read_back(vol, &ranges);
            }
            // The first copy of some bytes becomes garbage, and they are written again while the collector deletes it.
            Shape::EqualBytes => {
                let page = self.pick(&self.profile.hot.clone()).expect("a hot block");
                let first = self.put(vol, page, BLOCK_PAGES);
                self.call(vol, Control::Drain);
                self.after(vol);
                self.put(vol, page, BLOCK_PAGES);
                self.call(vol, Control::Drain);
                self.after(vol);
                self.gc_at(self.now, 0);
                self.now += 1000;
                self.gc_at(self.now, 0);
                self.now += self.below(200);
                self.emit(Act::Guest(vol, Io::Write { page, pages: BLOCK_PAGES, fua: false, fill: Fill::Like(first) }));
                self.call(vol, Control::Drain);
                self.after(vol);
                self.collect();
                self.emit(Act::Guest(vol, Io::Read { page, pages: BLOCK_PAGES }));
            }
            // A volume with garbage is purged while a run looks at it.
            Shape::PurgeInPass => {
                for _ in 0..2 {
                    self.write(vol, 2);
                    self.call(vol, Control::Drain);
                    self.after(vol);
                }
                self.gc_at(self.now, 0);
                self.order(self.last(), 0, vol, Control::Detach);
                let pass = self.upon(self.last(), 0, Act::Gc { grace_ms: 0 });
                let when = When::Asked { step: pass, by: self.nodes, nth: 1 + self.below(25) };
                self.order(when, 0, vol, Control::Purge);
                self.after(vol);
                self.collect();
            }
            Shape::HandoffInWrites => {
                let mut ranges = self.write(vol, 8);
                let at = self.now.saturating_sub(self.below(20));
                self.at(at, Act::Chaos(Fault::Handoff { node }));
                ranges.extend(self.write(vol, 4));
                self.flush(vol);
                self.now += 3000;
                self.read_back(vol, &ranges);
            }
            // A create dies half way and nobody asks again; the collector sees what it left, and much later sees it again. Only a fork of a volume
            // or a snapshot has a head that is `Creating` in the store, between its two requests.
            Shape::CreateCut => {
                if other == vol || self.vols[usize::from(other)].home != Home::Absent {
                    return;
                }
                self.after(vol);
                let op = if self.chance(80) { Control::Fork { on: node, from: Source::Volume(vol) } } else { Control::Create { on: node } };
                self.emit(Act::Control(other, op));
                self.vols[usize::from(other)].home = Home::Abandoned;
                let (at, down_ms) = (self.now + self.below(400), 10 + self.below(1000));
                self.at(at, Act::Chaos(Fault::Kill { node, down_ms }));
                self.emit(Act::Control(other, Control::GiveUp));
                self.now += 5000;
                self.gc_at(self.now, 0);
                let later = self.now + CREATING_REAP_MS;
                self.gc_at(later, 0);
                self.gc_at(later, 0);
            }
            // A base outlives the volume it was made from.
            Shape::PromoteAndPurge => {
                let ranges = self.write(vol, 3);
                self.call(vol, Control::Snapshot);
                self.after(vol);
                let base = self.below(2) as u8;
                self.call(vol, Control::Promote { nth, base });
                self.after(vol);
                self.call(vol, Control::Detach);
                self.after(vol);
                self.call(vol, Control::Purge);
                self.after(vol);
                self.gc_at(self.now, 0);
                self.now += 1000;
                self.gc_at(self.now, 0);
                self.now += 1000;
                if other != vol && self.vols[usize::from(other)].home == Home::Absent {
                    self.call(other, Control::Fork { on: node, from: Source::Base(base) });
                    self.after(other);
                    self.read_back(other, &ranges);
                }
            }
            // More than 5 MiB that does not compress, in one chunk and drained at once: the pack goes up in parts. Only a story that does not flush
            // early keeps that much together.
            Shape::Parts => {
                if self.setup.flush_blocks.is_some() {
                    return;
                }
                for n in 0..16 {
                    let pages = 3 * BLOCK_PAGES;
                    self.emit(Act::Guest(vol, Io::Write { page: n * pages, pages, fua: false, fill: Fill::Noise }));
                }
                self.call(vol, Control::Drain);
            }
            // 36 to 60 MiB that does not compress, cut and moved over a link where its parts, sent together, take longer than any one would alone:
            // late, and never an error. Big, so only in stories that do not flush early.
            Shape::NarrowUpload => {
                if self.setup.flush_blocks.is_some() {
                    return;
                }
                let what = LinkFault::Narrow { kib_s: 1_280 + self.below(1_024) };
                self.emit(Act::Chaos(Fault::Link { node, store: Store::Both, what, for_ms: 300_000 }));
                let n = 12 + self.below(9);
                let pages = self.fill(vol, n);
                self.now += 100;
                self.call(vol, Control::Snapshot);
                self.after(vol);
                self.read_back(vol, &[(0, pages)]);
            }
            // The background flush has a minute of upload before it on a narrow link when instd, started again, attaches the volume it already
            // holds. An attach sends almost nothing and so waits for nothing. The first few writes are small, so that the flush they start is
            // done soon and the next one takes all the rest.
            Shape::AttachInUpload => {
                if self.setup.flush_blocks.is_none() {
                    return;
                }
                let what = LinkFault::Narrow { kib_s: 1_280 + self.below(512) };
                self.emit(Act::Chaos(Fault::Link { node, store: Store::Both, what, for_ms: 300_000 }));
                let n = 24 + self.below(9);
                let pages = self.fill(vol, n);
                self.now += 2_000 + self.below(8_000);
                self.call(vol, Control::Attach { on: node });
                self.after(vol);
                self.read_back(vol, &[(0, pages)]);
            }
            // Every volume of the node uploads at once over one narrow link: each gets a part of it, and none an error.
            Shape::ManyUpload => {
                if self.setup.flush_blocks.is_some() {
                    return;
                }
                for v in 0..self.vols.len() {
                    if self.vols[v].home == Home::Absent {
                        self.call(v as Vol, Control::Create { on: node });
                    }
                }
                self.now += 1_500;
                let here: Vec<Vol> = (0..self.vols.len()).filter(|&v| self.vols[v].home == Home::On(node)).map(|v| v as Vol).collect();
                let what = LinkFault::Narrow { kib_s: 1_280 + self.below(1_024) };
                self.emit(Act::Chaos(Fault::Link { node, store: Store::Both, what, for_ms: 300_000 }));
                let each = 32 / here.len() as u32;
                for &v in &here {
                    let n = each + self.below(4);
                    self.fill(v, n);
                }
                self.now += 100;
                for &v in &here {
                    let op = if self.chance(50) { Control::Snapshot } else { Control::Drain };
                    self.call(v, op);
                }
                for &v in &here {
                    self.after(v);
                    self.read_back(v, &[(0, 24 * BLOCK_PAGES)]);
                }
            }
            // The guest goes on writing one block while snapshots are cut: a write lands after a flush took the block's checksums and before it took
            // its bytes. The flush leaves such a block for its next pass, and the snapshot has to wait for that one.
            Shape::WriteInCut => {
                self.after(vol);
                for _ in 0..3 {
                    let page = self.pick(&self.profile.hot.clone()).expect("a hot block");
                    self.put(vol, page, BLOCK_PAGES);
                    let cut = self.order(self.last(), 5, vol, Control::Snapshot);
                    let write = |fill| Act::Guest(vol, Io::Write { page, pages: BLOCK_PAGES, fua: false, fill });
                    // The flush starts as the call arrives, and its next pass between two requests: a tight burst at each.
                    for (when, writes) in [(When::Began(cut), 40), (When::Asked { step: cut, by: node, nth: 1 }, 10), (When::Asked { step: cut, by: node, nth: 2 }, 10)] {
                        self.upon(when, 0, write(Fill::Own));
                        for _ in 0..writes {
                            let id = self.emit(write(Fill::Own));
                            self.steps[id as usize - 1].gap_ms = 0;
                        }
                    }
                    self.upon(When::Ended(cut), 0, Act::Guest(vol, Io::Flush));
                }
            }
            // An attach the network kept arrives as the next node's leaves, after the volume was detached: one of the two loses its write of the head
            // and has to judge the head again, for the other may have marked it since.
            Shape::RacedAttach => {
                let Some(to) = self.other_node(node) else { return };
                let mut ranges = self.write(vol, 2);
                self.after(vol);
                self.call(vol, Control::Detach);
                self.emit(Act::Control(vol, Control::Hold { nth: 0 }));
                self.call(vol, Control::Attach { on: node });
                self.after(vol);
                ranges.extend(self.write(vol, 2));
                self.call(vol, Control::Detach);
                self.emit(Act::Control(vol, Control::Deliver { back: 0, with_next: true }));
                self.call(vol, Control::Attach { on: to });
                self.after(vol);
                ranges.extend(self.write(vol, 2));
                self.flush(vol);
                self.read_back(vol, &ranges);
            }
            // A fork is served and written, its node loses the cache and keeps its name, and the fork's own create arrives again: the head is that
            // creator's, but the writes nobody published went with the disk.
            Shape::ForkAgain => {
                if other == vol || self.vols[usize::from(other)].home != Home::Absent {
                    return;
                }
                self.after(vol);
                self.write(vol, 2);
                self.order(self.last(), 0, vol, Control::Snapshot);
                // Of a snapshot: its node need not hold the volume, which it has lost too when the create comes again.
                let fork = self.order(self.last(), 0, other, Control::Fork { on: node, from: Source::Snapshot(vol, nth) });
                let page = self.pick(&self.profile.hot.clone()).expect("a hot block");
                self.upon(When::Ended(fork), 0, Act::Guest(other, Io::Write { page, pages: 4, fua: false, fill: Fill::Own }));
                self.upon(self.last(), 0, Act::Guest(other, Io::Flush));
                let (at, down_ms) = (self.below(100), 10 + self.below(500));
                let lost = self.upon(self.last(), at, Act::Chaos(Fault::LoseDisk { node, down_ms, keeps_holder: true }));
                let mut after = (When::Began(lost), down_ms + 1500);
                for back in 0..6 {
                    self.order(after.0, after.1, other, Control::Deliver { back, with_next: false });
                    after = (self.last(), 0);
                }
                self.upon(self.last(), 0, Act::Guest(other, Io::Read { page, pages: 4 }));
            }
            // A write is acknowledged while a flush uploads. The flush then unlinks the file it uploaded and the sync of that fails, and the power goes
            // as the next flush puts another file there: the old one is back, and nothing may take it for the newer.
            Shape::CutInRotation => {
                self.after(vol);
                let page = self.pick(&self.profile.hot.clone()).expect("a hot block");
                let write = Act::Guest(vol, Io::Write { page, pages: 3, fua: false, fill: Fill::Own });
                let read = Act::Guest(vol, Io::Read { page, pages: 3 });
                let mut back = (self.last(), 0);
                for _ in 0..3 {
                    self.upon(back.0, back.1, read.clone());
                    self.upon(self.last(), 0, write.clone());
                    let drain = self.order(self.last(), 0, vol, Control::Drain);
                    self.upon(When::Asked { step: drain, by: node, nth: 1 }, 0, write.clone());
                    self.upon(self.last(), 0, Act::Guest(vol, Io::Flush));
                    let when = When::Synced { step: drain, by: node, nth: 1 + self.below(12) };
                    self.upon(when, 0, Act::Chaos(Fault::FailSyncs { node, n: 1 }));
                    let (when, down_ms) = (When::Synced { step: drain, by: node, nth: 1 + self.below(5) }, 10 + self.below(500));
                    let cut = self.upon(when, 0, Act::Chaos(Fault::PowerLoss { node, down_ms }));
                    back = (When::Began(cut), down_ms + 4000);
                }
                self.upon(back.0, back.1, read);
            }
            // Only a snapshot holds some blocks. While its fork is being made the fork's node stops, the snapshot is deleted on the volume's own, and
            // the collector takes the blocks: the fork has to look at its source once more before it says it is there.
            Shape::ForkInSweep => {
                let Some(to) = self.other_node(node) else { return };
                if other == vol || self.vols[usize::from(other)].home != Home::Absent {
                    return;
                }
                self.after(vol);
                let page = self.pick(&self.profile.hot.clone()).expect("a hot block");
                let write = Act::Guest(vol, Io::Write { page, pages: 4, fua: false, fill: Fill::Own });
                self.emit(write.clone());
                self.order(self.last(), 0, vol, Control::Snapshot);
                for _ in 0..2 {
                    self.upon(self.last(), 0, write.clone());
                    self.order(self.last(), 0, vol, Control::Drain);
                }
                let fork = self.order(self.last(), 0, other, Control::Fork { on: to, from: Source::Snapshot(vol, nth) });
                let when = When::Asked { step: fork, by: to, nth: 1 + self.below(10) };
                let stall = self.upon(when, 0, Act::Chaos(Fault::Stall { node: to, for_ms: 15_000 }));
                self.order(When::Began(stall), 0, vol, Control::DeleteSnapshot { nth });
                for _ in 0..3 {
                    self.upon(self.last(), 0, Act::Gc { grace_ms: 0 });
                }
                self.upon(When::Ended(fork), 0, Act::Guest(other, Io::Read { page, pages: 4 }));
                self.now += 15_000;
            }
            // A bless dies with packs uploaded and is abandoned, and the pass that deletes them meets a bless of the same image: the same
            // packs, under the same keys.
            Shape::BlessInSweep => {
                if other == vol || self.vols[usize::from(other)].home != Home::Absent {
                    return;
                }
                // The collector leaves a pool without a head alone: a fork of another base gives this one its head.
                let image = self.below(usize::from(crate::history::IMAGES)) as u8;
                let kept = (image + 1) % crate::history::IMAGES;
                self.emit(Act::Bless { base: 1, image: kept, kill_ms: None });
                self.order(self.last(), 0, other, Control::Fork { on: node, from: Source::Base(1) });
                // A bless takes some 300 ms, and its pack lands before the last third.
                let kill_ms = Some(120 + self.below(180));
                self.upon(self.last(), 0, Act::Bless { base: 0, image, kill_ms });
                self.upon(self.last(), bless::LONG_MS, Act::AbandonBless { base: 0 });
                self.upon(self.last(), 0, Act::Gc { grace_ms: 0 });
                let pass = self.upon(self.last(), 0, Act::Gc { grace_ms: 0 });
                // The collector and the operator share a machine.
                let (nth, gap_ms) = (1 + self.below(60), self.below(60));
                let again = self.upon(When::Asked { step: pass, by: self.nodes, nth }, gap_ms, Act::Bless { base: 0, image, kill_ms: None });
                self.bases = self.bases.max(2);
                self.upon(When::Ended(again), 0, Act::Gc { grace_ms: 0 });
            }
            // Write, delete, read, write there again: from a disk that has not uploaded them, one that has, and after a restart of either.
            Shape::TrimRewrite => {
                let n = 1 + self.below(3);
                let at = self.region(n + 1);
                for _ in 0..=self.below(2) {
                    for b in 0..n {
                        self.put(vol, at + b * BLOCK_PAGES, BLOCK_PAGES);
                    }
                    match self.below(3) {
                        0 => self.flush(vol),
                        1 => {
                            self.call(vol, Control::Drain);
                            self.after(vol);
                        }
                        _ => {}
                    }
                    if self.chance(60) {
                        self.trim(vol, at, n * BLOCK_PAGES);
                    } else {
                        // Partial edges over live data: they keep it.
                        let cut = 1 + self.below(BLOCK_PAGES as usize - 1);
                        self.trim(vol, at + cut, n * BLOCK_PAGES);
                    }
                    self.read_around(vol, at, n * BLOCK_PAGES);
                    if self.chance(50) {
                        self.flush(vol);
                    }
                    let (page, pages) = (at + self.below(n as usize * BLOCK_PAGES as usize - 4), 1 + self.below(4));
                    self.put(vol, page, pages);
                    self.read_around(vol, at, n * BLOCK_PAGES);
                    if self.chance(50) {
                        self.call(vol, Control::Drain);
                        self.after(vol);
                        self.read_around(vol, at, n * BLOCK_PAGES);
                    }
                }
            }
            // A whole chunk, or everything, is deleted: the chunk is to leave the manifest, and writes there afterwards to stay.
            Shape::TrimWhole => {
                let edge = CHUNK_PAGES - BLOCK_PAGES;
                for page in [0, edge, CHUNK_PAGES, VOLUME_PAGES - BLOCK_PAGES] {
                    self.put(vol, page, BLOCK_PAGES);
                }
                if self.chance(80) {
                    self.call(vol, Control::Drain);
                    self.after(vol);
                }
                let (from, pages) = match self.below(8) {
                    0 => (0, VOLUME_PAGES),
                    1..4 => (CHUNK_PAGES, CHUNK_PAGES),
                    _ => (0, CHUNK_PAGES),
                };
                self.trim(vol, from, pages);
                for page in [0, edge, CHUNK_PAGES] {
                    self.emit(Act::Guest(vol, Io::Read { page, pages: 2 }));
                }
                self.call(vol, Control::Drain);
                self.after(vol);
                for page in [0, edge, CHUNK_PAGES, VOLUME_PAGES - BLOCK_PAGES] {
                    self.emit(Act::Guest(vol, Io::Read { page, pages: 2 }));
                }
                if self.chance(50) {
                    self.put(vol, from, 3);
                    self.flush(vol);
                    self.emit(Act::Guest(vol, Io::Read { page: from, pages: 8 }));
                }
            }
            // Packs pile up in one chunk, blocks of it are deleted, and the upload of that brings a compaction: with deletes, zeros and writes
            // of the same chunk aimed at its requests, between what it read and what it swaps. Then what it left is read.
            Shape::TrimCompact => {
                let Some(threshold) = self.setup.flush_blocks else { return };
                let n = u32::from(threshold).max(2) + self.below(3);
                let at = self.region(n + 3);
                let block = |b: u32| at + b * BLOCK_PAGES;
                // Half of them on a node that holds none of the packs' indexes: the compaction asks the store for them, which answers in any order,
                // and takes long enough to be raced also when nothing is left alive. For that the chunk has more than 16 packs (with fewer, the
                // count of the dead blocks loads the indexes first), none of them from a background flush, which would compact; and the flush that
                // brings the compaction is of the other chunk, as a flush loads the indexes of the chunks it writes.
                let cold = self.chance(50);
                // All of them, or all but some. A compaction with live blocks left reads and writes the store, and can be raced.
                let keep = if self.chance(if cold { 50 } else { 20 }) { 0 } else { 1 + self.below(n as usize / 2) };
                let mut node = node;
                if cold {
                    let alone = |g: &mut Self, page: u32, pages: u32, gone: bool| {
                        if gone {
                            g.trim(vol, page, pages);
                        } else {
                            g.put(vol, page, pages);
                        }
                        g.call(vol, Control::Drain);
                        g.after(vol);
                    };
                    for b in 0..n {
                        alone(self, block(b), BLOCK_PAGES, false);
                    }
                    for _ in 0..16 + self.below(3) {
                        let (b, pages) = (self.below(2), 1 + self.below(8));
                        alone(self, block(b), pages, false);
                    }
                    for b in keep..n {
                        alone(self, block(b), BLOCK_PAGES, true);
                    }
                    if let Some(to) = self.other_node(node).filter(|_| self.chance(70)) {
                        self.call(vol, Control::Detach);
                        self.after(vol);
                        self.call(vol, Control::Attach { on: to });
                        self.after(vol);
                        node = to;
                    } else {
                        let down_ms = 10 + self.below(500);
                        self.emit(Act::Chaos(Fault::Kill { node, down_ms }));
                        self.now += down_ms + 3000;
                    }
                } else {
                    for b in 0..n {
                        self.put(vol, block(b), BLOCK_PAGES);
                    }
                    self.call(vol, Control::Drain);
                    self.after(vol);
                    for _ in 0..self.below(3) {
                        let b = self.below(n as usize);
                        let pages = 1 + self.below(8);
                        self.put(vol, block(b), pages);
                        self.call(vol, Control::Drain);
                        self.after(vol);
                    }
                    self.trim(vol, block(keep), (n - keep) * BLOCK_PAGES);
                    if self.chance(30) {
                        self.call(vol, Control::Drain);
                        self.after(vol);
                    }
                }
                // Enough dirty blocks for the background flush, which compacts. In the other chunk, or beside.
                let elsewhere = if cold || self.chance(50) { (at + CHUNK_PAGES) % VOLUME_PAGES } else { block(n) };
                let mut trigger = 0;
                for b in 0..u32::from(threshold) + 1 {
                    trigger = self.put(vol, elsewhere + (b % 3) * BLOCK_PAGES + b / 3, 1);
                }
                // Writes, zeros and deletes while it runs, and drains to upload them beside it: the flush's own requests come first, then its.
                for _ in 0..1 + self.below(4) {
                    let when = When::Asked { step: trigger, by: node, nth: 1 + self.below(if cold { 30 } else { 12 }) };
                    let b = self.below(n as usize + 1);
                    let io = match self.below(5) {
                        0 => Io::Zero { page: block(b), pages: BLOCK_PAGES, trim: true, fua: false, cut: [0, 0] },
                        1 => Io::Zero { page: block(b), pages: BLOCK_PAGES, trim: false, fua: false, cut: [0, 0] },
                        _ => Io::Write { page: block(b), pages: 1 + self.below(8), fua: false, fill: Fill::Own },
                    };
                    self.upon(when, 0, Act::Guest(vol, io));
                    // And up it goes, maybe before the compaction has swapped.
                    if self.chance(75) {
                        let gap = self.below(3);
                        self.upon(self.last(), gap, Act::Control(vol, Control::Drain));
                    }
                }
                self.now += 500 + self.below(3000);
                self.read_around(vol, at, (n + 1) * BLOCK_PAGES);
                // From another disk, which has only the store.
                if cold || self.chance(40) {
                    self.call(vol, Control::Drain);
                    self.after(vol);
                    let to = self.other_node(node).unwrap_or(node);
                    self.call(vol, Control::Detach);
                    self.after(vol);
                    self.call(vol, Control::Attach { on: to });
                    self.after(vol);
                    self.read_around(vol, at, (n + 1) * BLOCK_PAGES);
                }
            }
            // Blocks are deleted while they are on their way up, and written again, or not; then nothing may bring them back.
            Shape::TrimUpload => {
                let n = 2 + self.below(5);
                let at = self.region(n);
                for b in 0..n {
                    self.put(vol, at + b * BLOCK_PAGES, BLOCK_PAGES);
                }
                if self.chance(50) {
                    self.flush(vol);
                }
                let drain = self.order(self.last(), 0, vol, Control::Drain);
                let when = When::Asked { step: drain, by: node, nth: 1 + self.below(5) };
                let b = self.below(n as usize);
                let many = 1 + self.below((n - b) as usize);
                // Sometimes zeros over a part of one instead: its other bytes are only in the file on its way up.
                let trim = if self.chance(25) {
                    let from = self.below(BLOCK_PAGES as usize - 8);
                    Io::Zero { page: at + b * BLOCK_PAGES + from, pages: 1 + self.below(8), trim: false, fua: false, cut: [0, 0] }
                } else {
                    Io::Zero { page: at + b * BLOCK_PAGES, pages: many * BLOCK_PAGES, trim: true, fua: false, cut: [0, 0] }
                };
                self.upon(when, 0, Act::Guest(vol, trim));
                if self.chance(40) {
                    let page = at + b * BLOCK_PAGES + self.below(BLOCK_PAGES as usize - 4);
                    self.upon(self.last(), 0, Act::Guest(vol, Io::Write { page, pages: 2, fua: false, fill: Fill::Own }));
                }
                self.upon(When::Ended(drain), 1, Act::Guest(vol, Io::Read { page: at, pages: n * BLOCK_PAGES }));
                self.now += 500;
                self.call(vol, Control::Drain);
                self.after(vol);
                self.read_around(vol, at, n * BLOCK_PAGES);
            }
            // A delete, and the daemon or the machine goes at any point of it, or after it, before or after a flush.
            Shape::TrimCrash => {
                let n = 1 + self.below(4);
                let at = self.region(n);
                self.put(vol, at, n * BLOCK_PAGES);
                match self.below(4) {
                    0 => self.flush(vol),
                    1 | 2 => {
                        self.call(vol, Control::Drain);
                        self.after(vol);
                    }
                    _ => {}
                }
                // Some must be durable as they are answered: then the power goes with nothing flushed after.
                let fua = self.on(3) && self.chance(50);
                let trim = self.emit(Act::Guest(vol, Io::Zero { page: at, pages: n * BLOCK_PAGES, trim: true, fua, cut: [0, 0] }));
                let flushed = !fua && self.chance(40);
                if flushed {
                    self.flush(vol);
                }
                let kind = if fua { Kind::PowerLoss } else { self.pick(&[Kind::Kill, Kind::PowerLoss, Kind::Handoff, Kind::Stop]).expect("four kinds") };
                if fua || self.profile.faults.contains(&kind) || self.chance(40) {
                    let fault = self.fault(kind, node);
                    let when = match self.below(4) {
                        0 => When::Began(trim),
                        1 => When::Synced { step: trim, by: node, nth: 1 },
                        _ => self.last(),
                    };
                    let gap = self.below(3);
                    self.upon(when, gap, Act::Chaos(fault));
                    if kind == Kind::Handoff {
                        // Sent while the old process is handing over: it waits at the gate, or the successor gets it.
                        self.now += 1 + self.below(60);
                        self.trim(vol, at, BLOCK_PAGES);
                        let page = at + self.below(BLOCK_PAGES as usize - 2);
                        self.put(vol, page, 2);
                    }
                    self.now += 3500;
                }
                self.read_around(vol, at, n * BLOCK_PAGES);
                self.flush(vol);
                self.read_around(vol, at, n * BLOCK_PAGES);
            }
            // A snapshot or a fork beside deletes holds those answered before it, and keeps what it holds when either side deletes more.
            Shape::TrimCopies => {
                if other == vol || self.vols[usize::from(other)].home != Home::Absent {
                    return;
                }
                let n = 2 + self.below(3);
                let at = self.region(n);
                for b in 0..n {
                    self.put(vol, at + b * BLOCK_PAGES, BLOCK_PAGES);
                }
                if self.chance(70) {
                    self.call(vol, Control::Drain);
                    self.after(vol);
                }
                self.trim(vol, at, BLOCK_PAGES);
                let cut = self.order(self.last(), 0, vol, Control::Snapshot);
                if self.chance(60) {
                    let when = When::Asked { step: cut, by: node, nth: 1 + self.below(8) };
                    let racing = Io::Zero { page: at + BLOCK_PAGES, pages: (n - 1) * BLOCK_PAGES, trim: true, fua: false, cut: [0, 0] };
                    self.upon(when, 0, Act::Guest(vol, racing));
                }
                self.after(vol);
                let from = if self.chance(60) { Source::Snapshot(vol, nth) } else { Source::Volume(vol) };
                self.call(other, Control::Fork { on: node, from });
                self.after(other);
                self.read_around(other, at, n * BLOCK_PAGES);
                // The fork deletes what it inherited; the source does not notice, and the other way round.
                self.trim(other, at + BLOCK_PAGES, BLOCK_PAGES);
                self.trim(vol, at, n * BLOCK_PAGES);
                self.read_around(other, at, n * BLOCK_PAGES);
                self.call(other, Control::Drain);
                self.call(vol, Control::Drain);
                self.after(other);
                self.after(vol);
                self.gc_at(self.now, 0);
                self.gc_at(self.now + 500, 0);
                self.read_around(other, at, n * BLOCK_PAGES);
                self.read_around(vol, at, n * BLOCK_PAGES);
            }
            // Deletes on a full disk, and around a sync that fails.
            Shape::TrimFault => {
                let n = 1 + self.below(4);
                let at = self.region(n);
                self.put(vol, at, n * BLOCK_PAGES);
                if self.chance(60) {
                    self.call(vol, Control::Drain);
                    self.after(vol);
                } else {
                    self.flush(vol);
                }
                let fault = if self.chance(50) { Fault::DiskFull { node, for_ms: 1000 + self.below(4000) } } else { Fault::FailSyncs { node, n: 1 } };
                self.emit(Act::Chaos(fault));
                self.now += 1 + self.below(5);
                self.trim(vol, at, n * BLOCK_PAGES);
                self.read_around(vol, at, n * BLOCK_PAGES);
                self.flush(vol);
                self.now += 6000;
                self.flush(vol);
                self.read_around(vol, at, n * BLOCK_PAGES);
                if self.chance(40) {
                    let down_ms = 10 + self.below(500);
                    self.emit(Act::Chaos(Fault::PowerLoss { node, down_ms }));
                    self.now += down_ms + 3000;
                    self.read_around(vol, at, n * BLOCK_PAGES);
                }
            }
            // A delete beside writes and zeros of the same block, several requests in flight at once.
            Shape::TrimRace => {
                let at = self.region(2);
                if self.chance(70) {
                    self.put(vol, at, 2 * BLOCK_PAGES);
                    if self.chance(50) {
                        self.call(vol, Control::Drain);
                        self.after(vol);
                    }
                }
                for _ in 0..2 + self.below(4) {
                    let page = at + self.below(BLOCK_PAGES as usize - 8);
                    let pages = 2 + self.below(8);
                    if self.chance(50) {
                        self.put(vol, page, pages);
                        self.trim(vol, at, BLOCK_PAGES);
                    } else {
                        self.trim(vol, at, BLOCK_PAGES);
                        self.put(vol, page, pages);
                    }
                    self.now += 5;
                    self.read_around(vol, at, BLOCK_PAGES);
                    self.now += 5;
                }
            }
            // Published blocks are deleted by a node that has not looked at their packs: after a move, or a restart.
            Shape::TrimCold => {
                let n = 1 + self.below(4);
                let at = self.region(n);
                for b in 0..n {
                    self.put(vol, at + b * BLOCK_PAGES, BLOCK_PAGES);
                }
                self.call(vol, Control::Drain);
                self.after(vol);
                let to = self.other_node(node).filter(|_| self.chance(60));
                if let Some(to) = to {
                    self.call(vol, Control::Detach);
                    self.after(vol);
                    self.call(vol, Control::Attach { on: to });
                    self.after(vol);
                } else {
                    let down_ms = 10 + self.below(500);
                    self.emit(Act::Chaos(Fault::Kill { node, down_ms }));
                    self.now += down_ms + 3000;
                }
                self.trim(vol, at, n * BLOCK_PAGES);
                self.read_around(vol, at, n * BLOCK_PAGES);
                self.call(vol, Control::Drain);
                self.after(vol);
                self.read_around(vol, at, n * BLOCK_PAGES);
            }
            // Published blocks are deleted one after another while a new daemon takes over: some of the deletes are under way as the old one
            // freezes, a moment a few milliseconds long that comes one to three seconds after the signal.
            Shape::TrimHandoff => {
                let n = 24 + self.below(25);
                let at = self.region(n);
                for b in 0..n {
                    self.put(vol, at + b * BLOCK_PAGES, 1);
                }
                self.call(vol, Control::Drain);
                self.after(vol);
                // Mostly from a node that holds none of it: a delete there must ask the store what the blocks hold, and so takes long enough
                // to be under way while the daemons change over.
                let mut node = node;
                if let Some(to) = self.other_node(node).filter(|_| self.chance(70)) {
                    self.call(vol, Control::Detach);
                    self.after(vol);
                    self.call(vol, Control::Attach { on: to });
                    self.after(vol);
                    node = to;
                }
                // Mostly over slow heads: the successor reads them as it takes over, and until it has, the old daemon stands frozen with deletes
                // still arriving. Else over slow objects: a delete waits longer on its packs' indexes, and is under way as the freeze comes.
                let (store, ms) = if self.chance(70) { (Store::Heads, 100 + self.below(700)) } else { (Store::Objects, 10 + self.below(60)) };
                // (S3's heads share the objects' link.)
                let store = if self.setup.heads == Heads::S3 { Store::Both } else { store };
                self.emit(Act::Chaos(Fault::Link { node, store, what: LinkFault::Slow { ms }, for_ms: 15_000 }));
                self.now += 1;
                let fault = self.fault(Kind::Handoff, node);
                let takeover = self.emit(Act::Chaos(fault));
                let mut sent = 0;
                for b in 0..n {
                    // Each at its own moment from the signal, so that one that takes long does not hold the next back.
                    sent += self.below(250);
                    self.upon(When::Began(takeover), sent, Act::Guest(vol, Io::Zero { page: at + b * BLOCK_PAGES, pages: BLOCK_PAGES, trim: true, fua: false, cut: [0, 0] }));
                }
                self.now += 16_000;
                // (In two reads: one of them all is longer than a read may be.)
                self.read_around(vol, at, n / 2 * BLOCK_PAGES);
                self.read_around(vol, at + n / 2 * BLOCK_PAGES, (n - n / 2) * BLOCK_PAGES);
            }
            // A snapshot publishes what is dirty and its checkpoint empties the log. The power goes before anything syncs the shorter
            // log. More blocks than one sector of the log has records for (14), and a flush among them, so that the
            // records behind it say what a completed sync covered: a torn cut shows. Early flushes would leave nothing to checkpoint.
            Shape::CutAfterCheckpoint => {
                if self.setup.flush_blocks.is_some() {
                    return;
                }
                let blocks = 20 + self.below(60);
                for n in 0..blocks {
                    self.put(vol, n * BLOCK_PAGES, 1);
                    if n == blocks / 2 {
                        self.emit(Act::Guest(vol, Io::Flush));
                    }
                }
                self.emit(Act::Guest(vol, Io::Flush));
                let fault = self.fault(Kind::PowerLoss, node);
                // Past the last flush, whose sync would make the shorter log durable.
                self.now += 1_500;
                self.call(vol, Control::Snapshot);
                let at = self.now + 300 + self.below(4_000);
                self.at(at, Act::Chaos(fault));
                self.now = at + 3_500;
                let ranges: Vec<_> = (0..blocks).step_by(7).map(|n| (n * BLOCK_PAGES, 1)).collect();
                self.read_back(vol, &ranges);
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
    // The shapes about deletes are played by their own draw, in the stories whose guest deletes.
    let shapes = SHAPES.into_iter().filter(|s| rng.below(3) == 0 && !TRIM_SHAPES.contains(s)).collect();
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
        bless: 0,
        // Each act on in two stories of three.
        acts: (0..21).filter(|_| rng.below(3) != 0).fold(0, |m, b| m | 1 << b),
        hot,
    }
}

/// The shape every story begins with, if the caller names one (`GLIDEFS_SIM_AIM=CutInPass`): for trying a shape against the bug it is for.
fn aimed() -> Option<Shape> {
    let name = std::env::var("GLIDEFS_SIM_AIM").ok().filter(|n| !n.is_empty())?;
    Some(SHAPES.into_iter().find(|s| format!("{s:?}") == name).unwrap_or_else(|| panic!("no shape is named {name}")))
}

/// The seed's story, or what is left of it when nothing goes wrong (`GLIDEFS_SIM_CALM=1`): what GlideFS complains of then, a stand-in or GlideFS does wrong.
pub fn plan(seed: u64) -> Plan {
    let mut plan = story(seed);
    if std::env::var_os("GLIDEFS_SIM_CALM").is_some_and(|v| v == "1") {
        calm(&mut plan);
    }
    plan
}

/// No fault, no second holder, and a caller whose requests all arrive once and are waited for.
fn calm(plan: &mut Plan) {
    plan.steps.retain(|s| match s.act {
        Act::Chaos(_) | Act::Stale(..) | Act::AbandonBless { .. } => false,
        Act::Control(_, c) => {
            !matches!(c, Control::Takeover { .. } | Control::RollbackLate | Control::GiveUp | Control::Hold { .. } | Control::Deliver { .. })
        }
        _ => true,
    });
    for s in &mut plan.steps {
        if let Act::Bless { kill_ms, .. } = &mut s.act {
            *kill_ms = None;
        }
    }
}

fn story(seed: u64) -> Plan {
    // Not the stream the schedule draws from the same seed.
    let mut rng = Rng::new(seed ^ 0x706c_616e);
    let nodes = [1, 1, 2, 2, 2, 3][rng.below(6)];
    let vols = 1 + rng.below(4);
    // Three stories in four are short: a second of CPU finds more planted bugs in them, and they shrink well. The rest run long, for what takes long.
    let longest = if rng.below(4) == 0 { 131 } else { 31 };
    let len = 20 + rng.below(longest);
    let mut profile = profile(&mut rng);
    profile.bless = bless::rate(seed);
    let setup = setup(&mut rng);
    let absent = Guess { home: Home::Absent, snapshots: 0, grown: 0, replaced: None };
    let (free, steps, written) = (BTreeMap::new(), Vec::new(), Vec::new());
    let mut g = Gen { rng, profile, setup, nodes, vols: vec![absent; vols], bases: 0, now: 0, free, steps, written };
    g.call(0, Control::Create { on: 0 });
    g.settle_calls();
    // Picked per beat like the other shapes, these came up in one story of a hundred, too few to find the bugs they are for.
    if let Some(shape) = aimed() {
        g.shape(shape);
    } else if setup.flush_blocks.is_none() {
        match g.below(4) {
            0 => g.shape(Shape::NarrowUpload),
            1 => g.shape(Shape::CutAfterCheckpoint),
            2 => g.shape(Shape::ManyUpload),
            _ => {}
        }
    } else {
        match g.below(16) {
            0 => g.shape(Shape::AttachInUpload),
            1 => g.shape(Shape::WriteInCut),
            2 => g.shape(Shape::CreateCut),
            3 => g.shape(Shape::RacedAttach),
            4 => g.shape(Shape::ForkAgain),
            5 => g.shape(Shape::CutInRotation),
            6 => g.shape(Shape::ForkInSweep),
            // It wants packs to pile up first.
            7 if g.on(1) => g.shape(Shape::TrimCompact),
            _ => {}
        }
    }
    while g.steps.len() < len {
        // Nothing is drawn for this in a story that blesses nothing.
        if g.profile.bless > 0 && g.chance(g.profile.bless) {
            g.publish();
        }
        // Nor for this in a story whose guest never deletes.
        if g.on(1) && g.chance(1) {
            let shape = g.pick(&TRIM_SHAPES).expect("a shape");
            g.shape(shape);
        }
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
            g.collect();
        } else if roll < control + fault + gc + 6 {
            if let Some(shape) = g.pick(&g.profile.shapes.clone()) {
                g.shape(shape);
            }
        } else {
            let replaced: Vec<Vol> = (0..g.vols.len()).filter(|&v| g.vols[v].replaced.is_some()).map(|v| v as Vol).collect();
            if g.on(15)
                && g.chance(10)
                && let Some(vol) = g.pick(&replaced)
            {
                g.stale_burst(vol);
            } else if !g.guest() {
                g.control();
                g.settle_calls();
            }
        }
        // Rarely a long quiet, for breakers to close, leases to end and reapers to come.
        g.now += if g.chance(1) { 30_000 + g.below(90_000) } else { g.below(20) };
    }
    g.steps.truncate(150);
    Plan { seed, nodes, setup, steps: g.steps }
}

/// How the story's nodes are configured. A small flush threshold in most, so that a short story flushes and compacts; production's in the rest.
fn setup(rng: &mut Rng) -> Setup {
    Setup {
        heads: [Heads::Dynamo, Heads::S3][rng.below(2)],
        path: [GuestPath::Handler, GuestPath::ZeroCopy][rng.below(2)],
        flush_blocks: (rng.below(5) != 0).then(|| 1 + rng.below(8) as u16),
        forgets_indexes: rng.below(8) == 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[test]
    fn a_calm_story_keeps_its_work_and_loses_its_troubles() {
        let (mut troubles, mut work) = (0, 0);
        for seed in 0..50 {
            let mut plan = story(seed);
            let before = plan.steps.len();
            calm(&mut plan);
            troubles += before - plan.steps.len();
            work += plan.steps.iter().filter(|s| matches!(s.act, Act::Guest(..) | Act::Control(..))).count();
            assert!(!plan.steps.iter().any(|s| matches!(s.act, Act::Chaos(_) | Act::Stale(..))), "seed {seed}");
        }
        assert!(troubles > 50 && work > 1_000, "{troubles} {work}");
    }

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
                Control::RollbackLate => "late rollback",
                Control::GiveUp => "give up",
                Control::Hold { .. } => "hold",
                Control::Deliver { .. } => "deliver",
            },
            Act::Stale(_, Stale::Io(_)) => "stale io",
            Act::Stale(_, Stale::Drain) => "stale drain",
            Act::Stale(_, Stale::Snapshot) => "stale snapshot",
            Act::Stale(_, Stale::Detach) => "stale detach",
            Act::Gc { grace_ms: 0 } => "gc with no grace",
            Act::Gc { .. } => "gc",
            Act::Bless { kill_ms: None, .. } => "bless",
            Act::Bless { .. } => "killed bless",
            Act::AbandonBless { .. } => "abandon a bless",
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
                Fault::Link { what: LinkFault::Narrow { .. }, .. } => "narrow link",
                Fault::Stop { .. } => "stop",
                Fault::FailReads { .. } => "failed reads",
                Fault::FlipBits { .. } => "flipped bits",
            },
        }
    }

    /// What a plan holds besides the kind of each act: how it is configured and what its acts are drawn with.
    fn drawn(p: &Plan) -> Vec<&'static str> {
        let mut found = vec![
            if p.setup.heads == Heads::S3 { "s3 heads" } else { "dynamodb heads" },
            if p.setup.path == GuestPath::ZeroCopy { "zero copy" } else { "handler" },
            if p.setup.flush_blocks.is_some() { "small flush threshold" } else { "default flush threshold" },
        ];
        for s in &p.steps {
            match s.act {
                Act::Guest(_, Io::Write { fill: Fill::Noise, .. }) => found.push("write of noise"),
                Act::Guest(v, Io::Write { page, pages, fill: Fill::Like(of), .. }) => {
                    let of = p.steps.iter().find(|s| s.id == of).expect("an earlier write");
                    let Act::Guest(w, Io::Write { page: first, pages: n, fill: Fill::Own, .. }) = of.act else { panic!("{of:?}") };
                    assert_eq!((page, pages), (first, n), "a repeat covers what it repeats");
                    found.push(if v == w { "write again" } else { "write again on another volume" });
                }
                Act::Chaos(Fault::Kill { node, .. }) if node == p.nodes => found.push("collector kill"),
                Act::Chaos(Fault::Link { store: Store::Objects, .. }) => found.push("link of the objects alone"),
                Act::Chaos(Fault::Link { store: Store::Heads, .. }) => found.push("link of the heads alone"),
                _ => {}
            }
        }
        found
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
                Act::Gc { grace_ms } => {
                    let next = { later }.find(|(_, b)| matches!(b, Act::Gc { .. }));
                    if next.is_some_and(|(u, b)| matches!(b, Act::Gc { grace_ms: g } if g == grace_ms) && u <= t + grace_ms + 1000) {
                        found.insert("two gc runs close together");
                    }
                }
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
            for what in drawn(&p) {
                *seen.entry(what).or_default() += 1;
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
            "lost replies", "slow link", "damaged replies", "stop", "failed reads", "flipped bits", "stale io", "stale drain", "stale snapshot",
            "stale detach", "gc with no grace", "bless", "killed bless", "abandon a bless", "give up", "hold", "deliver",
        ];
        let drawn = [
            "s3 heads", "dynamodb heads", "zero copy", "handler", "small flush threshold", "default flush threshold", "write of noise",
            "write again", "write again on another volume", "collector kill", "link of the objects alone", "link of the heads alone",
        ];
        let pairs = [
            "kill during an attach", "crash during a flush", "write racing a snapshot", "snapshot deleted while forked", "takeover while stalled",
            "purge then create", "gc between a snapshot and its fork", "two gc runs close together",
        ];
        for want in acts.iter().chain(&pairs).chain(&drawn) {
            assert!(seen.get(want).is_some_and(|&n| n >= 15), "{want}: {:?} in 2000 seeds", seen.get(want));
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
                    Act::Guest(v, Io::Zero { page, pages, .. }) => {
                        assert!(*v < 4 && *pages > 0 && page + pages <= VOLUME_PAGES + 150 * 64 * BLOCK_PAGES, "{seed}: {s:?}");
                    }
                    Act::Guest(v, Io::Write { page, pages, .. } | Io::Read { page, pages }) => {
                        assert!(*v < 4 && *pages > 0 && *pages <= 24 * BLOCK_PAGES, "{seed}: {s:?}");
                        assert!(page + pages <= VOLUME_PAGES + 150 * 64 * BLOCK_PAGES, "{seed}: {s:?}");
                    }
                    Act::Control(v, Control::Create { on } | Control::Fork { on, .. } | Control::Attach { on } | Control::Takeover { to: on, .. }) => {
                        assert!(*v < 4 && *on < p.nodes, "{seed}: {s:?}");
                    }
                    // The one past the last node is the collector's machine.
                    Act::Chaos(Fault::Link { node, .. } | Fault::Kill { node, .. } | Fault::Stall { node, .. }) => assert!(*node <= p.nodes),
                    Act::Chaos(
                        Fault::PowerLoss { node, .. }
                        | Fault::LoseDisk { node, .. }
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
