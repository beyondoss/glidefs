//! A correct volume store in memory, driven by random operations, concurrent and crashing: every history of it must pass. Each [`Bug`] breaks one
//! promise in it, and the judge must find that some seed shows it.
use super::H;
use crate::check::judge;
use crate::history::{Answer, DiskLeft, Page};
use crate::plan::{Control, Io, NodeId, Source, StepId, Vol};
use std::collections::BTreeMap;

const PAGES: u32 = 3;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Bug {
    None,
    /// A crash drops a flushed write.
    DropsFlushed,
    /// A read returns the value before the newest.
    StaleRead,
    Garbage,
    /// A read returns another volume's page.
    Foreign,
    /// A disk that is not the writer's is served.
    ServesLostCache,
    /// A superseded owner says it drained.
    StaleDrainOk,
    /// A superseded owner's write reaches the store.
    NoFence,
    /// A snapshot takes the value before the newest.
    SnapshotMisses,
    /// A fork reads its source's current page.
    SnapshotFollows,
    /// After a crash, each read picks again.
    Unsettled,
    /// A clean detach leaves the newest write behind.
    DetachForgets,
    /// A rollback goes behind the last publish.
    RollbackTooFar,
    /// A write is applied under the one before it.
    Reorders,
}

/// One page: the values a crash could leave (oldest first, the newest is what reads see) and those the store could hold. Each with its number.
#[derive(Clone)]
struct Cell {
    disk: Vec<(u64, Page)>,
    store: Vec<(u64, Page)>,
    /// What a cover removed last.
    buried: Option<Page>,
    /// The values the last crash chose among.
    fork_of_crash: Vec<Page>,
}

impl Cell {
    fn new(v: Page) -> Cell {
        Cell { disk: vec![(0, v)], store: vec![(0, v)], buried: None, fork_of_crash: Vec::new() }
    }
    fn now(&self) -> Page {
        self.disk.last().expect("never empty").1
    }
    fn mark(&self) -> u64 {
        self.disk.last().expect("never empty").0
    }
    /// Keep what is at `mark` and after it.
    fn cover(&mut self, mark: u64, publish: bool) {
        let cut = |h: &mut Vec<(u64, Page)>| {
            let at = h.iter().position(|(n, _)| *n == mark);
            at.and_then(|at| h.drain(..at).last())
        };
        if let Some(gone) = cut(&mut self.disk) {
            self.buried = Some(gone.1);
        }
        if publish {
            cut(&mut self.store);
            // What a crash took from the disk was never published: a publish of what is there leaves the store no other.
            self.store.retain(|e| self.disk.contains(e));
            if self.store.is_empty() {
                // Only a broken store gets here.
                self.store.extend(self.disk.last().copied());
            }
        }
    }
}

struct Volume {
    node: NodeId,
    generation: u64,
    /// The writer's disk, `None` once a detach cleared the mark.
    mark: Option<(NodeId, u32)>,
    pages: Vec<Cell>,
    /// A superseded owner: its node and what it alone sees.
    stale: Option<(NodeId, Vec<Page>, bool)>,
}

/// An operation sent and not yet answered.
enum Open {
    Write { step: StepId, vol: Vol, page: u32, value: Page, fua: bool, applied: bool },
    Flush { step: StepId, vol: Vol, marks: Vec<u64> },
    Read { step: StepId, vol: Vol, page: u32, got: Option<Page> },
}

struct Store {
    bug: Bug,
    rng: simos::Rng,
    h: H,
    vols: BTreeMap<Vol, Volume>,
    epochs: [u32; 3],
    open: Vec<Open>,
    snapshots: Vec<(Vol, Vec<Page>)>,
    seq: u64,
    /// The source of each fork.
    source: BTreeMap<Vol, Vol>,
}

impl Store {
    fn below(&mut self, n: usize) -> usize {
        self.rng.below(n)
    }
    fn chance(&mut self, one_in: usize) -> bool {
        self.below(one_in) == 0
    }
    fn pick<T: Copy>(&mut self, of: &[T]) -> T {
        let i = self.below(of.len());
        of[i]
    }

    fn control(&mut self, node: NodeId, vol: Vol, op: Control, generation: u64, answer: Answer) {
        let s = self.h.call(node, vol, op, generation);
        self.h.answer(s, answer);
    }

    fn create(&mut self, vol: Vol, pages: Vec<Cell>, op: Control, node: NodeId) {
        let mark = Some((node, self.epochs[usize::from(node)]));
        self.vols.insert(vol, Volume { node, generation: 1, mark, pages, stale: None });
        self.control(node, vol, op, 1, Answer::Ok);
    }

    fn land(&mut self, vol: Vol, page: u32, value: Page) {
        self.seq += 1;
        let n = self.seq;
        let reorder = self.bug == Bug::Reorders;
        let Some(v) = self.vols.get_mut(&vol) else { return };
        let c = &mut v.pages[page as usize];
        let at = if reorder && c.disk.len() > 1 { c.disk.len() - 1 } else { c.disk.len() };
        c.disk.insert(at, (n, value));
        c.store.push((n, value));
        c.fork_of_crash.clear();
    }

    fn marks(&self, vol: Vol) -> Vec<u64> {
        self.vols[&vol].pages.iter().map(Cell::mark).collect()
    }

    fn cover(&mut self, vol: Vol, marks: &[u64], publish: bool) {
        let v = self.vols.get_mut(&vol).expect("a volume");
        v.pages.iter_mut().zip(marks).for_each(|(c, m)| c.cover(*m, publish));
    }

    /// Move one open operation forward: take effect, or answer.
    fn progress(&mut self) {
        if self.open.is_empty() {
            return;
        }
        let i = self.below(self.open.len());
        match self.open.swap_remove(i) {
            Open::Write { step, vol, page, value, fua, applied: false } => {
                if self.chance(12) {
                    // It failed: applied or not.
                    if self.chance(2) {
                        self.land(vol, page, value);
                    }
                    self.h.answer(step, Answer::IoError("EIO".into()));
                } else {
                    self.land(vol, page, value);
                    self.open.push(Open::Write { step, vol, page, value, fua, applied: true });
                }
            }
            Open::Write { step, vol, page, value, fua, .. } => {
                if fua {
                    let marks = self.marks(vol);
                    self.cover(vol, &marks, false);
                    let _ = (page, value);
                }
                self.h.answer(step, Answer::Ok);
            }
            Open::Flush { step, vol, marks } => {
                if self.chance(10) {
                    self.h.answer(step, Answer::IoError("EIO".into()));
                } else {
                    self.cover(vol, &marks, false);
                    self.h.answer(step, Answer::Ok);
                }
            }
            Open::Read { step, vol, page, got: None } => {
                let got = self.observe(vol, page);
                self.open.push(Open::Read { step, vol, page, got: Some(got) });
            }
            Open::Read { step, got: Some(got), .. } => self.h.answer(step, Answer::Pages(vec![got])),
        }
    }

    fn observe(&mut self, vol: Vol, page: u32) -> Page {
        let bug = self.bug;
        let other = self.vols.iter().find(|(v, _)| **v != vol).map(|(_, v)| v.pages[page as usize].now());
        let source = self.source.get(&vol).and_then(|s| self.vols.get(s)).map(|s| s.pages[page as usize].now());
        let roll = self.below(6);
        let c = &self.vols[&vol].pages[page as usize];
        let previous = c.disk.iter().rev().nth(1).map(|x| x.1).or(c.buried);
        match bug {
            Bug::StaleRead if roll == 0 => previous.unwrap_or(c.now()),
            Bug::Garbage if roll == 0 => Page::Garbage,
            Bug::Foreign if roll == 0 => other.unwrap_or(c.now()),
            Bug::SnapshotFollows if roll < 3 => source.unwrap_or(c.now()),
            Bug::Unsettled if !c.fork_of_crash.is_empty() => c.fork_of_crash[roll % c.fork_of_crash.len()],
            _ => c.now(),
        }
    }

    fn guest(&mut self) {
        let vols: Vec<Vol> = self.vols.keys().copied().collect();
        let vol = self.pick(&vols);
        let page = self.below(PAGES as usize) as u32;
        let node = self.vols[&vol].node;
        match self.below(10) {
            kind @ 0..5 => {
                let fua = kind == 0;
                let zero = kind == 4;
                let io = if zero { Io::Zero { page, pages: 1, trim: true } } else { Io::Write { page, pages: 1, fua } };
                let step = self.h.send(node, vol, io);
                let value = if zero { Page::Zero } else { Page::Written(step) };
                self.open.push(Open::Write { step, vol, page, value, fua, applied: false });
            }
            5 => {
                let step = self.h.send(node, vol, Io::Flush);
                let marks = self.marks(vol);
                self.open.push(Open::Flush { step, vol, marks });
            }
            _ => {
                let step = self.h.send(node, vol, Io::Read { page, pages: 1 });
                self.open.push(Open::Read { step, vol, page, got: None });
            }
        }
    }

    /// A superseded owner's guest goes on: its writes are its own.
    fn stale_guest(&mut self) {
        let Some((vol, node)) = self.vols.iter().find_map(|(v, x)| x.stale.as_ref().map(|s| (*v, s.0))) else { return };
        let page = self.below(PAGES as usize) as u32;
        if self.chance(2) {
            let step = self.h.send(node, vol, Io::Write { page, pages: 1, fua: false });
            let stale = self.vols.get_mut(&vol).and_then(|v| v.stale.as_mut()).expect("found above");
            stale.1[page as usize] = Page::Written(step);
            stale.2 = true;
            if self.bug == Bug::NoFence {
                self.land(vol, page, Page::Written(step));
            }
            self.h.answer(step, Answer::Ok);
        } else {
            let got = self.vols[&vol].stale.as_ref().expect("found above").1[page as usize];
            let step = self.h.send(node, vol, Io::Read { page, pages: 1 });
            self.h.answer(step, Answer::Pages(vec![got]));
        }
        if self.chance(4) {
            let owes = self.vols[&vol].stale.as_ref().expect("found above").2;
            let ok = !owes || self.bug == Bug::StaleDrainOk;
            let answer = if ok { Answer::Ok } else { Answer::Refused { status: 409, code: "superseded".into() } };
            self.control(node, vol, Control::Drain, 0, answer);
        }
    }

    /// Drop what a dead node had open: writes may have taken effect or not.
    fn abandon(&mut self, node: NodeId) {
        let vols = &self.vols;
        self.open.retain(|o| {
            let (Open::Write { vol, .. } | Open::Flush { vol, .. } | Open::Read { vol, .. }) = o;
            vols[vol].node != node
        });
    }

    fn crash(&mut self, node: NodeId) {
        let torn = self.chance(2);
        self.abandon(node);
        self.h.down(node, if torn { DiskLeft::SyncedAtLeast } else { DiskLeft::Whole });
        let bug = self.bug;
        for v in self.vols.values_mut() {
            if v.stale.as_ref().is_some_and(|s| s.0 == node) {
                v.stale = None;
            }
            if v.node != node {
                continue;
            }
            for c in &mut v.pages {
                c.fork_of_crash = c.disk.iter().map(|x| x.1).collect();
                let keep = self.rng.below(c.disk.len());
                c.disk.truncate(keep + 1);
                if bug == Bug::DropsFlushed
                    && let Some(old) = c.buried
                {
                    c.disk = vec![(0, old)];
                }
                if torn && c.disk.len() > 1 && self.rng.below(8) == 0 {
                    c.disk.push((c.mark(), Page::Garbage));
                }
            }
        }
    }

    /// The volume is read from the store by `node`: each page holds one of what the store could.
    fn reload(&mut self, vol: Vol, node: NodeId) {
        let bug = self.bug;
        let v = self.vols.get_mut(&vol).expect("a volume");
        for c in &mut v.pages {
            let at = self.rng.below(c.store.len());
            let value = match c.buried {
                Some(old) if bug == Bug::RollbackTooFar => old,
                _ => c.store[at].1,
            };
            self.seq += 1;
            *c = Cell { disk: vec![(self.seq, value)], store: vec![(self.seq, value)], buried: c.buried, fork_of_crash: Vec::new() };
        }
        v.node = node;
    }

    fn drain(&mut self, vol: Vol) {
        let node = self.vols[&vol].node;
        let marks = self.marks(vol);
        self.cover(vol, &marks, true);
        let generation = self.vols[&vol].generation;
        self.control(node, vol, Control::Drain, generation, Answer::Ok);
    }

    /// Detach, which waits for the guest, then attach on another node.
    fn migrate(&mut self, vol: Vol) {
        while self.open.iter().any(|o| matches!(o, Open::Write { vol: v, .. } | Open::Flush { vol: v, .. } | Open::Read { vol: v, .. } if *v == vol)) {
            self.progress();
        }
        let from = self.vols[&vol].node;
        let to = (from + 1 + self.below(2) as u8) % 3;
        let mut marks = self.marks(vol);
        if self.bug == Bug::DetachForgets {
            for (m, c) in marks.iter_mut().zip(&self.vols[&vol].pages) {
                *m = c.disk.iter().rev().nth(1).map_or(*m, |x| x.0);
            }
        }
        self.cover(vol, &marks, true);
        let v = self.vols.get_mut(&vol).expect("a volume");
        v.generation += 1;
        v.mark = Some((to, self.epochs[usize::from(to)]));
        v.stale = None;
        let generation = v.generation;
        self.control(from, vol, Control::Detach, generation - 1, Answer::Ok);
        let forgets = self.bug == Bug::DetachForgets;
        let v = self.vols.get_mut(&vol).expect("a volume");
        for c in &mut v.pages {
            let value = if forgets { c.store[0].1 } else { c.now() };
            *c = Cell { disk: vec![(c.mark(), value)], store: vec![(c.mark(), value)], buried: c.buried, fork_of_crash: Vec::new() };
        }
        v.node = to;
        self.control(to, vol, Control::Attach { on: to }, generation, Answer::Ok);
    }

    /// The writer is stalled or its disk is gone: refused, rolled back, attached elsewhere.
    fn takeover(&mut self, vol: Vol, lose_disk: bool) {
        let from = self.vols[&vol].node;
        let to = (from + 1 + self.below(2) as u8) % 3;
        self.abandon(from);
        if lose_disk {
            self.h.down(from, DiskLeft::Nothing);
            self.epochs[usize::from(from)] += 1;
            // Every volume the node served has lost its cache.
            self.vols.values_mut().filter(|v| v.stale.as_ref().is_some_and(|s| s.0 == from)).for_each(|v| v.stale = None);
        }
        let generation = self.vols[&vol].generation + 1;
        let attach = Control::Takeover { to, accept_loss: true };
        if self.bug != Bug::ServesLostCache {
            self.control(to, vol, attach, generation, Answer::Refused { status: 409, code: "cache_lost".into() });
            self.h.rollback(to, vol, generation);
        }
        let stale = (!lose_disk).then(|| (from, self.vols[&vol].pages.iter().map(Cell::now).collect(), false));
        self.reload(vol, to);
        let epoch = self.epochs[usize::from(to)];
        let v = self.vols.get_mut(&vol).expect("a volume");
        v.generation = generation;
        v.mark = Some((to, epoch));
        v.stale = stale;
        self.control(to, vol, attach, generation, Answer::Ok);
        if lose_disk {
            let others: Vec<Vol> = self.vols.iter().filter(|(_, v)| v.node == from).map(|(n, _)| *n).collect();
            for other in others {
                self.takeover_lost(other, from);
            }
        }
    }

    /// Another volume of a node whose disk is gone.
    fn takeover_lost(&mut self, vol: Vol, from: NodeId) {
        let to = (from + 1) % 3;
        let generation = self.vols[&vol].generation + 1;
        self.h.rollback(to, vol, generation);
        self.reload(vol, to);
        let epoch = self.epochs[usize::from(to)];
        let v = self.vols.get_mut(&vol).expect("a volume");
        (v.generation, v.mark, v.stale) = (generation, Some((to, epoch)), None);
        self.control(to, vol, Control::Takeover { to, accept_loss: true }, generation, Answer::Ok);
    }

    fn snapshot(&mut self, vol: Vol) {
        let (node, generation) = (self.vols[&vol].node, self.vols[&vol].generation);
        let s = self.h.call(node, vol, Control::Snapshot, generation);
        // The guest goes on while it is cut.
        for _ in 0..self.below(4) {
            self.progress();
        }
        let misses = self.bug == Bug::SnapshotMisses;
        let copy = self.vols[&vol].pages.iter().map(|c| if misses { c.disk.iter().rev().nth(1).map_or(c.buried.unwrap_or(c.now()), |x| x.1) } else { c.now() }).collect();
        let marks = self.marks(vol);
        for _ in 0..self.below(4) {
            self.progress();
        }
        // A crash or a move cannot happen here: both wait for this step.
        self.cover(vol, &marks, true);
        self.snapshots.push((vol, copy));
        self.h.answer(s, Answer::Snapshot(u64::from(s)));
    }

    fn fork(&mut self) {
        if self.vols.len() >= 4 {
            return;
        }
        let vol = self.vols.keys().max().map_or(0, |v| v + 1);
        let of: Vec<Vol> = self.vols.keys().copied().collect();
        let of = self.pick(&of);
        let node = self.below(3) as NodeId;
        let ordinals: Vec<usize> = (0..self.snapshots.len()).filter(|i| self.snapshots[*i].0 == of).collect();
        let (from, pages) = if ordinals.is_empty() || self.chance(3) {
            let marks = self.marks(of);
            self.cover(of, &marks, true);
            (Source::Volume(of), self.vols[&of].pages.iter().map(Cell::now).collect::<Vec<_>>())
        } else {
            let nth = self.below(ordinals.len());
            (Source::Snapshot(of, nth as u8), self.snapshots[ordinals[nth]].1.clone())
        };
        self.source.insert(vol, of);
        self.create(vol, pages.into_iter().map(Cell::new).collect(), Control::Fork { on: node, from }, node);
    }

    fn step(&mut self) {
        match self.below(40) {
            0..16 => self.guest(),
            16..31 => self.progress(),
            31 => {
                let node = self.below(3) as NodeId;
                self.crash(node);
            }
            32 => self.stale_guest(),
            33 => self.fork(),
            kind => {
                let vols: Vec<Vol> = self.vols.keys().copied().collect();
                let vol = self.pick(&vols);
                match kind {
                    34 => self.drain(vol),
                    35 => self.migrate(vol),
                    36 => self.takeover(vol, false),
                    37 => self.takeover(vol, true),
                    38 => self.snapshot(vol),
                    _ => self.stale_guest(),
                }
            }
        }
    }
}

fn history(seed: u64, bug: Bug) -> H {
    let mut s = Store {
        bug,
        rng: simos::Rng::new(seed),
        h: H::default(),
        vols: BTreeMap::new(),
        epochs: [0; 3],
        open: Vec::new(),
        snapshots: Vec::new(),
        seq: 0,
        source: BTreeMap::new(),
    };
    s.create(0, (0..PAGES).map(|_| Cell::new(Page::Zero)).collect(), Control::Create { on: 0 }, 0);
    for _ in 0..150 {
        s.step();
    }
    s.h
}

#[test]
fn a_correct_store_always_passes() {
    for seed in 0..20_000 {
        let h = history(seed, Bug::None);
        if let Err(v) = judge(&h.events) {
            let events: Vec<String> = h.events.iter().map(|e| format!("{:?}", e.what)).collect();
            panic!("seed {seed}: {v:?}\n{}", events.join("\n"));
        }
    }
}

#[test]
fn every_broken_store_is_caught() {
    use Bug::*;
    let bugs: [(Bug, &[&str]); 13] = [
        (DropsFlushed, &["lost_flushed_write"]),
        (StaleRead, &["stale_read"]),
        (Garbage, &["garbage"]),
        (Foreign, &["future_or_foreign_write", "stale_read"]),
        (ServesLostCache, &["served_a_lost_cache"]),
        (StaleDrainOk, &["old_owner_published"]),
        (NoFence, &["future_or_foreign_write"]),
        (SnapshotMisses, &["copy_missed_write"]),
        (SnapshotFollows, &["copy_changed"]),
        (Unsettled, &["unsettled"]),
        (DetachForgets, &["lost_flushed_write"]),
        (RollbackTooFar, &["lost_flushed_write"]),
        (Reorders, &["stale_read"]),
    ];
    for (bug, kinds) in bugs {
        let found: std::collections::BTreeSet<String> = (0..3000).filter_map(|seed| judge(&history(seed, bug).events).err()).map(|v| v.kind).collect();
        println!("{bug:?}: {found:?}");
        assert!(kinds.iter().all(|k| found.contains(*k)), "{bug:?} must show {kinds:?}, showed {found:?}");
    }
}
