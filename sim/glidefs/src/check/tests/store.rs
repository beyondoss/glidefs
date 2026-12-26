//! A correct volume store in memory, driven by random operations, concurrent and crashing: every history of it must pass. Each [`Bug`] breaks one
//! promise in it, and the judge must find that some seed shows it.
use super::H;
use super::judge;
use crate::history::{Answer, DiskLeft, Page};
use crate::plan::{Control, Fill, Io, NodeId, Source, StepId, Vol};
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
    /// A replaced holder's detach clears the new owner's writer mark.
    StaleDetachClears,
    /// A replaced holder says it cut a snapshot.
    StaleSnapshotOk,
    /// A replaced holder's drain is refused, after it published what it had (#141, a late cut).
    LatePublish,
    /// A killed daemon loses the newest write of a page, answered or not (the open taken for one after a power loss).
    KillLoses,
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
            // The store gets what the disk holds, and keeps nothing older than the cover.
            self.store = self.disk.clone();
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
    /// A replaced holder's guest write, which lands in its own cache.
    StaleWrite { step: StepId, vol: Vol, node: NodeId, page: u32 },
    /// A drain, snapshot or detach of a replaced holder's instd, or of one being replaced.
    StaleCall { step: StepId, vol: Vol, node: NodeId, op: Control, answer: Option<Answer> },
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
            Open::StaleWrite { step, vol, node, page } => {
                let fence = self.bug != Bug::NoFence;
                if let Some(stale) = self.vols.get_mut(&vol).and_then(|v| v.stale.as_mut()).filter(|s| s.0 == node) {
                    stale.1[page as usize] = Page::Written(step);
                    stale.2 = true;
                    if !fence {
                        self.land(vol, page, Page::Written(step));
                    }
                }
                self.h.answer(step, Answer::Ok);
            }
            Open::StaleCall { step, vol, node, op, answer: None } => {
                let answer = Some(self.run_stale(step, vol, node, op));
                self.open.push(Open::StaleCall { step, vol, node, op, answer });
            }
            Open::StaleCall { step, answer: Some(answer), .. } => self.h.answer(step, answer),
        }
    }

    /// What dead node `node` had open as a replaced holder is never answered.
    fn forget_stale(&mut self, node: NodeId) {
        self.open.retain(|o| !matches!(o, Open::StaleWrite { node: n, .. } | Open::StaleCall { node: n, .. } if *n == node));
    }

    fn stale_call(&mut self, vol: Vol, node: NodeId) {
        let op = self.pick(&[Control::Drain, Control::Snapshot, Control::Detach]);
        let generation = self.vols[&vol].generation;
        self.h.stale();
        let step = self.h.call(node, vol, op, generation);
        self.open.push(Open::StaleCall { step, vol, node, op, answer: None });
    }

    /// The call takes effect. The holder's own, until the newer attach lands; a replaced one's publishes nothing and clears no mark but its own.
    fn run_stale(&mut self, step: StepId, vol: Vol, node: NodeId, op: Control) -> Answer {
        let refused = Answer::Refused { status: 409, code: "superseded".into() };
        let done = if op == Control::Snapshot { Answer::Snapshot(u64::from(step)) } else { Answer::Ok };
        let v = &self.vols[&vol];
        let writer = v.node == node && v.mark.is_some_and(|m| m.0 == node);
        let stale = v.stale.as_ref().filter(|s| s.0 == node).map(|s| (s.1.clone(), s.2));
        if let Some((pages, owes)) = stale {
            return match (self.bug, op) {
                (Bug::StaleDetachClears, Control::Detach) if !owes => {
                    self.vols.get_mut(&vol).expect("a volume").mark = None;
                    done
                }
                (Bug::StaleSnapshotOk, Control::Snapshot) => done,
                (Bug::LatePublish, Control::Drain) => {
                    (0..).zip(pages).for_each(|(p, value)| self.land(vol, p, value));
                    refused
                }
                (_, Control::Snapshot) => refused,
                (Bug::StaleDrainOk, _) => done,
                _ if owes => refused,
                _ => done,
            };
        }
        // Its own volume again, attached back since: the token fences what was sent before.
        if !writer {
            return refused;
        }
        let marks = self.marks(vol);
        self.cover(vol, &marks, true);
        if op == Control::Detach {
            self.vols.get_mut(&vol).expect("a volume").mark = None;
        }
        done
    }

    /// Another node asks for the volume with no takeover: admitted only over no writer's mark.
    fn try_attach(&mut self, vol: Vol) {
        let to = (self.vols[&vol].node + 1 + self.below(2) as u8) % 3;
        let generation = self.vols[&vol].generation + 1;
        if self.vols[&vol].mark.is_some() {
            return self.control(to, vol, Control::Attach { on: to }, generation, Answer::Refused { status: 409, code: "cache_lost".into() });
        }
        self.abandon(self.vols[&vol].node);
        self.reload(vol, to);
        let epoch = self.epochs[usize::from(to)];
        let v = self.vols.get_mut(&vol).expect("a volume");
        (v.generation, v.mark, v.stale) = (generation, Some((to, epoch)), None);
        self.control(to, vol, Control::Attach { on: to }, generation, Answer::Ok);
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
                let io = if zero { Io::Zero { page, pages: 1, trim: false, fua: false, cut: [0, 0] } } else { Io::Write { page, pages: 1, fua, fill: Fill::Own } };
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

    /// A replaced holder's guest and instd go on: its writes are its own.
    fn stale_guest(&mut self) {
        let Some((vol, node)) = self.vols.iter().find_map(|(v, x)| x.stale.as_ref().map(|s| (*v, s.0))) else { return };
        let page = self.below(PAGES as usize) as u32;
        match self.below(6) {
            0 | 1 => {
                self.h.stale();
                let step = self.h.send(node, vol, Io::Write { page, pages: 1, fua: false, fill: Fill::Own });
                self.open.push(Open::StaleWrite { step, vol, node, page });
            }
            2 => {
                let got = self.vols[&vol].stale.as_ref().expect("found above").1[page as usize];
                self.h.stale();
                let step = self.h.send(node, vol, Io::Read { page, pages: 1 });
                self.h.answer(step, Answer::Pages(vec![got]));
            }
            3 => {
                self.h.stale();
                let step = self.h.send(node, vol, Io::Flush);
                self.h.answer(step, Answer::Ok);
            }
            _ => self.stale_call(vol, node),
        }
    }

    /// Drop what a dead node had open: writes may have taken effect or not.
    fn abandon(&mut self, node: NodeId) {
        let vols = &self.vols;
        self.open.retain(|o| match o {
            Open::Write { vol, .. } | Open::Flush { vol, .. } | Open::Read { vol, .. } => vols[vol].node != node,
            Open::StaleWrite { .. } | Open::StaleCall { .. } => true,
        });
    }

    fn crash(&mut self, node: NodeId) {
        // A kill leaves the machine and its page cache: nothing moves.
        let killed = self.chance(2);
        self.abandon(node);
        self.forget_stale(node);
        self.h.down(node, if killed { DiskLeft::Whole } else { DiskLeft::SyncedAtLeast });
        let bug = self.bug;
        for v in self.vols.values_mut() {
            if v.stale.as_ref().is_some_and(|s| s.0 == node) {
                v.stale = None;
            }
            if v.node != node {
                continue;
            }
            for c in &mut v.pages {
                if killed {
                    if bug == Bug::KillLoses && c.disk.len() > 1 {
                        c.disk.pop();
                    }
                    continue;
                }
                c.fork_of_crash = c.disk.iter().map(|x| x.1).collect();
                let keep = self.rng.below(c.disk.len());
                c.disk.truncate(keep + 1);
                if bug == Bug::DropsFlushed
                    && let Some(old) = c.buried
                {
                    c.disk = vec![(0, old)];
                }
                if c.disk.len() > 1 && self.rng.below(8) == 0 {
                    // The newest write, which no flush covered, reached the disk in part.
                    c.disk.last_mut().expect("never empty").1 = Page::Torn;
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
            self.forget_stale(from);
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
        let sent = self.h.call(to, vol, attach, generation);
        if !lose_disk {
            // The old holder has not been told, and its calls overlap the attach.
            for _ in 0..self.below(6) {
                if self.chance(3) {
                    self.stale_call(vol, from);
                } else {
                    self.progress();
                }
            }
        }
        self.reload(vol, to);
        let epoch = self.epochs[usize::from(to)];
        let v = self.vols.get_mut(&vol).expect("a volume");
        v.generation = generation;
        v.mark = Some((to, epoch));
        v.stale = stale;
        self.h.answer(sent, Answer::Ok);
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
                    _ if self.chance(2) => self.try_attach(vol),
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
    let bugs: [(Bug, &[&str]); 17] = [
        (DropsFlushed, &["lost_flushed_write"]),
        (KillLoses, &["lost_acked_write"]),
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
        (StaleDetachClears, &["served_a_lost_cache"]),
        (StaleSnapshotOk, &["old_owner_published"]),
        (LatePublish, &["future_or_foreign_write", "stale_read"]),
    ];
    for (bug, kinds) in bugs {
        let found: std::collections::BTreeSet<String> = (0..3000).filter_map(|seed| judge(&history(seed, bug).events).err()).map(|v| v.kind).collect();
        println!("{bug:?}: {found:?}");
        assert!(kinds.iter().all(|k| found.contains(*k)), "{bug:?} must show {kinds:?}, showed {found:?}");
    }
}
