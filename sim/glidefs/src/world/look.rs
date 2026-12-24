//! The last look, after `Settled`: the volumes still work where they are, and what they, their snapshots and the bases hold is what the store holds.
//!
//! A volume that was lost in the store still reads right from the cache of the node that wrote it, and a node's clean cache is shared by content
//! (`block/cache.rs`). So every read that judges the store is by a spare node whose disk and memory are new for that one volume.
//!
//! All of it goes through the caller and the guest as a plan's steps do, with step ids after the plan's, so the rules need no case for it.
use super::{DEADLINE, World, gc};
use crate::history::{DiskLeft, PAGE};
use crate::plan::{Act, Control, Fill, Io, NodeId, Plan, Source, Step, StepId, VOLUME_PAGES, Vol};
use glidefs::config::NbdConfig;
use std::collections::BTreeSet;

/// The most one read asks for, and how much the write that shows a volume works writes.
const LOOK_PAGES: u32 = 256;
const LOOK_WRITE: u32 = 4;
/// The unit GlideFS stores, in pages. A write to any page of a block flushes the whole block anew from the writer's cache.
const BLOCK_PAGES: u32 = (NbdConfig::DEFAULT_BLOCK_SIZE / PAGE) as u32;

impl World {
    /// `free`: the first step id the settle has not used.
    pub(super) fn look(&self, plan: &Plan, free: StepId) {
        let mut look = Look::new(self, plan, free);
        let worked = look.where_it_is();
        look.as_stored(&worked);
    }
}

struct Look<'a> {
    world: &'a World,
    plan: &'a Plan,
    step: StepId,
}

impl<'a> Look<'a> {
    fn new(world: &'a World, plan: &'a Plan, free: StepId) -> Look<'a> {
        Look { world, plan, step: free - 1 }
    }

    /// What the store holds: every volume, snapshot and base is read on the spare. Then only the bases are left.
    fn as_stored(&mut self, worked: &BTreeSet<Vol>) {
        let volumes = self.world.control.live();
        for &vol in &volumes {
            self.control(vol, Control::Detach);
        }
        // What the detaches left is garbage by now or never: a collector that takes too much is seen by the reads, one that takes too little by fsck.
        gc::until_quiet(self.world, 1);
        // Copies first: a volume's snapshots go with it.
        self.copies();
        for vol in volumes {
            self.moved(vol, !worked.contains(&vol));
        }
        gc::until_quiet(self.world, 2);
    }

    fn control(&mut self, vol: Vol, op: Control) {
        self.step += 1;
        let step = Step { id: self.step, gap_ms: 0, act: Act::Control(vol, op), when: None };
        self.world.control.step(self.world, &step, vol, op);
    }

    fn guest(&mut self, node: NodeId, vol: Vol, io: Io) {
        if let Some(node) = self.world.node(node) {
            self.step += 1;
            self.world.guest(node, self.step, vol, io);
        }
    }

    /// Each attached volume takes a write, a flush and a read of it, and is read back from the node that has been serving it.
    fn where_it_is(&mut self) -> BTreeSet<Vol> {
        let mut worked = BTreeSet::new();
        for vol in self.world.control.live() {
            let Some(node) = self.world.control.attached(vol) else { continue };
            // An export no daemon serves has no size, and its guest still calls.
            let size = self.size(node, vol).unwrap_or(VOLUME_PAGES);
            let wrote = written(self.plan, &[vol]);
            self.work(node, vol, &wrote, size);
            self.read(node, vol, &wrote, size);
            worked.insert(vol);
        }
        worked
    }

    fn size(&self, node: NodeId, vol: Vol) -> Option<u32> {
        self.world.node(node)?.volume_pages(vol, DEADLINE)
    }

    /// A write to a block the story wrote nothing in. In one it did, the flush would store the block's other pages again from this node's cache,
    /// and hide that the store had lost them.
    fn work(&mut self, node: NodeId, vol: Vol, wrote: &[(u32, u32)], size: u32) {
        let last = (size.saturating_sub(LOOK_WRITE), size);
        let untouched = |p: u32| wrote.iter().chain([&last]).all(|&(from, to)| p + BLOCK_PAGES <= from || p >= to);
        let page = (0..size / BLOCK_PAGES).map(|b| b * BLOCK_PAGES).find(|&p| untouched(p)).unwrap_or(0);
        self.guest(node, vol, Io::Write { page, pages: LOOK_WRITE, fua: false, fill: Fill::Own });
        self.guest(node, vol, Io::Flush);
        self.guest(node, vol, Io::Read { page, pages: LOOK_WRITE });
    }

    /// Each range the story wrote, and the last pages, which most plans leave untouched and which must still read zeros. The whole volume would
    /// cost a scheduling step for every block of it.
    fn read(&mut self, node: NodeId, vol: Vol, wrote: &[(u32, u32)], size: u32) {
        let last = (size.saturating_sub(LOOK_WRITE), size);
        for (from, to) in merged(wrote.iter().copied().chain([last]).map(|(from, to)| (from, to.min(size)))) {
            for page in (from..to).step_by(LOOK_PAGES as usize) {
                self.guest(node, vol, Io::Read { page, pages: LOOK_PAGES.min(to - page) });
            }
        }
    }

    /// The spare as a machine that has never seen a volume. Its id, after the plan's nodes and the collector's link, is no fault's target.
    fn spare(&self) -> NodeId {
        let spare = &self.world.spare;
        if spare.boot().is_some() {
            spare.power_off(DiskLeft::Nothing);
            spare.power_on();
        } else {
            spare.start();
        }
        // One that does not come up stays without an `Up`, and nothing is asked of it: the rules see volumes that were never worked.
        spare.wait_up(DEADLINE);
        spare.id
    }

    /// Fork every snapshot and base under a number the plan does not use, and read each as a volume is read.
    fn copies(&mut self) {
        let used: BTreeSet<Vol> = self.plan.steps.iter().filter_map(|s| vol_of(&s.act)).collect();
        let mut free = (0..=Vol::MAX).rev().filter(|v| !used.contains(v));
        for from in self.world.control.copies() {
            let Some(vol) = free.next() else { break };
            let on = self.spare();
            self.control(vol, Control::Fork { on, from });
            if self.world.control.attached(vol) != Some(on) {
                continue;
            }
            if let Some(size) = self.size(on, vol) {
                let wrote = written(self.plan, &sources(self.plan, from));
                self.read(on, vol, &wrote, size);
                self.let_go(vol);
            }
        }
    }

    /// Attach `vol` on the spare and read it. A holder that is gone is taken over, and a `cache_lost` accepted: the data rule knows what that may
    /// cost. Then it goes, with its snapshots; one that could not be attached stays, for the rules to see that it was never worked.
    fn moved(&mut self, vol: Vol, work: bool) {
        let to = self.spare();
        self.control(vol, Control::Takeover { to, accept_loss: true });
        if self.world.control.attached(vol) != Some(to) {
            return;
        }
        let Some(size) = self.size(to, vol) else { return };
        let wrote = written(self.plan, &[vol]);
        self.read(to, vol, &wrote, size);
        if work {
            self.work(to, vol, &wrote, size);
        }
        for from in self.world.control.copies() {
            if let Source::Snapshot(of, nth) = from
                && of == vol
            {
                self.control(vol, Control::DeleteSnapshot { nth });
            }
        }
        self.let_go(vol);
    }

    fn let_go(&mut self, vol: Vol) {
        self.control(vol, Control::Detach);
        self.control(vol, Control::Purge);
    }
}

fn vol_of(act: &Act) -> Option<Vol> {
    match act {
        Act::Guest(v, _) | Act::Control(v, _) | Act::Stale(v, _) => Some(*v),
        Act::Gc { .. } | Act::Bless { .. } | Act::AbandonBless { .. } | Act::Chaos(_) => None,
    }
}

/// The volumes whose pages a copy of `from` may hold.
fn sources(plan: &Plan, from: Source) -> Vec<Vol> {
    match from {
        Source::Volume(of) | Source::Snapshot(of, _) => vec![of],
        Source::Base(base) => plan
            .steps
            .iter()
            .filter_map(|s| match s.act {
                Act::Control(v, Control::Promote { base: b, .. }) if b == base => Some(v),
                _ => None,
            })
            .collect(),
    }
}

/// The ranges, `(from, to)`, that the story wrote to any of `vols` or to what they were forked from. More than one volume holds is only more reads.
fn written(plan: &Plan, vols: &[Vol]) -> Vec<(u32, u32)> {
    let mut all: BTreeSet<Vol> = vols.iter().copied().collect();
    let mut todo = vols.to_vec();
    while let Some(vol) = todo.pop() {
        for s in &plan.steps {
            if let Act::Control(v, Control::Fork { from, .. }) = s.act
                && v == vol
            {
                todo.extend(sources(plan, from).into_iter().filter(|v| all.insert(*v)));
            }
        }
    }
    // What a blessed image holds, should any of them come from one.
    let images = plan.steps.iter().filter_map(|s| match s.act {
        Act::Bless { image, .. } => Some(image),
        _ => None,
    });
    let images = images.flat_map(crate::history::image_pages).map(|page| (page, page + 1));
    let writes = plan.steps.iter().filter_map(|s| {
        let (v, io) = match s.act {
            Act::Guest(v, io) | Act::Stale(v, crate::plan::Stale::Io(io)) => (v, io),
            _ => return None,
        };
        match io {
            Io::Write { page, pages, .. } | Io::Zero { page, pages, .. } if all.contains(&v) => Some((page, page.saturating_add(pages))),
            _ => None,
        }
    });
    merged(images.chain(writes))
}

/// `ranges` in order, with none empty and none touching.
fn merged(ranges: impl Iterator<Item = (u32, u32)>) -> Vec<(u32, u32)> {
    let mut ranges: Vec<_> = ranges.filter(|(from, to)| from < to).collect();
    ranges.sort_unstable();
    let mut out: Vec<(u32, u32)> = Vec::new();
    for (from, to) in ranges {
        match out.last_mut() {
            Some((_, end)) if from <= *end => *end = to.max(*end),
            _ => out.push((from, to)),
        }
    }
    out
}

#[cfg(test)]
#[path = "look_tests.rs"]
mod tests;
