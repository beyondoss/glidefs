//! Faults. Each takes effect when its step runs and heals by itself on a thread of its own, so that they overlap: the node counts what holds it
//! off, stopped or full, and the last to end heals.
use super::World;
use crate::history::{DiskLeft, What};
use crate::plan::{Fault, Heads, LinkFault, NodeId, READS_FAIL, StepId, Store};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

pub fn inject(world: &Arc<World>, step: StepId, fault: Fault) {
    let skipped = || world.history.push(What::Skipped { step, why: "the fault has no target: no such node, or nothing of it runs".into() });
    let record = || world.history.push(What::Fault { step, fault });
    let node = |id: NodeId| world.nodes.get(usize::from(id)).map(Arc::clone);
    let collector = |id: NodeId| usize::from(id) == world.nodes.len();
    match fault {
        // A run is one process that cron starts again, so a kill has no `down_ms` to wait out.
        Fault::Kill { node: id, .. } if collector(id) => {
            if world.collector.kill() {
                record();
            } else {
                skipped();
            }
        }
        Fault::Stall { node: id, for_ms } if collector(id) => {
            let procs = world.collector.stall();
            if procs.is_empty() {
                return skipped();
            }
            record();
            world.later(for_ms, move |_| super::gc::Collector::resume(&procs));
        }
        Fault::Kill { node: id, down_ms } | Fault::PowerLoss { node: id, down_ms } | Fault::LoseDisk { node: id, down_ms, .. } => {
            let Some(n) = node(id) else { return skipped() };
            record();
            if matches!(fault, Fault::LoseDisk { keeps_holder: false, .. }) {
                n.new_holder();
            }
            n.power_off(match fault {
                Fault::PowerLoss { .. } => DiskLeft::SyncedAtLeast,
                Fault::LoseDisk { .. } => DiskLeft::Nothing,
                _ => DiskLeft::Whole,
            });
            world.later(down_ms, move |_| n.power_on());
        }
        Fault::Stall { node: id, for_ms } => {
            let Some(n) = node(id) else { return skipped() };
            record();
            n.pause();
            world.later(for_ms, move |_| n.unpause());
        }
        Fault::DiskFull { node: id, for_ms } => {
            let Some(n) = node(id) else { return skipped() };
            record();
            n.fill_disk();
            world.later(for_ms, move |_| n.free_disk());
        }
        Fault::FailSyncs { node: id, n } => {
            let Some(node) = node(id) else { return skipped() };
            record();
            node.fail_syncs(u32::from(n));
        }
        // Both take their time under the guests, beside the faults that follow.
        Fault::Stop { node: id } | Fault::Handoff { node: id } => {
            let Some(n) = node(id).filter(|n| n.boot().is_some()) else { return skipped() };
            record();
            let handoff = matches!(fault, Fault::Handoff { .. });
            world.later(0, move |_| if handoff { n.handoff() } else { n.stop() });
        }
        Fault::KillSuccessor { node: id } => match node(id).filter(|n| n.kill_successor()) {
            Some(_) => record(),
            None => skipped(),
        },
        Fault::FailReads { node: id, n: count } => {
            let Some(n) = node(id) else { return skipped() };
            record();
            n.fail_reads(u32::from(count));
            world.later(READS_FAIL.as_millis().try_into().expect("seconds"), move |_| n.end_failing_reads());
        }
        Fault::FlipBits { node: id, n: count } => {
            let Some(n) = node(id) else { return skipped() };
            record();
            n.flip_bits(u32::from(count));
        }
        Fault::ClockSkew { node: id, ms } => {
            let Some(n) = node(id) else { return skipped() };
            record();
            n.skew_clock(ms);
        }
        // The newest fault on a side of a link is the one it has; an older one's end does not heal it.
        Fault::Link { node: id, store, what, for_ms } => {
            let Some(line) = world.lines.get(usize::from(id)) else { return skipped() };
            // S3 heads are keys on the objects' own service: it can fail them one request at a time, but has no endpoint of theirs to be down or slow.
            if world.cloud.heads() == Heads::S3 && store != Store::Both && matches!(what, LinkFault::Down | LinkFault::Slow { .. } | LinkFault::Narrow { .. }) {
                return skipped();
            }
            record();
            let sides = [Store::Objects, Store::Heads].into_iter().zip(0..).filter(|(side, _)| store == Store::Both || store == *side);
            let mine: Vec<_> = sides.map(|(side, i)| (side, i, line.newest[i].fetch_add(1, Ordering::Relaxed) + 1)).collect();
            line.link.set(store, Some(what));
            world.later(for_ms, move |w| {
                let line = &w.lines[usize::from(id)];
                for (side, i, mine) in mine {
                    if line.newest[i].load(Ordering::Relaxed) == mine {
                        line.link.set(side, None);
                    }
                }
            });
        }
    }
}

impl World {
    /// Run `end` after `ms`, on a thread of the world's.
    fn later(self: &Arc<Self>, ms: u32, end: impl FnOnce(&World) + Send + 'static) {
        let world = Arc::clone(self);
        let healer = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(u64::from(ms)));
            end(&world);
        });
        self.healers.lock().expect("the world's threads do not die").push(healer);
    }

    /// Wait until every fault has run its time.
    pub fn healed(&self) {
        loop {
            let next = self.healers.lock().expect("the world's threads do not die").pop();
            let Some(healer) = next else { break };
            healer.join().expect("a fault ends");
        }
    }
}
