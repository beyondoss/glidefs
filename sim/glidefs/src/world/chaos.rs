//! Faults. Each takes effect when its step runs and heals by itself on a thread of its own, so that they overlap: the node counts what holds it
//! off, stopped or full, and the last to end heals.
use super::World;
use crate::history::{DiskLeft, What};
use crate::plan::{Door, DoorKind, Fault, Heads, LinkFault, NodeId, READS_FAIL, Side, StepId, Store};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

pub fn inject(world: &Arc<World>, step: StepId, fault: Fault) {
    let skipped = || world.history.push(What::Skipped { step });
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
            if world.cloud.heads() == Heads::S3 && store != Store::Both && matches!(what, LinkFault::Down | LinkFault::Slow { .. }) {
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

/// The store's two doors, of those a node says for itself ([`simos::Door::Own`]).
pub const SENT: simos::Door = simos::Door::Own(0);
pub const ANSWERED: simos::Door = simos::Door::Own(1);

/// [`inject`] when `door` is next come to, on a thread of the world's, with the thread that came to it held there meanwhile.
pub fn at_door(world: &Arc<World>, step: StepId, fault: Fault, door: Door) {
    let what = match door.what {
        DoorKind::Sync => simos::Door::Sync,
        DoorKind::Rename => simos::Door::Rename,
        DoorKind::Unlink => simos::Door::Unlink,
        DoorKind::Truncate => simos::Door::Truncate,
        DoorKind::Write => simos::Door::Write,
        DoorKind::StoreSent => SENT,
        DoorKind::StoreAnswered => ANSWERED,
    };
    let node = u32::from(door.node);
    let procs = match world.nodes.len() {
        nodes if usize::from(door.node) < nodes => node * 1000..(node + 1) * 1000,
        nodes if usize::from(door.node) == nodes => super::gc::PROC..u32::MAX,
        _ => return world.history.push(What::Skipped { step }),
    };
    let trap = simos::arm(procs, what, door.side == Side::After, door.nth);
    let theirs = Arc::clone(world);
    let waits = std::thread::spawn(move || {
        if trap.wait() {
            inject(&theirs, step, fault);
            trap.release();
        } else {
            theirs.history.push(What::Skipped { step });
        }
    });
    world.healers.lock().expect("the world's threads do not die").push(waits);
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
