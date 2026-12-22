//! How often each rare situation truly happened in a story. One that stays at zero over many seeds is a hole in the simulator, and says more
//! than line coverage.
use crate::history::{Answer, Boot, DiskLeft, Event, Request, Token, What};
use crate::plan::{Control, Fault, Io, NodeId, StepId, Vol};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

/// Every situation, so a zero shows.
const SITUATIONS: [&str; 20] = [
    "attach answered cache_lost",
    "loss accepted",
    "refused as superseded or fenced",
    "crash with unflushed writes",
    "crash during a write",
    "crash during a flush",
    "crash during a call",
    "crash during an attach",
    "power loss",
    "disk lost",
    "write racing a snapshot",
    "write racing a fork",
    "takeover from a live owner",
    "takeover from a stalled owner",
    "superseded owner acked a write",
    "purged name created again",
    "handoff reached a new boot",
    "handoff without a new boot",
    "gc deleted something",
    "no answer in time",
];

#[derive(Default)]
struct Seen {
    counts: BTreeMap<&'static str, u32>,
    /// Writes and calls sent and not answered.
    ios: BTreeMap<StepId, (Boot, Vol, Io)>,
    calls: BTreeMap<(StepId, u32), (Boot, Vol, Control, Request, Token)>,
    /// Volumes with acknowledged writes no flush covers, by the boot that took them.
    dirty: BTreeSet<(Boot, Vol)>,
    /// Where each volume was last attached, and at what token.
    owner: BTreeMap<Vol, (Boot, Token)>,
    stalled: BTreeMap<NodeId, Duration>,
    handoff: BTreeSet<NodeId>,
    purged: BTreeSet<Vol>,
}

impl Seen {
    fn hit(&mut self, what: &'static str) {
        *self.counts.get_mut(what).expect("a listed situation") += 1;
    }

    fn down(&mut self, boot: Boot, disk: DiskLeft) {
        match disk {
            DiskLeft::Whole => {}
            DiskLeft::SyncedAtLeast => self.hit("power loss"),
            DiskLeft::Nothing => self.hit("disk lost"),
        }
        if self.dirty.iter().any(|(b, _)| *b == boot) {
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
        self.ios.retain(|_, i| i.0 != boot);
        self.calls.retain(|_, c| c.0 != boot);
        self.dirty.retain(|(b, _)| *b != boot);
    }

    fn answered(&mut self, step: StepId, call: u32, answer: &Answer) {
        if *answer == Answer::TimedOut {
            self.hit("no answer in time");
        }
        let ok = matches!(answer, Answer::Ok | Answer::Pages(_) | Answer::Snapshot(_));
        if let Some((boot, vol, _, request, token)) = self.calls.remove(&(step, call)) {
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
                    if request == Request::Create && self.purged.remove(&vol) {
                        self.hit("purged name created again");
                    }
                    self.owner.insert(vol, (boot, token));
                }
                Request::Detach | Request::Purge => {
                    self.owner.remove(&vol);
                    self.dirty.retain(|d| *d != (boot, vol));
                    if request == Request::Purge {
                        self.purged.insert(vol);
                    }
                }
                Request::Rollback => self.hit("loss accepted"),
                _ => {}
            }
        } else if let Some((boot, vol, io)) = self.ios.remove(&step).filter(|_| ok) {
            match io {
                Io::Write { .. } | Io::Zero { .. } => {
                    if self.owner.get(&vol).is_some_and(|(o, _)| o.node != boot.node) {
                        self.hit("superseded owner acked a write");
                    }
                    if !matches!(io, Io::Write { fua: true, .. }) {
                        self.dirty.insert((boot, vol));
                    }
                }
                Io::Flush => {
                    self.dirty.remove(&(boot, vol));
                }
                Io::Read { .. } => {}
            }
        }
    }

    fn see(&mut self, e: &Event) {
        match &e.what {
            What::Io { step, vol, on, io } => {
                if matches!(io, Io::Write { .. } | Io::Zero { .. }) {
                    if self.calls.values().any(|c| c.1 == *vol && c.3 == Request::Snapshot) {
                        self.hit("write racing a snapshot");
                    }
                    if self.calls.values().any(|c| matches!(c.2, Control::Fork { from: crate::plan::Source::Volume(s), .. } if s == *vol)) {
                        self.hit("write racing a fork");
                    }
                }
                self.ios.insert(*step, (*on, *vol, *io));
            }
            What::Control { step, call, vol, on, op, request, token } => {
                if let (Control::Takeover { .. }, Request::Attach, Some(&(old, _))) = (op, request, self.owner.get(vol))
                    && old.node != on.node
                {
                    let stalled = self.stalled.get(&old.node).is_some_and(|&until| e.at < until);
                    self.hit(if stalled { "takeover from a stalled owner" } else { "takeover from a live owner" });
                }
                self.calls.insert((*step, *call), (*on, *vol, *op, *request, *token));
            }
            What::Answer { step, call, answer } => self.answered(*step, *call, answer),
            What::Skipped { step } => {
                self.ios.remove(step);
            }
            What::Fault { fault: Fault::Stall { node, for_ms }, .. } => {
                self.stalled.insert(*node, e.at + Duration::from_millis(u64::from(*for_ms)));
            }
            What::Fault { fault: Fault::Handoff { node }, .. } => {
                self.handoff.insert(*node);
            }
            // A node that dies first restarts for that, not because it was handed over.
            What::Fault { fault: Fault::Kill { node, .. } | Fault::PowerLoss { node, .. } | Fault::LoseDisk { node, .. }, .. } => {
                self.handoff.remove(node);
            }
            What::Fault { .. } | What::NotSimulated { .. } | What::Settled | What::Stored { .. } => {}
            What::Up(boot) => {
                if self.handoff.remove(&boot.node) {
                    self.hit("handoff reached a new boot");
                }
            }
            What::Down { boot, disk } => self.down(*boot, *disk),
            What::GcPass { deleted, .. } => {
                if *deleted > 0 {
                    self.hit("gc deleted something");
                }
            }
        }
    }
}

pub fn reach(history: &[Event]) -> BTreeMap<&'static str, u32> {
    let mut seen = Seen { counts: SITUATIONS.into_iter().map(|s| (s, 0)).collect(), ..Seen::default() };
    history.iter().for_each(|e| seen.see(e));
    for _ in 0..seen.handoff.len() {
        seen.hit("handoff without a new boot");
    }
    seen.counts
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_crash_is_counted_by_what_it_cut() {
        let boot = Boot { node: 0, boot: 1 };
        let w = Io::Write { page: 0, pages: 1, fua: false, fill: crate::plan::Fill::Own };
        let history: Vec<Event> = [
            What::Io { step: 1, vol: 0, on: boot, io: w },
            What::Answer { step: 1, call: 0, answer: Answer::Ok },
            What::Io { step: 2, vol: 0, on: boot, io: Io::Flush },
            What::Down { boot, disk: DiskLeft::SyncedAtLeast },
        ]
        .into_iter()
        .map(|what| Event { at: Duration::ZERO, what })
        .collect();
        let seen: Vec<_> = reach(&history).into_iter().filter(|(_, n)| *n > 0).collect();
        assert_eq!(seen, [("crash during a flush", 1), ("crash with unflushed writes", 1), ("power loss", 1)]);
    }
}
