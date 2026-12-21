//! How often each rare situation truly happened in a story. One that stays at zero over many seeds is a hole in the simulator, and says more
//! than line coverage.
use crate::history::{Answer, Boot, DiskLeft, Event, Token, What};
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
    calls: BTreeMap<(StepId, u32), (Boot, Vol, Control, Token)>,
    /// Volumes with acknowledged writes no flush covers, by the boot that took them.
    dirty: BTreeSet<(Boot, Vol)>,
    /// Where each volume was last attached, and at what token.
    owner: BTreeMap<Vol, (Boot, Token)>,
    stalled: BTreeMap<NodeId, Duration>,
    handoff: BTreeSet<NodeId>,
    purged: BTreeSet<Vol>,
    cache_lost: BTreeSet<StepId>,
}

impl Seen {
    fn hit(&mut self, what: &'static str) {
        *self.counts.get_mut(what).expect("a listed situation") += 1;
    }

    /// Whether a call of `op`'s kind is in flight on `vol`.
    fn calling(&self, vol: Vol, is: fn(&Control) -> bool) -> bool {
        self.calls.values().any(|(_, v, op, _)| *v == vol && is(op))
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
        let calls: Vec<Control> = self.calls.values().filter(|c| c.0 == boot).map(|c| c.2).collect();
        if !calls.is_empty() {
            self.hit("crash during a call");
        }
        if calls.iter().any(|op| matches!(op, Control::Attach { .. } | Control::Takeover { .. })) {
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
        if let Some((boot, vol, op, token)) = self.calls.remove(&(step, call)) {
            match answer {
                Answer::Refused { code, .. } if code == "cache_lost" => {
                    self.hit("attach answered cache_lost");
                    self.cache_lost.insert(step);
                }
                Answer::Refused { code, .. } if code == "superseded" || code.starts_with("attach rejected") || code.ends_with("(fenced)") => {
                    self.hit("refused as superseded or fenced");
                }
                _ => {}
            }
            if !ok {
                return;
            }
            if self.cache_lost.remove(&step) {
                self.hit("loss accepted");
                return;
            }
            if matches!(op, Control::Create { .. } | Control::Fork { .. }) && self.purged.remove(&vol) {
                self.hit("purged name created again");
            }
            match op {
                Control::Create { .. } | Control::Fork { .. } | Control::Attach { .. } | Control::Takeover { .. } => {
                    self.owner.insert(vol, (boot, token));
                }
                Control::Detach | Control::Purge => {
                    self.owner.remove(&vol);
                    self.dirty.retain(|d| *d != (boot, vol));
                    if op == Control::Purge {
                        self.purged.insert(vol);
                    }
                }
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
                    if self.calling(*vol, |op| *op == Control::Snapshot) {
                        self.hit("write racing a snapshot");
                    }
                    if self.calls.values().any(|c| matches!(c.2, Control::Fork { from: crate::plan::Source::Volume(s), .. } if s == *vol)) {
                        self.hit("write racing a fork");
                    }
                }
                self.ios.insert(*step, (*on, *vol, *io));
            }
            What::Control { step, call, vol, on, op, token } => {
                if let (Control::Takeover { .. }, Some(&(old, _))) = (op, self.owner.get(vol))
                    && old.node != on.node
                {
                    let stalled = self.stalled.get(&old.node).is_some_and(|&until| e.at < until);
                    self.hit(if stalled { "takeover from a stalled owner" } else { "takeover from a live owner" });
                }
                self.calls.insert((*step, *call), (*on, *vol, *op, *token));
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
            What::Fault { .. } | What::Settled => {}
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
        let w = Io::Write { page: 0, pages: 1, fua: false };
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
