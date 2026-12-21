//! Nothing hangs, and every refusal is one the API names, given when it may be.
//!
//! **Answered in time.** A call is answered within what its caller waits (`Control::within`, `IO_WITHIN`) if its node stays up and is healthy from
//! the send until that deadline. A node is unhealthy while its link to the store, its disk or its daemon is faulted, and for `RECOVERY` after
//! (`Fault::FailSyncs`: until its next boot, because a failed sync is not forgotten). A `Slow` link shorter than a head write's 10 s bound
//! (`metastore/objects.rs`, `HEAD_WRITE_TIMEOUT`) costs only its own time. Clock skew excuses nothing.
//!
//! **Refusals.** A 4xx or 507 states a fact about the volume, so bad weather does not excuse it: it is legal only under its condition below
//! (`block/api.rs`, `handle_request` and `create_or_attach_volume`). A 500 or 503 is also legal on an unhealthy node. The conditions read only
//! what was asked and answered, and err towards legal where the history cannot tell.
//!
//! | Status, code | Legal when |
//! |---|---|
//! | 409 `cache_lost` | the writer mark may be on another node, or on a disk that was lost. Never for a node's own mark (#436) |
//! | 409 `superseded`, `(fenced)`, `attach rejected` | a newer token, or another node's equal one, was sent before (a rollback raises it too) |
//! | 409 `stale_record`, 404/410 `lineage_lost` | the volume was purged, or no create of it was answered Ok |
//! | 409 `still_attached` | the node may hold the volume |
//! | 409 `name_exists` | an earlier create of the name has no Ok |
//! | 409 `restore in place` | a fork of a volume's own snapshot |
//! | 409 `fork_source_not_held` | the node is not certain to hold the source |
//! | 409 `base ... already exists` | the base was promoted before |
//! | 409 `owner_closed`, `expect_mismatch` | an owner's close or a purge came first |
//! | 404 `Export ... not found` | the node is not certain to hold the volume |
//! | 404 `source_not_found`, `manifest_missing`, `snapshot ... not found` | the source is not certain to exist |
//! | 503 `still completing`, `retry_later` | an earlier call for the volume (or the fork's source) has no verdict |
//! | 500 `being resized`, `being detached` | likewise |
//! | 500 `fork source ... changed`, `Drain incomplete` | the source was purged or its snapshot deleted; a write raced the drain |
//! | 400, 507, anything else | never: an honest caller sends nothing malformed, and there is no ublk to fill |
//!
//! A guest I/O error is legal on an unhealthy node, on a superseded one, past the volume's size, or while a call that moves the volume runs.
//! After `Settled` every fault is healed, so nothing is excused, and every live volume must have been written, flushed and read.
use super::{Rule, Violation};
use crate::history::{Answer, Boot, DiskLeft, Event, Token, What};
use crate::plan::{Control, Fault, IO_WITHIN, Io, LinkFault, NodeId, RECOVERY, Source, StepId, VOLUME_PAGES, Vol};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

#[derive(Default)]
pub struct Progress {
    /// When each node was unhealthy.
    sick: BTreeMap<NodeId, Vec<(Duration, Duration)>>,
    dead: BTreeSet<Boot>,
    calls: BTreeMap<(StepId, u32), Call>,
    ios: BTreeMap<StepId, Guest>,
    vols: BTreeMap<Vol, State>,
    promoted: BTreeSet<u8>,
    settled: bool,
}

#[derive(Clone, Copy)]
struct Call {
    at: Duration,
    on: Boot,
    vol: Vol,
    op: Control,
    token: Token,
}

#[derive(Clone, Copy)]
struct Guest {
    at: Duration,
    on: Boot,
    vol: Vol,
    io: Io,
    /// `State::moves` when it was sent.
    moves: u32,
}

#[derive(Default)]
struct State {
    /// The newest token each node was sent in a call that attaches.
    sent: BTreeMap<NodeId, Token>,
    top: Token,
    /// The nodes whose cache the head's writer mark may name, and whether that disk was lost.
    mark: BTreeSet<NodeId>,
    lost: bool,
    /// The boot that certainly serves the volume.
    holder: Option<Boot>,
    /// A create was answered Ok and no purge may have taken it away.
    live: bool,
    purged: bool,
    snapshots: u32,
    snapshot_deleted: bool,
    closed: bool,
    /// A call was cut off, timed out or failed: the daemon may still be at it.
    unresolved: bool,
    /// Counts the sends and answers of calls that move or resize the volume.
    moves: u32,
    grown: u32,
    /// The control lane's last step, its act, and whether every call of it was answered Ok.
    step: Option<(StepId, Control, bool)>,
    cache_lost_step: Option<StepId>,
    refused_after_settle: bool,
    wrote: bool,
    flushed: bool,
    read: bool,
}

/// Whether the act's calls attach the volume where they are sent.
fn attaches(op: Control) -> bool {
    matches!(op, Control::Create { .. } | Control::Fork { .. } | Control::Attach { .. } | Control::Takeover { .. } | Control::Resize { .. })
}

/// Whether guest I/O may fail while the act runs.
fn moves(op: Control) -> bool {
    !matches!(op, Control::Snapshot | Control::Drain | Control::DeleteSnapshot { .. })
}

impl State {
    /// The lane's previous step is over: if it was a detach that succeeded whole, the volume was drained and its mark cleared.
    fn finish_step(&mut self) {
        if let Some((_, Control::Detach, true)) = self.step.take() {
            self.mark.clear();
            self.lost = false;
        }
    }
}

impl Progress {
    fn healthy(&self, node: NodeId, from: Duration, to: Duration) -> bool {
        self.sick.get(&node).is_none_or(|s| s.iter().all(|&(a, b)| b < from || a > to))
    }

    fn fault(&mut self, at: Duration, fault: Fault) {
        let (node, lasts) = match fault {
            Fault::Link { node, what, for_ms } => {
                let lasts = Duration::from_millis(u64::from(for_ms));
                let extra = match what {
                    LinkFault::Slow { ms } if ms < 10_000 => Duration::from_millis(u64::from(ms)),
                    _ => RECOVERY,
                };
                (node, lasts + extra)
            }
            Fault::Stall { node, for_ms } | Fault::DiskFull { node, for_ms } => (node, Duration::from_millis(u64::from(for_ms)) + RECOVERY),
            Fault::Handoff { node } => (node, RECOVERY),
            Fault::FailSyncs { node, .. } => (node, Duration::MAX),
            Fault::Kill { .. } | Fault::PowerLoss { .. } | Fault::LoseDisk { .. } | Fault::ClockSkew { .. } => return,
        };
        self.sick.entry(node).or_default().push((at, at.saturating_add(lasts)));
    }

    fn up(&mut self, at: Duration, boot: Boot) {
        for (_, to) in self.sick.entry(boot.node).or_default() {
            if *to == Duration::MAX {
                *to = at;
            }
        }
    }

    fn down(&mut self, boot: Boot, disk: DiskLeft) {
        self.dead.insert(boot);
        for c in self.calls.values().filter(|c| c.on == boot) {
            let v = self.vols.entry(c.vol).or_default();
            v.unresolved = true;
            if attaches(c.op) {
                v.mark.insert(boot.node);
            }
        }
        for v in self.vols.values_mut() {
            if v.holder == Some(boot) {
                v.holder = None;
            }
            v.lost |= disk == DiskLeft::Nothing && v.mark.contains(&boot.node);
        }
    }

    fn control(&mut self, step: StepId, call: u32, c: Call) {
        let v = self.vols.entry(c.vol).or_default();
        if v.step.is_none_or(|(s, ..)| s != step) {
            v.finish_step();
            v.step = Some((step, c.op, true));
        }
        if attaches(c.op) {
            let sent = v.sent.entry(c.on.node).or_default();
            *sent = (*sent).max(c.token);
            v.top = v.top.max(c.token);
            if v.holder.is_some_and(|h| h != c.on) {
                v.holder = None;
            }
        }
        match c.op {
            Control::Detach => v.holder = None,
            Control::Purge => {
                v.holder = None;
                v.purged = true;
                v.live = false;
            }
            Control::DeleteSnapshot { .. } => v.snapshot_deleted = true,
            _ => {}
        }
        v.moves += u32::from(moves(c.op));
        self.calls.insert((step, call), c);
    }

    /// What a call's answer leaves of the volume.
    fn answered(&mut self, step: StepId, c: Call, answer: &Answer) {
        let v = self.vols.entry(c.vol).or_default();
        v.moves += u32::from(moves(c.op));
        let ok = done(answer);
        if let Some((s, _, all)) = &mut v.step {
            *all &= ok || *s != step;
        }
        let verdictless = matches!(answer, Answer::TimedOut | Answer::IoError(_) | Answer::Refused { status: 500.., .. });
        v.unresolved |= verdictless;
        if attaches(c.op) && (ok || verdictless) {
            v.mark.insert(c.on.node);
        }
        match answer {
            Answer::Refused { code, .. } if code == "cache_lost" => v.cache_lost_step = Some(step),
            Answer::Refused { status: ..500, .. } if c.op == Control::Purge => v.live = true,
            _ => {}
        }
        if !ok {
            return;
        }
        // The call after a `cache_lost` in one step is the rollback: it clears the mark and raises the token.
        if v.cache_lost_step == Some(step) {
            v.cache_lost_step = None;
            v.mark.clear();
            v.lost = false;
            v.top.lease += 1;
            return;
        }
        match c.op {
            Control::Create { .. } | Control::Fork { .. } => {
                v.live = true;
                v.purged = false;
            }
            Control::Snapshot => v.snapshots += 1,
            Control::Promote { base, .. } => {
                self.promoted.insert(base);
            }
            Control::Resize { grow_pages } => v.grown += grow_pages,
            _ => {}
        }
        if attaches(c.op) && c.token >= v.top {
            v.mark = BTreeSet::from([c.on.node]);
            v.lost = false;
            v.holder = Some(c.on);
        }
    }

    /// Whether the source of a fork is certainly there.
    fn source_stands(&self, from: Source) -> bool {
        let stands = |v: Vol| self.vols.get(&v).filter(|s| s.live && !s.purged);
        match from {
            Source::Volume(v) => stands(v).is_some(),
            Source::Snapshot(v, nth) => stands(v).is_some_and(|s| s.snapshots > u32::from(nth) && !s.snapshot_deleted),
            Source::Base(b) => self.promoted.contains(&b),
        }
    }

    /// Whether the table allows this refusal. `v` is the volume as it is when the answer arrives.
    fn allowed(&self, c: &Call, status: u16, code: &str) -> bool {
        let Some(v) = self.vols.get(&c.vol) else { return false };
        let node = c.on.node;
        let holds = v.holder == Some(c.on);
        let source = match c.op {
            Control::Fork { from, .. } => Some(from),
            _ => None,
        };
        let source_vol = match source {
            Some(Source::Volume(s) | Source::Snapshot(s, _)) => self.vols.get(&s),
            _ => None,
        };
        let unresolved = v.unresolved || source_vol.is_some_and(|s| s.unresolved);
        let fenced = v.top > c.token || v.sent.iter().any(|(&n, &t)| n != node && t >= c.token);
        let superseded = v.sent.get(&node).is_none_or(|&mine| v.top > mine);
        let gone = v.purged || !v.live;
        let other_attach = self.calls.values().any(|o| o.vol == c.vol && o.on.node != node && attaches(o.op));
        let source_gone = source.is_some_and(|s| !self.source_stands(s));
        match status {
            409 if code == "cache_lost" => v.lost || other_attach || v.mark.iter().any(|&n| n != node),
            409 if code == "superseded" => superseded,
            409 if code.starts_with("attach rejected") => fenced,
            409 if code.ends_with("refused") || code.ends_with("(fenced)") => fenced || superseded,
            409 if code == "stale_record" => v.purged,
            409 if code == "still_attached" => v.sent.contains_key(&node),
            409 if code == "name_exists" => !v.live,
            409 if code.starts_with("restore in place") => matches!(source, Some(Source::Snapshot(s, _)) if s == c.vol),
            409 if code == "fork_source_not_held" => source_vol.is_none_or(|s| s.holder != Some(c.on)),
            409 if code.starts_with("base ") => matches!(c.op, Control::Promote { base, .. } if self.promoted.contains(&base) || unresolved),
            409 if code == "owner_closed" => v.closed,
            409 if code == "expect_mismatch" => v.purged,
            404 if code == "lineage_lost" => gone || source_gone,
            404 if code == "source_not_found" || code == "manifest_missing" => source_gone,
            404 if code.starts_with("snapshot ") => v.snapshot_deleted || matches!(c.op, Control::Promote { nth, .. } if v.snapshots <= u32::from(nth)),
            404 if code.contains("not found") => !holds,
            410 if code == "lineage_lost" => gone || source_gone,
            503 if code == "retry_later" || code.contains("still completing") => unresolved,
            500 if code.contains("being resized") || code.contains("being detached") => unresolved,
            500 if code.starts_with("fork source") => source_gone,
            500 if code.starts_with("Drain incomplete") => {
                self.ios.values().any(|g| g.vol == c.vol && matches!(g.io, Io::Write { .. } | Io::Zero { .. }))
            }
            _ => false,
        }
    }

    fn judge_call(&self, at: Duration, step: StepId, c: &Call, answer: &Answer) -> Result<(), Violation> {
        let what = format!("step {step}, {:?} of volume {} on node {}", c.op, c.vol, c.on.node);
        let healthy = self.healthy(c.on.node, c.at, at);
        if *answer == Answer::TimedOut || at - c.at > c.op.within() {
            if self.healthy(c.on.node, c.at, c.at + c.op.within()) {
                return broken("no_answer", format!("{what}: no answer within {:?} on a healthy node", c.op.within()));
            }
            return Ok(());
        }
        match answer {
            Answer::Refused { status, code } if !self.allowed(c, *status, code) => match status {
                500 if healthy => broken("unexplained_error", format!("{what}: 500 {code} on a healthy node")),
                500 => Ok(()),
                503 if !healthy => Ok(()),
                _ => broken("wrong_refusal", format!("{what}: {status} {code}, and nothing before it allows that")),
            },
            Answer::IoError(e) if healthy => broken("unexplained_error", format!("{what}: {e} on a healthy node")),
            _ => Ok(()),
        }
    }

    fn judge_io(&self, at: Duration, step: StepId, g: &Guest, answer: &Answer) -> Result<(), Violation> {
        let what = format!("step {step}, {:?} of volume {} on node {}", g.io, g.vol, g.on.node);
        if *answer == Answer::TimedOut || at - g.at > IO_WITHIN {
            if self.healthy(g.on.node, g.at, g.at + IO_WITHIN) {
                return broken("no_answer", format!("{what}: no answer within {IO_WITHIN:?} on a healthy node"));
            }
            return Ok(());
        }
        let Answer::IoError(e) = answer else { return Ok(()) };
        let Some(v) = self.vols.get(&g.vol) else { return broken("unexplained_error", format!("{what}: {e}")) };
        let superseded = v.sent.get(&g.on.node).is_none_or(|&mine| v.top > mine);
        let moved = v.moves != g.moves || self.calls.values().any(|c| c.vol == g.vol && moves(c.op)) || v.unresolved;
        let past_end = match g.io {
            Io::Write { page, pages, .. } | Io::Zero { page, pages, .. } | Io::Read { page, pages } => page + pages > VOLUME_PAGES + v.grown,
            Io::Flush => false,
        };
        if superseded || moved || past_end || !self.healthy(g.on.node, g.at, at) {
            return Ok(());
        }
        broken("unexplained_error", format!("{what}: {e} on a healthy node"))
    }

    /// A guest answer that shows the volume works after settle.
    fn works(&mut self, g: Guest) {
        let v = self.vols.entry(g.vol).or_default();
        match g.io {
            Io::Write { .. } => v.wrote = true,
            Io::Flush => v.flushed = true,
            Io::Read { .. } => v.read = true,
            Io::Zero { .. } => {}
        }
    }
}

fn done(a: &Answer) -> bool {
    matches!(a, Answer::Ok | Answer::Pages(_) | Answer::Snapshot(_))
}

fn broken(kind: &str, text: String) -> Result<(), Violation> {
    Err(Violation { rule: "progress".into(), kind: kind.into(), text })
}

impl Rule for Progress {
    fn name(&self) -> &'static str {
        "progress"
    }

    fn see(&mut self, event: &Event) -> Result<(), Violation> {
        let at = event.at;
        match &event.what {
            What::Fault { fault, .. } => self.fault(at, *fault),
            What::Up(boot) => self.up(at, *boot),
            What::Down { boot, disk } => self.down(*boot, *disk),
            What::Settled => {
                self.settled = true;
                self.sick.clear();
                for v in self.vols.values_mut() {
                    v.finish_step();
                }
            }
            What::Control { step, call, vol, on, op, token } => self.control(*step, *call, Call { at, on: *on, vol: *vol, op: *op, token: *token }),
            What::Io { step, vol, on, io } => {
                let moves = self.vols.entry(*vol).or_default().moves;
                self.ios.insert(*step, Guest { at, on: *on, vol: *vol, io: *io, moves });
            }
            What::Answer { step, call, answer } => {
                if let Some(c) = self.calls.remove(&(*step, *call)) {
                    self.judge_call(at, *step, &c, answer)?;
                    if self.settled && matches!(answer, Answer::Refused { code, .. } if code == "cache_lost") {
                        self.vols.entry(c.vol).or_default().refused_after_settle = true;
                    }
                    self.answered(*step, c, answer);
                } else if let Some(g) = self.ios.remove(step) {
                    self.judge_io(at, *step, &g, answer)?;
                    if self.settled && done(answer) {
                        self.works(g);
                    }
                }
            }
            What::Skipped { step } => {
                self.ios.remove(step);
            }
            What::GcPass { .. } => {}
        }
        Ok(())
    }

    fn end(&mut self) -> Result<(), Violation> {
        for (&(step, _), c) in &self.calls {
            if !self.dead.contains(&c.on) && self.healthy(c.on.node, c.at, c.at + c.op.within()) {
                return broken("no_answer", format!("step {step}, {:?} of volume {} on node {}: never answered", c.op, c.vol, c.on.node));
            }
        }
        for (&step, g) in &self.ios {
            if !self.dead.contains(&g.on) && self.healthy(g.on.node, g.at, g.at + IO_WITHIN) {
                return broken("no_answer", format!("step {step}, {:?} of volume {} on node {}: never answered", g.io, g.vol, g.on.node));
            }
        }
        for (vol, v) in &self.vols {
            if self.settled && v.live && !v.refused_after_settle && !(v.wrote && v.flushed && v.read) {
                let text = format!("volume {vol} after settle: written {}, flushed {}, read {}", v.wrote, v.flushed, v.read);
                return broken("stuck_after_settle", text);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const N0: Boot = Boot { node: 0, boot: 1 };
    const N1: Boot = Boot { node: 1, boot: 1 };
    const W: Io = Io::Write { page: 0, pages: 1, fua: false };
    const R: Io = Io::Read { page: 0, pages: 1 };

    /// A history written by hand: each line is a tick of 1 ms after the one before, unless `wait` passes more.
    #[derive(Default)]
    struct H {
        events: Vec<Event>,
        now: Duration,
        step: StepId,
    }

    impl H {
        fn push(&mut self, what: What) -> &mut Self {
            self.now += Duration::from_millis(1);
            self.events.push(Event { at: self.now, what });
            self
        }
        fn wait(&mut self, secs: u64) -> &mut Self {
            self.now += Duration::from_secs(secs);
            self
        }
        /// A call of a step of its own, not yet answered.
        fn call(&mut self, on: Boot, vol: Vol, op: Control, generation: u64) -> &mut Self {
            self.step += 1;
            self.again(0, on, vol, op, generation)
        }
        /// Another call of the same step.
        fn again(&mut self, call: u32, on: Boot, vol: Vol, op: Control, generation: u64) -> &mut Self {
            let token = Token { generation, lease: 1 };
            self.push(What::Control { step: self.step, call, vol, on, op, token })
        }
        fn answer(&mut self, call: u32, answer: Answer) -> &mut Self {
            self.push(What::Answer { step: self.step, call, answer })
        }
        fn ok(&mut self) -> &mut Self {
            self.answer(0, Answer::Ok)
        }
        fn refused(&mut self, status: u16, code: &str) -> &mut Self {
            self.answer(0, Answer::Refused { status, code: code.into() })
        }
        fn io(&mut self, on: Boot, io: Io, answer: Answer) -> &mut Self {
            self.step += 1;
            self.push(What::Io { step: self.step, vol: 0, on, io });
            self.answer(0, answer)
        }
        fn fault(&mut self, fault: Fault) -> &mut Self {
            self.push(What::Fault { step: 0, fault })
        }
        fn judge(&self) -> Option<String> {
            let mut rule = Progress::default();
            let seen = self.events.iter().try_for_each(|e| rule.see(e));
            seen.and_then(|()| rule.end()).err().map(|v| v.kind)
        }
    }

    /// Volume 0 created on node 0 at generation 1.
    fn made() -> H {
        let mut h = H::default();
        h.call(N0, 0, Control::Create { on: 0 }, 1).ok();
        h
    }

    fn settle(h: &mut H) {
        h.push(What::Settled).io(N0, W, Answer::Ok).io(N0, Io::Flush, Answer::Ok).io(N0, R, Answer::Pages(vec![]));
    }

    const LINK_DOWN: Fault = Fault::Link { node: 0, what: LinkFault::Down, for_ms: 100 };

    #[test]
    fn a_quiet_story_passes() {
        let mut h = made();
        h.io(N0, W, Answer::Ok).call(N0, 0, Control::Snapshot, 1).answer(0, Answer::Snapshot(1));
        settle(&mut h);
        assert_eq!(h.judge(), None);
    }

    #[test]
    fn no_answer() {
        let snapshot_after = |secs| {
            let mut h = made();
            h.call(N0, 0, Control::Snapshot, 1).wait(secs).ok();
            h.judge()
        };
        assert_eq!(snapshot_after(899), None, "a snapshot's caller waits 900 s");
        assert_eq!(snapshot_after(901).as_deref(), Some("no_answer"));
        let mut h = made();
        h.call(N0, 0, Control::Drain, 1).wait(30).answer(0, Answer::TimedOut);
        assert_eq!(h.judge().as_deref(), Some("no_answer"));
        let mut h = made();
        h.call(N0, 0, Control::Drain, 1);
        assert_eq!(h.judge().as_deref(), Some("no_answer"), "never answered");
        h.push(What::Down { boot: N0, disk: DiskLeft::Whole });
        assert_eq!(h.judge(), None, "its node died");
        let mut h = made();
        h.fault(LINK_DOWN).wait(50).call(N0, 0, Control::Drain, 1).wait(40).answer(0, Answer::TimedOut);
        assert_eq!(h.judge(), None, "the breaker may still be open");
        let mut h = made();
        h.fault(LINK_DOWN).wait(61).io(N0, W, Answer::TimedOut);
        assert_eq!(h.judge().as_deref(), Some("no_answer"), "long healed");
        let mut h = made();
        h.fault(Fault::Link { node: 1, what: LinkFault::Down, for_ms: 100 }).io(N0, W, Answer::TimedOut);
        assert_eq!(h.judge().as_deref(), Some("no_answer"), "another node's link excuses nothing");
    }

    #[test]
    fn unexplained_error() {
        let drain = |sick: bool| {
            let mut h = made();
            if sick {
                h.fault(LINK_DOWN);
            }
            h.call(N0, 0, Control::Drain, 1).refused(500, "Cache error");
            h.judge()
        };
        assert_eq!(drain(false).as_deref(), Some("unexplained_error"));
        assert_eq!(drain(true), None);
        let eio = || Answer::IoError("Io".into());
        let mut h = made();
        h.io(N0, W, eio());
        assert_eq!(h.judge().as_deref(), Some("unexplained_error"));
        let mut h = made();
        h.io(N0, Io::Write { page: VOLUME_PAGES, pages: 1, fua: false }, eio());
        assert_eq!(h.judge(), None, "past the end");
        let mut h = made();
        h.call(N1, 0, Control::Takeover { to: 1, accept_loss: false }, 2).ok().io(N0, W, eio());
        assert_eq!(h.judge(), None, "superseded");
        let mut h = made();
        h.fault(Fault::FailSyncs { node: 0, n: 1 }).wait(1000).io(N0, Io::Flush, eio());
        assert_eq!(h.judge(), None, "a failed sync is not forgotten");
        h.push(What::Down { boot: N0, disk: DiskLeft::Whole }).push(What::Up(Boot { node: 0, boot: 2 }));
        h.wait(1).io(Boot { node: 0, boot: 2 }, Io::Flush, eio());
        assert_eq!(h.judge().as_deref(), Some("unexplained_error"), "but a new boot is");
    }

    #[test]
    fn a_nodes_own_mark_never_refuses_it() {
        let attach = |mut h: H, on: Boot| {
            h.call(on, 0, Control::Attach { on: on.node }, 2).refused(409, "cache_lost");
            h.judge()
        };
        assert_eq!(attach(made(), N0).as_deref(), Some("wrong_refusal"), "#436");
        assert_eq!(attach(made(), N1), None, "the mark is node 0's");
        let mut h = made();
        h.push(What::Down { boot: N0, disk: DiskLeft::Nothing });
        assert_eq!(attach(h, Boot { node: 0, boot: 2 }), None, "the disk is gone");
        let mut h = made();
        h.push(What::Down { boot: N0, disk: DiskLeft::SyncedAtLeast });
        assert_eq!(attach(h, Boot { node: 0, boot: 2 }).as_deref(), Some("wrong_refusal"), "the mark's id was synced");
        let mut h = made();
        h.call(N0, 0, Control::Detach, 1).ok();
        assert_eq!(attach(h, N1).as_deref(), Some("wrong_refusal"), "a detach cleared the mark");
        let mut h = made();
        h.call(N0, 0, Control::Detach, 1).ok().fault(LINK_DOWN).again(1, N0, 0, Control::Detach, 1).answer(1, Answer::TimedOut);
        assert_eq!(attach(h, N1), None, "a detach that did not finish may have left it");
    }

    #[test]
    fn a_refusal_needs_its_reason() {
        let refused = |op, on: Boot, generation, status, code: &str| {
            let mut h = made();
            h.call(on, 0, op, generation).refused(status, code);
            h.judge()
        };
        let attach = Control::Attach { on: 1 };
        for (op, on, generation, status, code) in [
            (Control::Drain, N0, 1, 409, "superseded"),
            (attach, N1, 2, 409, "attach rejected"),
            (Control::Drain, N0, 1, 409, "stale_record"),
            (Control::Drain, N0, 1, 404, "Export 'vol-0' not found"),
            (attach, N1, 2, 404, "lineage_lost"),
            (Control::Drain, N0, 1, 400, "missing_pool"),
            (Control::Drain, N0, 1, 507, "ublk_capacity"),
            (Control::Drain, N0, 1, 503, "retry_later"),
        ] {
            assert_eq!(refused(op, on, generation, status, code).as_deref(), Some("wrong_refusal"), "{status} {code}");
        }
        let takeover = Control::Takeover { to: 1, accept_loss: false };
        let after_takeover = |op, status, code: &str| {
            let mut h = made();
            h.call(N1, 0, takeover, 2).ok().call(N0, 0, op, 1).refused(status, code);
            h.judge()
        };
        assert_eq!(after_takeover(Control::Drain, 409, "superseded"), None);
        assert_eq!(after_takeover(Control::Attach { on: 0 }, 409, "attach rejected"), None);
        assert_eq!(after_takeover(Control::Purge, 409, "purge of 'vol-0' refused"), None);
        let mut h = made();
        h.call(N0, 0, Control::Purge, 1).ok().call(N1, 0, attach, 2).refused(404, "lineage_lost");
        assert_eq!(h.judge(), None);
        assert_eq!(refused(Control::Drain, N1, 1, 404, "Export 'vol-0' not found"), None, "node 1 never held it");
    }

    #[test]
    fn a_rollback_raises_the_token() {
        let takeover = Control::Takeover { to: 1, accept_loss: true };
        let mut h = made();
        h.call(N1, 0, takeover, 2).refused(409, "cache_lost").again(1, N1, 0, takeover, 2).answer(1, Answer::Ok);
        h.again(2, N1, 0, takeover, 2).answer(2, Answer::Refused { status: 409, code: "attach rejected".into() });
        assert_eq!(h.judge(), None);
    }

    #[test]
    fn stuck_after_settle() {
        let mut h = made();
        h.push(What::Settled);
        assert_eq!(h.judge().as_deref(), Some("stuck_after_settle"));
        let mut h = made();
        h.call(N0, 0, Control::Purge, 1).ok().push(What::Settled);
        assert_eq!(h.judge(), None, "purged");
        let mut h = made();
        h.fault(Fault::FailSyncs { node: 0, n: 1 }).push(What::Settled);
        h.io(N0, W, Answer::Ok).io(N0, Io::Flush, Answer::IoError("Io".into()));
        assert_eq!(h.judge().as_deref(), Some("unexplained_error"), "nothing is excused after settle");
        let mut h = made();
        h.push(What::Settled).call(N1, 0, Control::Attach { on: 1 }, 2).refused(409, "cache_lost");
        assert_eq!(h.judge(), None, "a loss nobody accepted stays refused");
    }
}
