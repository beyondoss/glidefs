//! The promises about data, over the whole history: what a page may hold ([`super::content`]), who serves it ([`super::ownership`]) and what a
//! copy of it holds ([`super::copies`]). One rule, because a read is judged by all three.
//!
//! What the history must say for this to judge it, beyond the types:
//! * A `Control` call's `request` says what an `Ok` means; `op` says only which step made it (a fork's source, a promote's base).
//! * In a `Fork`'s source, a snapshot's ordinal counts from 0 the source's distinct sequences answered to the `Snapshot` steps (a fork's own cut
//!   is not one of them), as the control plane does.
//! * `Down` precedes everything of the node's next boot, and says `Nothing` when that boot's disk is empty.
use super::content::{Content, Time};
use super::copies::Cut;
use super::ownership::{Disk, Mark, Owner, Served};
use super::{Rule, Violation};
use crate::history::{Answer, Boot, DiskLeft, Event, Page, Request, Token, What, holds};
use crate::plan::{Control, Fault, Io, NodeId, Source, StepId, Vol};
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

#[derive(Default)]
struct Volume {
    owner: Owner,
    pages: BTreeMap<u32, Content>,
    origin: Option<Rc<Cut>>,
    /// The fork that may have made it, while none is answered Ok.
    forking: Option<Forking>,
    snapshots: Vec<(u64, Rc<Cut>)>,
    /// What happened to the volume besides guest I/O, for a violation's text.
    story: Vec<String>,
}

struct Forking {
    from: Source,
    /// When it was first asked.
    sent: Time,
    /// The calls no refusal says did nothing. At zero there was no fork.
    open: u32,
}

impl Volume {
    fn page(&mut self, page: u32) -> &mut Content {
        let origin = &self.origin;
        self.pages.entry(page).or_insert_with(|| match origin.as_ref().and_then(|o| o.cell(page)) {
            Some(cell) => Content::forked(&cell.borrow().values),
            None => Content::blank(),
        })
    }

    fn cover(&mut self, before: Time, publish: bool) {
        self.pages.values_mut().for_each(|p| p.cover(before, publish));
    }

    fn serve(&mut self, served: Served, now: Time) {
        if let Served::Reloaded { same_disk } = served {
            self.pages.values_mut().for_each(|p| p.reload(now, same_disk));
        }
    }
}

enum Call {
    Io { vol: Vol, on: Boot, io: Io, at: Time },
    Control { vol: Vol, on: Boot, op: Control, request: Request, token: Token, at: Time, before: Mark },
}

#[derive(Default)]
pub struct Data {
    now: Time,
    volumes: BTreeMap<Vol, Volume>,
    calls: BTreeMap<(StepId, u32), Call>,
    /// When each step first asked each kind of thing: a retry's answer may be the first try's work.
    first: Vec<(StepId, Request, Time)>,
    bases: BTreeMap<u8, Rc<Cut>>,
    /// Every write sent, for what a foreign value was.
    written: BTreeMap<StepId, (Vol, Time)>,
    epochs: BTreeMap<NodeId, u32>,
    /// A disk has had a bit flipped, so bytes that are no write's are told apart from a torn write's.
    flipped: bool,
}

fn broken(rule: &str, kind: &str, text: String) -> Violation {
    Violation { rule: rule.into(), kind: kind.into(), text }
}

impl Rule for Data {
    fn name(&self) -> &'static str {
        "data"
    }

    fn see(&mut self, event: &Event) -> Result<(), Violation> {
        self.now += 1;
        match &event.what {
            What::Io { step, vol, on, io } => self.io(*step, *vol, *on, *io),
            What::Control { step, call, vol, on, op, request, token } => self.control((*step, *call), *vol, *on, *op, *request, *token),
            What::Answer { step, call, answer } => match self.calls.remove(&(*step, *call)) {
                Some(Call::Io { vol, on, io, at }) => self.io_answered(*step, vol, on, io, at, answer)?,
                Some(Call::Control { vol, on, op, request, token, at, before }) => self.control_answered(*step, vol, on, op, request, token, at, before, answer)?,
                None => {}
            },
            What::Down { boot, disk } => self.down(*boot, *disk),
            What::Fault { fault: Fault::FlipBits { .. }, .. } => self.flipped = true,
            _ => {}
        }
        Ok(())
    }
}

impl Data {
    fn disk(&self, node: NodeId) -> Disk {
        Disk { node, epoch: self.epochs.get(&node).copied().unwrap_or(0) }
    }

    fn io(&mut self, step: StepId, vol: Vol, on: Boot, io: Io) {
        let (now, disk) = (self.now, self.disk(on.node));
        self.calls.insert((step, 0), Call::Io { vol, on, io, at: now });
        let (page, pages, value) = match io {
            Io::Write { page, pages, fill, .. } => (page, pages, holds(step, fill)),
            Io::Zero { page, pages, .. } => (page, pages, Page::Zero),
            _ => return,
        };
        self.written.insert(step, (vol, now));
        let Some(v) = self.volumes.get_mut(&vol) else { return };
        // A write to a superseded holder sent after the newer attach is in no later owner's page.
        if v.owner.holds(on.node) || v.owner.may_serve(disk) {
            (page..page + pages).for_each(|p| v.page(p).write(step, value, now));
        }
    }

    fn io_answered(&mut self, step: StepId, vol: Vol, on: Boot, io: Io, at: Time, answer: &Answer) -> Result<(), Violation> {
        let (now, disk) = (self.now, self.disk(on.node));
        let Some(v) = self.volumes.get_mut(&vol) else { return Ok(()) };
        let ok = matches!(answer, Answer::Ok | Answer::Pages(_));
        // An answered request proves that the node serves the volume, whatever became of the attach that made it do so.
        if ok && v.owner.holder != Some(disk) && v.owner.may_serve(disk) {
            let before = v.owner.mark.clone();
            if let Ok(served) = v.owner.attached(disk, Token::default(), &before, now) {
                v.serve(served, now);
            }
        }
        if ok && v.owner.holds(on.node) && v.owner.holder != Some(disk) {
            return Err(broken("ownership", "served_a_lost_cache", format!("step {step}: node {} lost its disk and still serves volume {vol}; {}", on.node, story(v))));
        }
        match (io, answer) {
            (Io::Write { page, pages, fua, .. }, _) if *answer != Answer::TimedOut => {
                for p in page..page + pages {
                    v.page(p).answered(step, ok, now);
                }
                if ok {
                    v.owner.wrote(on, at, now);
                    // A FUA write is a flush: it covers every write answered before it, and itself.
                    if fua && v.owner.holds(on.node) {
                        v.cover(at, false);
                        (page..page + pages).for_each(|p| v.page(p).fua(step, at));
                    }
                }
            }
            (Io::Zero { page, pages, .. }, _) if *answer != Answer::TimedOut => (page..page + pages).for_each(|p| v.page(p).answered(step, ok, now)),
            (Io::Flush, Answer::Ok) if v.owner.holds(on.node) => v.cover(at, false),
            (Io::Read { page, .. }, Answer::Pages(got)) if v.owner.holds(on.node) => {
                for (p, got) in (page..).zip(got) {
                    self.read(step, vol, p, *got, at)?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn read(&mut self, step: StepId, vol: Vol, page: u32, got: Page, sent: Time) -> Result<(), Violation> {
        let now = self.now;
        let v = self.volumes.get_mut(&vol).expect("the caller holds it");
        let origin = v.origin.clone();
        let cell = origin.as_ref().and_then(|o| o.cell(page));
        let content = v.page(page);
        if let Some(cell) = &cell {
            content.narrow(&cell.borrow().values);
        }
        match content.read(got, sent, now) {
            Ok(true) => {
                if let Some(cell) = cell {
                    cell.borrow_mut().values = BTreeSet::from([got]);
                }
                Ok(())
            }
            Ok(false) => Ok(()),
            Err(bad) => {
                let text = || {
                    let found = match got {
                        Page::Written(s) => match self.written.get(&s) {
                            Some((of, _)) => format!("the write of step {s} to volume {of}"),
                            None => format!("a write of step {s}, never sent"),
                        },
                        other => format!("{other:?}"),
                    };
                    format!("step {step} read page {page} of volume {vol} and found {found}; it could hold {:?}; {}", bad.could, story(&self.volumes[&vol]))
                };
                // Of a fork: what it was not forked with, and did not write itself, is a fault of the copy.
                if let (Some(origin), Some(cell)) = (origin, cell) {
                    let cell = cell.borrow();
                    let own = matches!(got, Page::Written(s) if self.written.get(&s).is_some_and(|(of, _)| *of == vol));
                    if !own && got != Page::Garbage && !cell.values.contains(&got) {
                        let late = matches!(got, Page::Written(s) if self.written.get(&s).is_some_and(|(_, at)| *at > origin.answered));
                        let kind = if cell.cut.contains(&got) || late { "copy_changed" } else { "copy_missed_write" };
                        return Err(broken("copies", kind, text()));
                    }
                }
                // Never an excuse: damage is answered with the true value or an error.
                let kind = if self.flipped && got == Page::Garbage { "damaged_bytes" } else { bad.kind };
                Err(broken("data", kind, text()))
            }
        }
    }

    fn control(&mut self, key: (StepId, u32), vol: Vol, on: Boot, op: Control, request: Request, token: Token) {
        let (now, disk) = (self.now, self.disk(on.node));
        let at = match self.first.iter().find(|(step, r, _)| *step == key.0 && *r == request) {
            Some((_, _, at)) => *at,
            None => {
                self.first.push((key.0, request, now));
                now
            }
        };
        if request == Request::Create {
            let v = self.volumes.entry(vol).or_insert_with(|| Volume { owner: Owner::new(), ..Volume::default() });
            if let Control::Fork { from, .. } = op
                && v.owner.holder.is_none()
            {
                v.forking.get_or_insert(Forking { from, sent: now, open: 0 }).open += 1;
            }
        }
        if let (Request::Promote, Control::Promote { nth, base }) = (request, op)
            && let Some(copy) = self.volumes.get(&vol).and_then(|v| v.snapshots.get(usize::from(nth)))
        {
            // The first promote to a base wins (`BaseConflict` refuses another content).
            self.bases.entry(base).or_insert_with(|| Rc::clone(&copy.1));
        }
        let Some(v) = self.volumes.get_mut(&vol) else { return };
        let before = match request {
            // A resize drains, detaches and opens again (`block/router.rs`, `resize_export`): one that fails may have cleared the mark.
            Request::Attach if matches!(op, Control::Resize { .. }) => {
                let before = v.owner.attaching(disk);
                v.owner.releasing(Some(disk));
                before
            }
            Request::Create | Request::Attach => v.owner.attaching(disk),
            Request::Detach | Request::Purge => v.owner.releasing(Some(disk)),
            Request::Rollback => v.owner.releasing(None),
            _ => v.owner.mark.clone(),
        };
        self.calls.insert(key, Call::Control { vol, on, op, request, token, at, before });
    }

    #[allow(clippy::too_many_arguments)]
    fn control_answered(&mut self, step: StepId, vol: Vol, on: Boot, op: Control, request: Request, token: Token, at: Time, before: Mark, answer: &Answer) -> Result<(), Violation> {
        let (now, disk) = (self.now, self.disk(on.node));
        let Some(v) = self.volumes.get_mut(&vol) else { return Ok(()) };
        v.story.push(format!("step {step} {request:?} on node {}: {answer:?}", on.node));
        if !matches!(answer, Answer::Ok | Answer::Snapshot(_)) {
            // A refusal below 500 did nothing; anything else may have.
            if let (Request::Create, Control::Fork { .. }, Answer::Refused { status: ..500, .. }, Some(f)) = (request, op, answer, &mut v.forking) {
                f.open = f.open.saturating_sub(1);
                if f.open == 0 {
                    v.forking = None;
                }
            }
            match answer {
                Answer::Refused { code, .. } if code == "cache_lost" => v.owner.refused_lost(disk, before),
                Answer::Refused { status, .. } if *status < 500 => v.owner.mark = before,
                _ => {}
            }
            return Ok(());
        }
        if matches!(request, Request::Detach | Request::Drain | Request::Snapshot) && v.owner.published_stale(on, at) {
            let text = format!("step {step}: node {} answered {request:?} of volume {vol} Ok, owing a write acknowledged after it was superseded; {}", on.node, story(v));
            return Err(broken("ownership", "old_owner_published", text));
        }
        match request {
            Request::Create | Request::Attach => {
                let Ok(served) = v.owner.attached(disk, token, &before, now) else {
                    let text = format!("step {step}: volume {vol} was opened on node {} while its writer's cache was elsewhere or lost; {}", on.node, story(v));
                    return Err(broken("ownership", "served_a_lost_cache", text));
                };
                v.serve(served, now);
                if let Some(Forking { from, sent, .. }) = v.forking.take() {
                    let origin = self.source(from, sent);
                    self.volumes.get_mut(&vol).expect("it was here").origin = Some(origin);
                }
            }
            Request::Detach => {
                // The handler is closed before the last drain, so every write answered before this answer is published.
                if v.owner.detached(disk, &before) {
                    v.cover(now, true);
                }
            }
            Request::Drain if v.owner.holds(on.node) => v.cover(at, true),
            Request::Snapshot => {
                if v.owner.holds(on.node) {
                    v.cover(at, true);
                }
                if let (Control::Snapshot, Answer::Snapshot(seq)) = (op, answer)
                    && !v.snapshots.iter().any(|(s, _)| s == seq)
                {
                    let copy = Cut::of(&v.pages, v.origin.as_ref(), at, now);
                    v.snapshots.push((*seq, copy));
                }
            }
            Request::Rollback => v.owner.rolled_back(),
            Request::Purge => drop(self.volumes.remove(&vol)),
            _ => {}
        }
        Ok(())
    }

    /// What a fork first asked at `sent` and answered now was made from.
    fn source(&mut self, from: Source, sent: Time) -> Rc<Cut> {
        let now = self.now;
        match from {
            Source::Volume(of) => {
                let v = self.volumes.get_mut(&of).expect("a fork's source exists");
                // A fork of a live volume is a snapshot of it, which publishes it.
                v.cover(sent, true);
                Cut::of(&v.pages, v.origin.as_ref(), sent, now)
            }
            Source::Snapshot(of, nth) => Rc::clone(&self.volumes[&of].snapshots[usize::from(nth)].1),
            Source::Base(base) => Rc::clone(&self.bases[&base]),
        }
    }

    fn down(&mut self, boot: Boot, left: DiskLeft) {
        let (now, disk) = (self.now, self.disk(boot.node));
        for v in self.volumes.values_mut() {
            if v.owner.holder == Some(disk) {
                v.story.push(format!("{boot:?} died, leaving {left:?}"));
                if left != DiskLeft::Nothing {
                    v.pages.values_mut().for_each(|p| p.crash(now, left == DiskLeft::SyncedAtLeast));
                }
            }
        }
        if left == DiskLeft::Nothing {
            self.epochs.insert(boot.node, disk.epoch + 1);
        }
    }
}

fn story(v: &Volume) -> String {
    format!("since: {}", v.story.join(" | "))
}
