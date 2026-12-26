//! The promises about data, over the whole history: what a page may hold ([`super::content`]), who serves it ([`super::ownership`]) and what a
//! copy of it holds ([`super::copies`]). One rule, because a read is judged by all three.
//!
//! What the history must say for this to judge it, beyond the types:
//! * A `Control` call's `request` says what an `Ok` means; `op` says only which step made it (a fork's source, a promote's base).
//! * In a `Fork`'s source, a snapshot's ordinal counts from 0 the source's distinct sequences answered to the `Snapshot` steps (a fork's own cut
//!   is not one of them), as the control plane does.
//! * A call named by `Late` is one the network delivers late or twice. It is judged from when it is delivered, and it is held to what the
//!   request itself is promised, never to what a caller would do with its answer.
//! * `Down` precedes everything of the node's next boot, and says `Nothing` when that boot's disk is empty.
//!
//! GlideFS does not check the local copy of a data block when it reads it: the drive's error correction covers it, as for ext4 or xfs. So one kind of
//! wrong bytes is legal: a value the page could hold, with flipped bits ([`Page::Flipped`]), where [`What::Rotted`] says a data file was hit at
//! that page. It is legal on the disk that was hit, and, once that disk may have uploaded it, wherever the volume and its copies are read. The
//! history does not see uploads, so a disk may have uploaded from the first moment it both held the volume and ran a process, after the hit: a
//! running daemon compares a block with the CRC of the guest's buffer (`write_cache/flush.rs`), but not every page has one. Zeros, older values and
//! other pages' bytes stay illegal, flipped or not. So does every flipped bit in any other file, and in a stored object.
//!
//! One flipped bit loses flushed writes, and only so: a WAL record that no later record shows a completed sync to cover, read by the open after a
//! power loss, looks like an unfinished write ([`What::LostTail`]). What was published is kept.
use super::content::{Content, Time};
use super::copies::Cut;
use super::ownership::{Ask, Call as Key, Disk, Mark, Owner, Ran, Served};
use super::{Rule, Violation};
use crate::history::{Answer, Boot, DiskLeft, Event, Page, Request, Token, What, holds};
use crate::plan::{Control, Fault, Io, NodeId, READS_FAIL, Source, StepId, Store, Vol, zeroed};
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;
use std::time::Duration;

#[derive(Default)]
struct Volume {
    owner: Owner,
    /// The node of the writer the last `cache_lost` refusal named, and whether its process has crashed since.
    named: Option<(NodeId, bool)>,
    /// That writer crashed, came back and acknowledged a write: the refusal's rollback is out of date.
    returned: bool,
    pages: BTreeMap<u32, Content>,
    origin: Option<Rc<Cut>>,
    /// When the life under this name began: what was asked before it was asked of an earlier one.
    born: Time,
    /// The steps whose rollback was answered Ok.
    rolled: BTreeSet<StepId>,
    /// The fork that may have made it, while none is answered Ok.
    /// The forks asked of it and not answered Ok, one of each source.
    forking: Vec<Forking>,
    /// The disks a plain create of it was sent to.
    blank: Vec<Disk>,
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
    /// The source as it was before each event since `sent` that removed values from it. The create's cut may be that old: a retry adopts
    /// the child an unanswered attempt stored.
    had: Vec<Rc<Cut>>,
    /// The volume it names has been purged since `sent`. The request names it by incarnation (`from_inc`), so a volume made anew
    /// under the name is never its source.
    purged: bool,
    /// A plain create was sent too, so an Ok does not say that the fork ever ran: the volume may as well be blank.
    or_blank: bool,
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
}

/// A flipped bit in a data file of `vol`, at `page`.
struct Hit {
    vol: Vol,
    page: u32,
    disk: Disk,
    /// Whether the disk may have uploaded it: it has held the volume, with a process up, since.
    uploaded: bool,
}

/// What may make a restart of this machine's daemon open a cache as after a power loss, or not know of a failed sync. Each is something
/// `ARCHITECTURE.md` ("A restart is not a power loss") does not promise against; a power loss or a new disk ends them all.
#[derive(Default)]
struct Excuses {
    /// The syncs that failed since the cache was last opened by a new process, by whose file it was (`None`: the node's own, the directory
    /// included, which counts for every volume). With two, the failed one's record may have failed too: "if that write or sync fails the file is
    /// removed, so the next open is the second row".
    failed_syncs: BTreeMap<Option<Vol>, u32>,
    /// When reads last began to fail: the record may be "unreadable".
    reads_failed: Option<Duration>,
}

impl Excuses {
    fn syncs_failed(&self, vol: Vol) -> u32 {
        [None, Some(vol)].iter().filter_map(|of| self.failed_syncs.get(of)).sum()
    }
}

/// `reign`: [`Owner::reign`] when it was sent.
enum Call {
    Io { vol: Vol, on: Boot, disk: Disk, io: Io, at: Time, reign: u32 },
    Control { vol: Vol, on: Boot, op: Control, request: Request, token: Token, at: Time, reign: u32, late: bool },
}

#[derive(Default)]
pub struct Data {
    now: Time,
    volumes: BTreeMap<Vol, Volume>,
    calls: BTreeMap<(StepId, u32), Call>,
    /// When each step first asked each kind of thing: a retry's answer may be the first try's work.
    first: Vec<(StepId, Request, Time)>,
    bases: BTreeMap<u8, Rc<Cut>>,
    /// What each promote not yet answered would make of its base. One never answered may have stored nothing, so it decides nothing.
    promoting: BTreeMap<(StepId, u32), (u8, Rc<Cut>)>,
    /// The blesses not yet answered: the base each names and the image it was given.
    blessing: BTreeMap<StepId, (u8, u8)>,
    /// The writes sent of each value (several, with [`crate::plan::Fill::Like`]): where and when.
    written: BTreeMap<Page, Vec<(Vol, Time)>>,
    /// The steps of a replaced holder: the caller never learns what they cut.
    stale: BTreeSet<StepId>,
    /// The calls the network delivers late or twice.
    late: BTreeSet<(StepId, u32)>,
    /// The attaches and creates answered Ok, by the process that answered and the token.
    opened: BTreeSet<(Boot, Vol, Token)>,
    /// The volumes a process was last answered it serves, and the token it holds each at.
    resident: BTreeMap<(Boot, Vol), Token>,
    /// The process of each node that was told to hand over, and has not been killed or stopped since: the next one takes what it holds.
    handing: BTreeMap<NodeId, u32>,
    /// When a purge of each name was last answered Ok, until a create is sent again.
    purged: BTreeMap<Vol, Time>,
    /// Attaches delivered after that: there is nothing to attach (`ARCHITECTURE.md`, an attach never creates).
    of_nothing: BTreeSet<(StepId, u32)>,
    epochs: BTreeMap<NodeId, u32>,
    hits: Vec<Hit>,
    /// Each node's newest boot that came up, and the newest that died: a handoff's successor is up before its predecessor is gone.
    up: BTreeMap<NodeId, u32>,
    died: BTreeMap<NodeId, u32>,
    /// A disk has had a bit flipped, so bytes that are no write's are told apart from a torn write's.
    flipped: bool,
    excuses: BTreeMap<NodeId, Excuses>,
    /// Processes that answered a volume's flush with an error after a sync of it failed: they returned the failure, so they had recorded it ("written and synced
    /// by `LocalSync` before the failure is returned"). Of the others, the one killed in between is not covered (#451, failure modes).
    latched: BTreeSet<(Boot, Vol)>,
    at: Duration,
    /// Nodes whose link to the heads was ever faulted: a re-opened writer may still owe its new name there.
    heads_faulted: BTreeSet<NodeId>,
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
        self.at = event.at;
        match &event.what {
            What::Io { step, vol, on, io } => self.io(*step, *vol, *on, *io),
            What::Control { step, call, vol, on, op, request, token } => self.control((*step, *call), *vol, *on, *op, *request, *token),
            What::Late { step, call } => {
                self.late.insert((*step, *call));
            }
            // The device gave the request to the successor: it has not died with the daemon it was first sent to.
            What::Reissued { step, on } => {
                if let Some(Call::Io { on: sent_to, .. }) = self.calls.get_mut(&(*step, 0)) {
                    *sent_to = *on;
                }
            }
            What::Answer { step, call, answer } if self.of_nothing.remove(&(*step, *call)) => {
                self.calls.remove(&(*step, *call));
                if matches!(answer, Answer::Ok) {
                    return Err(broken(
                        "data",
                        "attached_a_purged_volume",
                        format!("step {step}: an attach delivered after its volume was purged was answered Ok"),
                    ));
                }
            }
            What::Answer { step, call, answer } => match self.calls.remove(&(*step, *call)) {
                // The machine that was asked is gone with its disk: its last words prove nothing of the one in its place, and the request stays one without an answer.
                Some(Call::Io { on, disk, .. }) if disk != self.disk(on.node) => {}
                None if self.blessing.contains_key(step) => self.blessed(*step, answer)?,
                Some(Call::Io { vol, on, io, at, reign, .. }) => self.io_answered(*step, vol, on, io, at, reign, answer)?,
                Some(Call::Control { vol, on, op, request, token, at, reign, late }) => {
                    self.control_answered((*step, *call), vol, on, op, request, token, at, reign, late, answer)?
                }
                None => {}
            },
            What::Stale { step } => {
                self.stale.insert(*step);
            }
            What::Bless { step, base, image } => drop(self.blessing.insert(*step, (*base, *image))),
            What::Down { boot, disk } => self.down(*boot, *disk),
            What::LostTail { node, vol } => self.lost_tail(*node, *vol),
            What::Up(boot) => {
                self.up.insert(boot.node, boot.boot);
            }
            What::Rotted { node, vol, page, .. } => {
                self.flipped = true;
                if let (Some(vol), Some(page)) = (*vol, *page) {
                    let disk = self.disk(*node);
                    self.hits.push(Hit { vol, page, disk, uploaded: false });
                }
            }
            What::Fault { step, fault: Fault::Stop { node } } => {
                self.handing.remove(node);
                self.stopping(*step, *node);
            }
            What::Fault { fault: Fault::Handoff { node }, .. } => {
                let serving = self.up.get(node).copied().unwrap_or(1);
                self.handing.insert(*node, serving);
            }
            What::SyncFailed { node, vol, .. } => {
                *self.excuses.entry(*node).or_default().failed_syncs.entry(*vol).or_default() += 1;
                self.reopens_loose(*node);
            }
            What::Fault { fault: Fault::FailReads { node, .. }, .. } => {
                self.excuses.entry(*node).or_default().reads_failed = Some(event.at);
                self.reopens_loose(*node);
            }
            What::Fault { fault: Fault::Kill { node, .. } | Fault::PowerLoss { node, .. }, .. } => {
                self.handing.remove(node);
                for v in self.volumes.values_mut() {
                    if let Some((n, crashed)) = &mut v.named
                        && n == node
                    {
                        *crashed = true;
                    }
                }
            }
            What::Fault { fault: Fault::Link { node, store, .. }, .. } if *store != Store::Objects => {
                self.heads_faulted.insert(*node);
            }
            _ => {}
        }
        self.upload();
        Ok(())
    }
}

impl Data {
    fn disk(&self, node: NodeId) -> Disk {
        Disk { node, epoch: self.epochs.get(&node).copied().unwrap_or(0) }
    }

    fn upload(&mut self) {
        for hit in self.hits.iter_mut().filter(|h| !h.uploaded) {
            let node = hit.disk.node;
            let same = hit.disk.epoch == self.epochs.get(&node).copied().unwrap_or(0);
            hit.uploaded = same
                && self.died.get(&node).is_none_or(|died| self.up.get(&node).is_some_and(|up| up > died))
                && self.volumes.get(&hit.vol).is_some_and(|v| v.owner.holds(node) || v.owner.mark.may_be(Some(hit.disk)));
        }
    }

    /// The pages of `vol` whose flipped bits may be in the store.
    fn uploaded(&self, vol: Vol) -> BTreeSet<u32> {
        self.hits.iter().filter(|h| h.vol == vol && h.uploaded).map(|h| h.page).collect()
    }

    /// Whether `node` may read page `page` of `vol` as `value` with flipped bits: see the module's text.
    fn may_be_flipped(&self, node: NodeId, vol: Vol, page: u32, value: Page) -> bool {
        let disk = self.disk(node);
        if self.hits.iter().any(|h| h.vol == vol && h.page == page && (h.uploaded || h.disk == disk)) {
            return true;
        }
        // Of a copy: the flip came with what it was made from.
        self.volumes.get(&vol).and_then(|v| v.origin.as_ref()).is_some_and(|origin| {
            origin.rotten(page) && origin.cell(page).map_or(value == Page::Zero, |cell| cell.borrow().values.contains(&value))
        })
    }

    fn io(&mut self, step: StepId, vol: Vol, on: Boot, io: Io) {
        let (now, disk) = (self.now, self.disk(on.node));
        let reign = self.volumes.get(&vol).map_or(0, |v| v.owner.reign);
        self.calls.insert((step, 0), Call::Io { vol, on, disk, io, at: now, reign });
        let (page, pages, value) = match io {
            Io::Write { page, pages, fill, .. } => (page, pages, holds(step, fill)),
            // Of a trim, only the whole blocks inside it: nothing is said of the rest, so whatever they held they must go on holding.
            Io::Zero { page, pages, trim, cut, .. } => {
                let empty = zeroed(page, pages, trim, cut);
                if empty.is_empty() {
                    return;
                }
                (empty.start, empty.len() as u32, Page::Zero)
            }
            _ => return,
        };
        self.written.entry(value).or_default().push((vol, now));
        let Some(v) = self.volumes.get_mut(&vol) else { return };
        // A write to a superseded holder sent after the newer attach is in no later owner's page.
        if v.owner.holds(on.node) || v.owner.mark.may_be(Some(disk)) {
            (page..page + pages).for_each(|p| v.page(p).write(step, value, now));
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn io_answered(&mut self, step: StepId, vol: Vol, on: Boot, io: Io, at: Time, mut reign: u32, answer: &Answer) -> Result<(), Violation> {
        let (now, disk) = (self.now, self.disk(on.node));
        // Asked of an earlier volume of the name, it says nothing of this one: a node that stalled answers its old guest long after the purge.
        let Some(v) = self.volumes.get_mut(&vol).filter(|v| at >= v.born) else { return Ok(()) };
        let ok = matches!(answer, Answer::Ok | Answer::Pages(_));
        // An answered request proves that the node serves the volume, whatever became of the attach that made it do so.
        if ok && v.owner.holder != Some(disk) {
            let before = v.owner.reign;
            let served = v.owner.proved(disk);
            if v.owner.reign != before {
                reign = v.owner.reign;
            }
            self.serve(vol, served);
        }
        let v = self.volumes.get_mut(&vol).expect("it was here");
        if ok && v.owner.holds(on.node) && v.owner.holder != Some(disk) {
            return Err(broken("ownership", "served_a_lost_cache", format!("step {step}: node {} lost its disk and still serves volume {vol}; {}", on.node, story(v))));
        }
        // What served it then serves the volume now: only then does the answer say anything of what the volume holds.
        let here = v.owner.holds(on.node) && v.owner.reign == reign;
        if io.syncs() && matches!(answer, Answer::IoError(_)) && self.excuses.get(&on.node).is_some_and(|e| e.syncs_failed(vol) > 0) {
            self.latched.insert((on, vol));
        }
        if ok && matches!(io, Io::Write { .. }) && v.named == Some((on.node, true)) && !self.heads_faulted.contains(&on.node) {
            v.returned = true;
        }
        match (io, answer) {
            (Io::Write { page, pages, fua, .. }, _) if *answer != Answer::TimedOut => {
                // A write whose holder was replaced before it answered may be in the store, or only in a cache nobody will read.
                let performed = ok && v.owner.reign == reign;
                for p in page..page + pages {
                    v.page(p).answered(step, performed, now);
                }
                if ok {
                    v.owner.wrote(on, at, now);
                    // A FUA write is a flush: it covers every write answered before it, and itself.
                    if fua && here {
                        v.cover(at, false);
                        (page..page + pages).for_each(|p| v.page(p).fua(step, at));
                    }
                }
            }
            (Io::Zero { page, pages, trim, fua, cut }, _) if *answer != Answer::TimedOut => {
                let performed = ok && v.owner.reign == reign;
                let empty = zeroed(page, pages, trim, cut);
                empty.clone().for_each(|p| v.page(p).answered(step, performed, now));
                if ok && fua && here {
                    if trim {
                        empty.for_each(|p| v.page(p).durable(step));
                    } else {
                        v.cover(at, false);
                        empty.for_each(|p| v.page(p).fua(step, at));
                    }
                }
            }
            (Io::Flush, Answer::Ok) if here => v.cover(at, false),
            (Io::Read { page, .. }, Answer::Pages(got)) if here => {
                for (p, got) in (page..).zip(got) {
                    self.read(step, on.node, vol, p, *got, at)?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn read(&mut self, step: StepId, node: NodeId, vol: Vol, page: u32, found: Page, sent: Time) -> Result<(), Violation> {
        let now = self.now;
        // A legal flip is judged as the value it is a flip of, so an older or a foreign one is still refused.
        let got = match found {
            Page::Flipped(of) => Some(of.map_or(Page::Zero, Page::Written)).filter(|&v| self.may_be_flipped(node, vol, page, v)).unwrap_or(found),
            // A flip in a torn page: judged as the torn page.
            Page::Garbage if self.may_be_flipped(node, vol, page, Page::Torn) => Page::Torn,
            _ => found,
        };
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
                let writes = self.written.get(&got).map_or(&[][..], Vec::as_slice);
                let text = || {
                    let what = match got {
                        Page::Written(s) if !writes.is_empty() => {
                            let to: BTreeSet<Vol> = writes.iter().map(|w| w.0).collect();
                            format!("the bytes of step {s}, written to volumes {to:?}")
                        }
                        other => format!("{other:?}, never written"),
                    };
                    let flips = if got == found { "" } else { " with flipped bits" };
                    format!("step {step} read page {page} of volume {vol} and found {what}{flips}; it could hold {:?}; {}", bad.could, story(&self.volumes[&vol]))
                };
                // Of a fork: what it was not forked with, and did not write itself, is a fault of the copy.
                if let (Some(origin), Some(cell)) = (origin, cell) {
                    let cell = cell.borrow();
                    let own = writes.iter().any(|(of, _)| *of == vol);
                    if !own && matches!(got, Page::Zero | Page::Written(_)) && !cell.values.contains(&got) {
                        // Equal bytes may have been written anywhere: what counts is whether the copy's source held them before the cut.
                        let late = matches!(got, Page::Written(_)) && !writes.iter().any(|(of, at)| origin.descends(*of) && *at <= origin.answered);
                        let kind = if cell.cut.contains(&got) || late { "copy_changed" } else { "copy_missed_write" };
                        return Err(broken("copies", kind, text()));
                    }
                }
                // Never an excuse: damage is answered with the true value or an error.
                let kind = if self.flipped && matches!(got, Page::Flipped(_) | Page::Torn | Page::Garbage) { "damaged_bytes" } else { bad.kind };
                Err(broken("data", kind, text()))
            }
        }
    }

    fn control(&mut self, key: (StepId, u32), vol: Vol, on: Boot, op: Control, request: Request, token: Token) {
        let (now, disk) = (self.now, self.disk(on.node));
        let late = self.late.contains(&key);
        let first = match self.first.iter().find(|(step, r, _)| *step == key.0 && *r == request) {
            Some((_, _, at)) => *at,
            None => {
                self.first.push((key.0, request, now));
                now
            }
        };
        // A retry may be answered with the first try's work. A late delivery does its own, now.
        let at = if late { now } else { first };
        match request {
            Request::Create => drop(self.purged.remove(&vol)),
            // The process that serves it still says so again from the head it holds, reading nothing (`attach_fence_of`): a purge another node ran
            // shows at its next commit.
            Request::Attach if late && self.purged.contains_key(&vol) && self.resident.get(&(on, vol)) != Some(&token) => drop(self.of_nothing.insert(key)),
            _ => {}
        }
        if request == Request::Create {
            let v = self.volumes.entry(vol).or_insert_with(|| Volume { born: now, ..Volume::default() });
            match op {
                Control::Fork { from, .. } if v.owner.holder.is_none() => {
                    match v.forking.iter_mut().find(|f| f.from == from) {
                        Some(f) => f.open += 1,
                        None => v.forking.push(Forking { from, sent: now, open: 1, had: Vec::new(), purged: false, or_blank: false }),
                    }
                }
                Control::Fork { .. } => {}
                _ => {
                    v.forking.iter_mut().for_each(|f| f.or_blank = true);
                    v.blank.push(disk);
                }
            }
        }
        if let (Request::Promote, Control::Promote { nth, base }) = (request, op)
            && let Some(copy) = self.volumes.get(&vol).and_then(|v| v.snapshots.get(usize::from(nth)))
        {
            let copy = Rc::clone(&copy.1);
            self.promoting.insert(key, (base, copy));
        }
        let Some(v) = self.volumes.get_mut(&vol) else {
            // Kept for its answer: see `of_nothing`.
            if self.of_nothing.contains(&key) {
                self.calls.insert(key, Call::Control { vol, on, op, request, token, at, reign: 0, late });
            }
            return;
        };
        let ask = match request {
            Request::Attach if matches!(op, Control::Resize { .. }) => Some(Ask::Resize(disk)),
            Request::Create | Request::Attach => Some(Ask::Attach(disk)),
            Request::Detach | Request::Purge => Some(Ask::Release(disk)),
            _ => None,
        };
        v.owner.asked(token);
        // A purge delivered to an earlier life of the name, and a rollback that already happened, change nothing whatever they answer.
        if late && (request == Request::Purge && first < v.born || request == Request::Rollback && v.rolled.contains(&key.0)) {
            return;
        }
        if let Some(ask) = ask {
            v.owner.mark.send(key, on.node, ask);
        }
        if request == Request::Rollback {
            v.owner.send_rollback(key, on.node);
        }
        let reign = v.owner.reign;
        self.calls.insert(key, Call::Control { vol, on, op, request, token, at, reign, late });
    }

    #[allow(clippy::too_many_arguments)]
    fn control_answered(&mut self, key: Key, vol: Vol, on: Boot, op: Control, request: Request, token: Token, at: Time, reign: u32, late: bool, answer: &Answer) -> Result<(), Violation> {
        let (now, disk) = (self.now, self.disk(on.node));
        let step = key.0;
        // A base is what a promote answered Ok stored there: a promote of anything else is refused (`BaseConflict`), so the first Ok says it.
        if let Some((base, copy)) = self.promoting.remove(&key)
            && matches!(answer, Answer::Ok)
        {
            self.published(step, base, copy)?;
        }
        if matches!(request, Request::Detach | Request::Purge) && matches!(answer, Answer::Ok | Answer::Dropped(_)) {
            self.resident.remove(&(on, vol));
            // The process holds it no more: the same attach, delivered again, opens it anew.
            self.opened.retain(|&(boot, of, _)| (boot, of) != (on, vol));
        }
        let Some(v) = self.volumes.get_mut(&vol) else { return Ok(()) };
        v.story.push(format!("step {step} {request:?} on node {}: {answer:?}", on.node));
        if !matches!(answer, Answer::Ok | Answer::Snapshot(_) | Answer::Listed(_) | Answer::Dropped(_)) {
            // A refusal below 500 did nothing; anything else may have.
            if let (Request::Create, Control::Fork { from, .. }, Answer::Refused { status: ..500, .. }) = (request, op, answer) {
                v.forking.iter_mut().filter(|f| f.from == from).for_each(|f| f.open = f.open.saturating_sub(1));
                v.forking.retain(|f| f.open > 0);
            }
            if let Answer::Refused { code, .. } = answer
                && code == "cache_lost"
            {
                v.named = v.owner.holder.map(|d| (d.node, false));
                v.returned = false;
            }
            if request == Request::Rollback && matches!(answer, Answer::Refused { status: ..500, .. }) {
                v.owner.rollback_refused(key);
            }
            match answer {
                // The request is still in the node, which may be stalled: a rollback may land until the node is gone.
                Answer::TimedOut if request == Request::Rollback => true,
                Answer::Refused { code, .. } if code == "cache_lost" => v.owner.mark.answer(key, |ran| ran == Some(Ran::Lost)),
                Answer::Refused { status, .. } if *status < 500 => v.owner.mark.answer(key, |ran| matches!(ran, None | Some(Ran::Lost))),
                _ => v.owner.mark.answer(key, |_| true),
            };
            return Ok(());
        }
        if matches!(answer, Answer::Dropped(_)) {
            v.owner.dropped(on);
        }
        if matches!(answer, Answer::Dropped(_)) && !v.owner.may_be_superseded(on.node) {
            let text = format!("step {step}: node {} dropped unpublished writes of volume {vol}, which nobody took from it; {}", on.node, story(v));
            return Err(broken("ownership", "owner_dropped_writes", text));
        }
        if (op == Control::RollbackLate || late) && request == Request::Rollback && v.returned {
            let text = format!("step {step}: the rollback a refusal named was accepted after its writer crashed, came back and acknowledged a write to volume {vol}; {}", story(v));
            return Err(broken("ownership", "rolled_back_a_returned_writer", text));
        }
        // A cut asked for again is answered with the first one (`ARCHITECTURE.md`, "An owned cut is idempotent"), whenever it is asked again.
        let asked = match request {
            Request::Snapshot => self.first.iter().find(|(s, r, _)| *s == step && *r == request).map_or(at, |f| f.2.min(at)),
            _ => at,
        };
        // A superseded holder's detach that says what it dropped promises nothing.
        let publishes = matches!(request, Request::Detach | Request::Drain | Request::Snapshot | Request::Tag) && !matches!(answer, Answer::Dropped(_));
        if publishes && v.owner.published_stale(on, asked) {
            let text = format!("step {step}: node {} answered {request:?} of volume {vol} Ok, owing a write acknowledged after it was superseded; {}", on.node, story(v));
            return Err(broken("ownership", "old_owner_published", text));
        }
        // A cut and a tag write the head even with nothing dirty (`write_cache/flush.rs`, `commit_cut`; `block/router.rs`, `tag_export`).
        if matches!(request, Request::Snapshot | Request::Tag) && v.owner.replaced(on.node, asked) {
            let text = format!("step {step}: node {} answered {request:?} of volume {vol} Ok after a newer owner had attached; {}", on.node, story(v));
            return Err(broken("ownership", "old_owner_published", text));
        }
        let here = v.owner.holds(on.node) && v.owner.reign == reign;
        match request {
            Request::Create | Request::Attach => {
                self.resident.insert((on, vol), token);
                // A process that serves the volume answers the same attach again from what it holds, reading nothing from the store (`ARCHITECTURE.md`,
                // "Restamp"), so a repeat claims nothing: the holder is whoever it was.
                if !self.opened.insert((on, vol, token)) && late {
                    v.owner.mark.answer(key, |ran| matches!(ran, None | Some(Ran::Lost)));
                    return Ok(());
                }
                // The fence: a token older than the one a newer attach was answered with is refused (`ARCHITECTURE.md`, "Fork from Snapshot" and
                // the head's `attach`: seizes above, adopts equal, refuses below).
                if v.owner.below_the_fence(token, at) {
                    let text = format!(
                        "step {step}: node {} answered {request:?} of volume {vol} Ok with {token:?}, after a newer token had attached; {}",
                        on.node,
                        story(v)
                    );
                    return Err(broken("ownership", "attached_below_the_fence", text));
                }
                // The head of a fork is under its source's prefix and a plain create's under its own name: they are two volumes, so the mark that
                // forks nobody was answered Ok left is not the one this create meets. Only an earlier plain create elsewhere may have set that.
                if matches!(op, Control::Create { .. }) && v.owner.holder.is_none() && v.blank.iter().all(|d| *d == disk) {
                    v.owner.mark = Mark::default();
                    v.owner.mark.send(key, on.node, Ask::Attach(disk));
                }
                let Ok(served) = v.owner.attached(key, disk, token, now) else {
                    let text = format!("step {step}: volume {vol} was opened on node {} while its writer's cache was elsewhere or lost; {}", on.node, story(v));
                    return Err(broken("ownership", "served_a_lost_cache", text));
                };
                self.serve(vol, served);
                // A head made for another source is another volume's, and never adopted (`RouterError::HeadConflict`): an Ok is of the source this
                // request names. A plain create names none.
                let mut forks = std::mem::take(&mut self.volumes.get_mut(&vol).expect("it was here").forking);
                if let Control::Fork { from, .. } = op {
                    forks.retain(|f| f.from == from);
                }
                let mut origin: Option<Rc<Cut>> = None;
                for f in forks {
                    let from = f.from;
                    let Some(copy) = self.source(&f) else {
                        let text = format!("step {step}: node {} answered a fork of {from:?} Ok, which was purged before the fork was asked for", on.node);
                        return Err(broken("data", "fork_of_nothing", text));
                    };
                    origin = Some(match origin {
                        Some(other) => other.either(&copy),
                        None => copy,
                    });
                }
                if origin.is_some() {
                    self.volumes.get_mut(&vol).expect("it was here").origin = origin;
                }
            }
            Request::Detach => {
                // The handler is closed before the last drain, so every write answered before this answer is published.
                if v.owner.detached(key, disk) && v.owner.reign == reign && publishes {
                    v.cover(now, true);
                }
            }
            Request::Drain if here => v.cover(at, true),
            Request::Snapshot => {
                if here {
                    // The first cut holds nothing written since it was first asked for.
                    v.cover(asked, true);
                }
                if let (Control::Snapshot, Answer::Snapshot(seq)) = (op, answer)
                    && !self.stale.contains(&step)
                    && !late
                    && !v.snapshots.iter().any(|(s, _)| s == seq)
                {
                    let (seq, rot) = (*seq, self.uploaded(vol));
                    let v = self.volumes.get_mut(&vol).expect("it was here");
                    let copy = Cut::of(vol, &v.pages, rot, v.origin.as_ref(), at, now);
                    v.snapshots.push((seq, copy));
                }
            }
            Request::Rollback => {
                v.rolled.insert(step);
                v.owner.rolled_back(key);
            }
            Request::Purge => {
                self.purged.insert(vol, self.now);
                self.keep(vol);
                self.volumes.remove(&vol);
                self.hits.retain(|h| h.vol != vol);
                for f in self.volumes.values_mut().flat_map(|v| &mut v.forking) {
                    f.purged |= matches!(f.from, Source::Volume(from) | Source::Snapshot(from, _) if from == vol);
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// A bless that answered. One that was refused, or never answered, promises nothing of its name.
    fn blessed(&mut self, step: StepId, answer: &Answer) -> Result<(), Violation> {
        let Some((base, image)) = self.blessing.remove(&step) else { return Ok(()) };
        if !matches!(answer, Answer::Ok) {
            return Ok(());
        }
        let copy = Cut::image(crate::history::image_pages(image), self.now);
        self.published(step, base, copy)
    }

    /// A bless or a promote of `base` answered Ok with `copy`. A base is never replaced (`ARCHITECTURE.md`, "A bless never replaces another
    /// writer's base"): another Ok of the name is of the same content.
    fn published(&mut self, step: StepId, base: u8, copy: Rc<Cut>) -> Result<(), Violation> {
        match self.bases.get(&base) {
            Some(held) if !held.may_equal(&copy) => {
                let text = format!("step {step}: base-{base} was answered published again, with other content than before");
                Err(broken("copies", "base_replaced", text))
            }
            Some(_) => Ok(()),
            None => {
                self.bases.insert(base, copy);
                Ok(())
            }
        }
    }

    /// `vol` is served as `served` says.
    fn serve(&mut self, vol: Vol, served: Served) {
        let Served::Reloaded { same_disk } = served else { return };
        self.keep(vol);
        let now = self.now;
        let v = self.volumes.get_mut(&vol).expect("the caller holds it");
        v.pages.values_mut().for_each(|p| p.reload(now, same_disk));
    }

    /// Values of `of` are about to be removed: every fork of it still open may already have them.
    fn keep(&mut self, of: Vol) {
        let rot = self.uploaded(of);
        let Some(src) = self.volumes.get(&of) else { return };
        let cuts: Vec<(Vol, Source, Rc<Cut>)> = self
            .volumes
            .iter()
            .flat_map(|(child, v)| v.forking.iter().map(|f| (*child, f)))
            .filter_map(|(child, f)| match f.from {
                Source::Volume(from) if from == of => {
                    Some((child, f.from, Cut::of(of, &src.pages, rot.clone(), src.origin.as_ref(), f.sent, self.now)))
                }
                Source::Snapshot(from, nth) if from == of => src.snapshots.get(usize::from(nth)).map(|(_, copy)| (child, f.from, Rc::clone(copy))),
                _ => None,
            })
            .collect();
        for (child, from, cut) in cuts {
            let forking = &mut self.volumes.get_mut(&child).expect("just listed").forking;
            forking.iter_mut().find(|f| f.from == from).expect("just listed").had.push(cut);
        }
    }

    /// What the fork answered now was made from. `None`: it was gone before it was asked for.
    fn source(&mut self, f: &Forking) -> Option<Rc<Cut>> {
        let (now, from, sent, had, or_blank) = (self.now, f.from, f.sent, &f.had[..], f.or_blank);
        let copy = match from {
            Source::Volume(of) => {
                let rot = self.uploaded(of);
                match self.volumes.get_mut(&of).filter(|_| !f.purged) {
                    Some(v) => {
                        // A fork of a live volume is a snapshot of it, which publishes it.
                        if !or_blank {
                            v.cover(sent, true);
                        }
                        Some(Cut::of(of, &v.pages, rot, v.origin.as_ref(), sent, now).or(had))
                    }
                    None => had.split_last().map(|(last, before)| Rc::clone(last).or(before)),
                }
            }
            Source::Snapshot(of, nth) => {
                let copy = || self.volumes.get(&of).filter(|_| !f.purged)?.snapshots.get(usize::from(nth)).map(|(_, copy)| copy);
                had.first().or_else(copy).cloned()
            }
            Source::Base(base) => Some(Rc::clone(&self.bases[&base])),
        }?;
        Some(if or_blank { copy.or_blank() } else { copy })
    }

    /// A stopping daemon drains, and clears the writer mark of what it drained clean (`block/router.rs`, `close_export`): a call that is never
    /// answered, so either mark may be left.
    fn stopping(&mut self, step: StepId, node: NodeId) {
        let disk = self.disk(node);
        for v in self.volumes.values_mut() {
            v.owner.mark.send((step, u32::MAX), node, Ask::Release(disk));
        }
    }

    /// Whether the next open of `vol` on `node` may be one after a power loss though the machine ran on.
    fn loose(&self, node: NodeId, vol: Vol) -> bool {
        self.excuses.get(&node).is_some_and(|e| {
            e.syncs_failed(vol) >= 2 || e.reads_failed.is_some_and(|since| self.at < since + READS_FAIL)
        })
    }

    /// An excuse arose while no daemon of `node` is up: the open to come may already be a loose one.
    fn reopens_loose(&mut self, node: NodeId) {
        if self.died.get(&node).is_none_or(|died| self.up.get(&node).is_some_and(|up| up > died)) {
            return;
        }
        let (now, disk) = (self.now, self.disk(node));
        let loose: Vec<Vol> = self.volumes.iter().filter(|(vol, v)| v.owner.holder == Some(disk) && self.loose(node, **vol)).map(|(vol, _)| *vol).collect();
        for vol in loose {
            self.keep(vol);
            self.volumes.get_mut(&vol).expect("just listed").pages.values_mut().for_each(|p| p.crash(now, false, &BTreeSet::new()));
        }
    }

    /// `ARCHITECTURE.md` ("What Is NOT Verified"): after a power loss, a flipped record that no later one witnesses reads as a torn tail. Only
    /// what was never published can go, and only from the disk that holds the volume.
    fn lost_tail(&mut self, node: NodeId, vol: Vol) {
        let disk = self.disk(node);
        if self.volumes.get(&vol).is_none_or(|v| v.owner.holder != Some(disk)) {
            return;
        }
        self.keep(vol);
        let v = self.volumes.get_mut(&vol).expect("just found");
        v.story.push(format!("node{node} lost the unwitnessed end of its WAL to a flipped bit"));
        v.pages.values_mut().for_each(|p| p.lose_tail());
    }

    fn down(&mut self, boot: Boot, left: DiskLeft) {
        // The other process of a handoff has the files open already: what failed under this one is still its to know.
        let shared = left == DiskLeft::Whole && (self.handing.get(&boot.node) == Some(&boot.boot) || self.up.get(&boot.node).is_some_and(|&up| up > boot.boot));
        if self.handing.get(&boot.node) == Some(&boot.boot) && left == DiskLeft::Whole {
            self.handing.remove(&boot.node);
            let next = Boot { boot: boot.boot + 1, ..boot };
            let taken: Vec<_> = self.opened.iter().filter(|(on, ..)| *on == boot).map(|&(_, vol, token)| (next, vol, token)).collect();
            self.opened.extend(taken);
            let served: Vec<_> = self.resident.iter().filter(|((on, _), _)| *on == boot).map(|(&(_, vol), &token)| ((next, vol), token)).collect();
            self.resident.extend(served);
        }
        let died = self.died.entry(boot.node).or_default();
        *died = (*died).max(boot.boot);
        let (now, disk) = (self.now, self.disk(boot.node));
        let held: Vec<Vol> = self.volumes.iter().filter(|(_, v)| v.owner.holder == Some(disk)).map(|(vol, _)| *vol).collect();
        // What a handoff's device gave to a later boot is still that boot's to answer.
        let carried: BTreeSet<StepId> = self
            .calls
            .iter()
            .filter(|(_, c)| matches!(c, Call::Io { on, .. } if on.node == boot.node && on.boot > boot.boot))
            .map(|((step, _), _)| *step)
            .collect();
        self.volumes.values_mut().for_each(|v| v.owner.mark.ended(boot.node));
        for vol in held {
            let loose = left == DiskLeft::SyncedAtLeast || (left == DiskLeft::Whole && self.loose(boot.node, vol));
            if loose {
                self.keep(vol);
            }
            let unrecorded = self.excuses.get(&boot.node).is_some_and(|e| e.syncs_failed(vol) > 0) && !self.latched.contains(&(boot, vol));
            let v = self.volumes.get_mut(&vol).expect("just listed");
            v.story.push(format!("{boot:?} died, leaving {left:?}"));
            match left {
                DiskLeft::Nothing => {}
                _ if loose => v.pages.values_mut().for_each(|p| p.crash(now, left == DiskLeft::SyncedAtLeast, &carried)),
                _ => v.pages.values_mut().for_each(|p| p.kill(now, unrecorded, &carried)),
            }
        }
        if left != DiskLeft::Whole {
            self.excuses.remove(&boot.node);
        } else if !shared && let Some(e) = self.excuses.get_mut(&boot.node) {
            // The next open is judged by what was just said of it, and starts clean or latched.
            e.failed_syncs.clear();
        }
        if left == DiskLeft::Nothing {
            self.epochs.insert(boot.node, disk.epoch + 1);
        }
    }
}

fn story(v: &Volume) -> String {
    format!("since: {}", v.story.join(" | "))
}
