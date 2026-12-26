//! What a trim promises beyond what one page may hold (`sim/ARCHITECTURE.md`, "Layer 4", Trim). The page's own rules are [`super::data`]'s: a whole block
//! of an acknowledged trim reads zeros, a block it covers in part is as it was, and both across crashes, copies and forks. Here:
//!
//! * **A block is emptied whole or not at all** (`trim_half_applied`): of a trim nobody was answered Ok, no block reads zeros on one page and on
//!   another what that page held before it.
//! * **A write beside a trim is not torn by it** (`trim_tore_a_write`): the pages a write and a trim of one block share all show the write, or all
//!   show the trim.
//! * **A trim asks the store for nothing** (`trim_asked_the_store`).
//! * **A full disk refuses no trim of whole blocks** (`trim_refused_full_disk`), except one that must be durable when it is answered (FUA): its
//!   flush writes to the disk, and fails there as any flush does.
//! * **What is stored is what is there**, of a drained and quiet volume: `stored_bytes` counts exactly the blocks that hold data
//!   (`stored_bytes_counts_empty`, `stored_bytes_misses_data`), and once a compaction has looked at every chunk, a chunk with no data names no
//!   pack (`empty_chunk_has_pack`).
//!
//! The first two need one cause to be certain, so they are judged only of pages where every other request is certainly older than one write, and
//! only while nothing has happened that lets a block be a mix of both: a power loss or a lost disk, a failed or damaged sync or file, or
//! another node taking the volume. Only a read by the machine that took the trim and the write is judged: a volume read elsewhere may have
//! been taken over with what was not uploaded accepted as lost.
use super::content::Time;
use super::{Rule, Violation};
use crate::history::{Answer, Boot, Chunks, DiskLeft, Event, Page, Request, What, holds};
use crate::plan::{BLOCK_PAGES, Fault, Io, StepId, Vol, zero_bytes, zeroed};
use std::collections::{BTreeMap, BTreeSet};

const BLOCK_BYTES: u64 = BLOCK_PAGES as u64 * crate::history::PAGE as u64;

struct Op {
    on: Boot,
    /// What a write's pages hold; `None` for a trim or a write of zeros.
    value: Option<Page>,
    trim: bool,
    /// A trim of whole blocks and nothing else, that is not also a flush (FUA).
    needs_no_room: bool,
    sent: Time,
    /// Answered, or its process died with it.
    ended: Option<Time>,
    ok: bool,
}

struct Audit {
    stored: Option<u64>,
    chunks: Chunks,
    compacted: bool,
    /// The blocks the reads found something in.
    full: BTreeSet<u32>,
    /// A read failed: the count is not known.
    unread: bool,
}

/// What one block of one trim has been seen to be: per write, a page that shows the trim over it, and a page that shows it over the trim.
#[derive(Default)]
struct Seen {
    emptied: BTreeMap<StepId, u32>,
    kept: BTreeMap<StepId, u32>,
}

#[derive(Default)]
pub struct Trim {
    now: Time,
    ops: BTreeMap<StepId, Op>,
    pages: BTreeMap<(Vol, u32), Vec<StepId>>,
    /// How many writes hold each value: a value written twice says nothing of which write is read.
    values: BTreeMap<Page, u32>,
    reads: BTreeMap<StepId, (Vol, u32, Boot, Time)>,
    seen: BTreeMap<(StepId, u32), Seen>,
    /// Since when a block may be a mix, for every volume and for one.
    disturbed: Time,
    disturbed_vol: BTreeMap<Vol, Time>,
    /// A bit was flipped somewhere: a block of zeros may no longer be one.
    flipped: bool,
    audits: BTreeMap<Vol, Audit>,
}

fn broken(kind: &str, text: String) -> Violation {
    Violation { rule: "trim".into(), kind: kind.into(), text }
}

impl Rule for Trim {
    fn name(&self) -> &'static str {
        "trim"
    }

    fn see(&mut self, event: &Event) -> Result<(), Violation> {
        self.now += 1;
        match &event.what {
            What::Io { step, vol, on, io } => self.sent(*step, *vol, *on, *io),
            What::Answer { step, call: 0, answer } => return self.answered(*step, answer),
            What::Reissued { step, on } => {
                if let Some(op) = self.ops.get_mut(step) {
                    op.on = *on;
                }
            }
            What::Down { boot, disk } => {
                let now = self.now;
                for op in self.ops.values_mut().filter(|op| op.on == *boot && op.ended.is_none()) {
                    op.ended = Some(now);
                }
                if *disk != DiskLeft::Whole {
                    self.disturbed = now;
                }
            }
            What::Control { vol, request: Request::Create | Request::Attach | Request::Rollback, .. } => {
                self.disturbed_vol.insert(*vol, self.now);
            }
            What::Stale { .. } | What::SyncFailed { .. } | What::LostTail { .. } | What::Fault { fault: Fault::FailReads { .. }, .. } => {
                self.disturbed = self.now;
            }
            What::Rotted { .. } | What::Fault { fault: Fault::FlipBits { .. }, .. } => {
                self.disturbed = self.now;
                self.flipped = true;
            }
            What::TrimAsked { step, request } => {
                return Err(broken("trim_asked_the_store", format!("step {step}: the trim asked the store for {request}")));
            }
            What::Audit { vol, stored, chunks, compacted, .. } => {
                let audit = Audit { stored: *stored, chunks: chunks.clone(), compacted: *compacted, full: BTreeSet::new(), unread: false };
                self.audits.insert(*vol, audit);
            }
            What::AuditEnd { vol } => return self.audited(*vol),
            _ => {}
        }
        Ok(())
    }
}

impl Trim {
    fn sent(&mut self, step: StepId, vol: Vol, on: Boot, io: Io) {
        let (value, trim, pages) = match io {
            Io::Write { page, pages, fill, .. } => (Some(holds(step, fill)), false, page..page + pages),
            Io::Zero { page, pages, trim, cut, .. } => (None, trim, zeroed(page, pages, trim, cut)),
            Io::Read { page, .. } => {
                self.reads.insert(step, (vol, page, on, self.now));
                return;
            }
            Io::Flush => return,
        };
        let needs_no_room = match io {
            Io::Zero { page, pages, trim: true, fua: false, cut } => {
                let (offset, length) = zero_bytes(page, pages, cut);
                offset % BLOCK_BYTES == 0 && u64::from(length) % BLOCK_BYTES == 0
            }
            _ => false,
        };
        self.ops.insert(step, Op { on, value, trim, needs_no_room, sent: self.now, ended: None, ok: false });
        if let Some(value) = value {
            *self.values.entry(value).or_default() += 1;
        }
        for page in pages {
            self.pages.entry((vol, page)).or_default().push(step);
        }
    }

    fn answered(&mut self, step: StepId, answer: &Answer) -> Result<(), Violation> {
        if let Some((vol, first, on, sent)) = self.reads.remove(&step) {
            if let Some(audit) = self.audits.get_mut(&vol) {
                match answer {
                    Answer::Pages(got) => {
                        audit.full.extend((first..).zip(got).filter(|(_, p)| **p != Page::Zero).map(|(at, _)| at / BLOCK_PAGES));
                    }
                    _ => audit.unread = true,
                }
            }
            let Answer::Pages(got) = answer else { return Ok(()) };
            let mut blocks = BTreeSet::new();
            for (page, got) in (first..).zip(got) {
                self.read(vol, page, *got, (on, sent), &mut blocks);
            }
            for key in blocks {
                self.judge(vol, key, step)?;
            }
            return Ok(());
        }
        let now = self.now;
        let Some(op) = self.ops.get_mut(&step) else { return Ok(()) };
        if *answer != Answer::TimedOut {
            op.ended = Some(now);
            op.ok = *answer == Answer::Ok;
        }
        if let Answer::IoError(why) = answer
            && op.needs_no_room
            && (why.contains("NoSpace") || why.contains(&format!("errno {}", libc::ENOSPC)))
        {
            return Err(broken("trim_refused_full_disk", format!("step {step}: a trim of whole blocks was refused for want of room: {why}")));
        }
        Ok(())
    }

    /// Page `page` was read as `got` by a request sent at `sent`: what that says of each trim of it that had ended by then.
    fn read(&mut self, vol: Vol, page: u32, got: Page, (on, sent): (Boot, Time), blocks: &mut BTreeSet<(StepId, u32)>) {
        let Some(on_page) = self.pages.get(&(vol, page)) else { return };
        let since = self.disturbed.max(self.disturbed_vol.get(&vol).copied().unwrap_or(0));
        for &t in on_page {
            let trim = &self.ops[&t];
            let Some(trim_ended) = trim.ended.filter(|&at| trim.trim && at < sent && trim.sent > since && trim.on.node == on.node) else { continue };
            // The one write every other request of the page is certainly older than, if there is one.
            let others = || on_page.iter().filter(|&&s| s != t).map(|s| (*s, &self.ops[s]));
            let latest = others().max_by_key(|(_, op)| op.sent);
            let Some((w, write)) = latest.filter(|(w, write)| {
                write.ok && write.ended.is_some_and(|at| at < sent) && write.sent > since && write.on.node == on.node
                    && others().all(|(s, x)| s == *w || x.ended.is_some_and(|at| at < write.sent))
            }) else {
                continue;
            };
            let Some(value) = write.value else { continue };
            // Sent after the trim was over: it says nothing of the trim.
            if write.sent > trim_ended {
                continue;
            }
            let key = (t, page / BLOCK_PAGES);
            let seen = self.seen.entry(key).or_default();
            if got == Page::Zero {
                seen.emptied.insert(w, page);
            } else if got == value && self.values.get(&value) == Some(&1) {
                seen.kept.insert(w, page);
            } else {
                continue;
            }
            blocks.insert(key);
        }
    }

    fn judge(&self, vol: Vol, (t, block): (StepId, u32), read: StepId) -> Result<(), Violation> {
        let trim = &self.ops[&t];
        let seen = &self.seen[&(t, block)];
        // The same write, on one page under the trim and on another over it.
        let before = |w: &StepId| self.ops[w].ended.is_some_and(|at| at < trim.sent);
        if let Some((w, at)) = seen.emptied.iter().find(|(w, _)| !before(w) && seen.kept.contains_key(w)) {
            let text = format!(
                "step {read}: in block {block} of volume {vol}, page {at} shows the trim of step {t} over the write of step {w} and page {} shows that write over the trim",
                seen.kept[w]
            );
            return Err(broken("trim_tore_a_write", text));
        }
        // Not answered Ok: what was there before it is all gone, or all there.
        if !trim.ok {
            let emptied = seen.emptied.iter().find(|(w, _)| before(w));
            let kept = seen.kept.iter().find(|(w, _)| before(w));
            if let (Some((_, empty)), Some((w, held))) = (emptied, kept) {
                let text = format!(
                    "step {read}: the trim of step {t}, not answered Ok, emptied page {empty} of block {block} of volume {vol} and left page {held} holding the write of step {w}"
                );
                return Err(broken("trim_half_applied", text));
            }
        }
        Ok(())
    }

    fn audited(&mut self, vol: Vol) -> Result<(), Violation> {
        let Some(audit) = self.audits.remove(&vol) else { return Ok(()) };
        if audit.compacted {
            for (chunk, packs) in &audit.chunks {
                let mut newest = BTreeMap::new();
                for &(block, data) in packs.iter().flatten() {
                    newest.insert(block, data);
                }
                if !packs.is_empty() && !newest.values().any(|&data| data) {
                    let entries: Vec<usize> = packs.iter().map(Vec::len).collect();
                    let text = format!(
                        "volume {vol}: chunk {chunk} holds no data and its manifest still names {} pack(s), of {entries:?} entries, after a compaction looked at every chunk",
                        packs.len()
                    );
                    return Err(broken("empty_chunk_has_pack", text));
                }
            }
        }
        let Some(stored) = audit.stored.filter(|_| !audit.unread && !self.flipped) else { return Ok(()) };
        let (counted, there) = (stored / BLOCK_BYTES, audit.full.len() as u64);
        let text = || format!("volume {vol}: stored_bytes counts {counted} blocks, and {there} of its blocks hold data: {:?}", audit.full);
        if stored % BLOCK_BYTES != 0 || counted > there {
            return Err(broken("stored_bytes_counts_empty", text()));
        }
        if counted < there {
            return Err(broken("stored_bytes_misses_data", text()));
        }
        Ok(())
    }
}
