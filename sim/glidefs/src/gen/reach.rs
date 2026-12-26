//! How often each rare situation truly happened in a story, from its history alone. One that stays at zero over many seeds is a hole in the
//! simulator, and says more than line coverage. The list follows "What a story must reach" in `sim/ARCHITECTURE.md`, line by line.
use crate::history::{Answer, Boot, DiskLeft, Event, Request, Token, What};
use crate::plan::{
    Act, Control, Fault, Fill, GuestPath, Heads, Io, LinkFault, NodeId, Plan, Setup, Source, StepId, Store, VOLUME_PAGES, Vol, zero_bytes, zeroed,
};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

/// Every situation, so a zero shows, with the part of the world it cannot happen without, as [`unbuilt`] names it (empty: none).
const SITUATIONS: [(&str, &str); 103] = [
    // Guests write over ublk.
    ("guest write through the handler", ""),
    ("guest write through zero-copy", "zero copy"),
    // Flushes, compaction and large packs.
    ("wrote past the flush threshold", "flush threshold"),
    ("wrote bytes that do not compress", ""),
    ("upload sent in parts", ""),
    ("store link narrowed", ""),
    // Collection while guests write.
    ("gc deleted something", ""),
    ("write during a gc pass", ""),
    ("gc pass with no grace", "gc grace"),
    ("gc deleted something with no grace", "gc grace"),
    ("collector killed during a pass", "collector kill"),
    // Equal content.
    ("equal bytes written again", ""),
    ("equal bytes written during a gc pass", ""),
    // A replaced node whose guest runs.
    ("takeover from a live owner", ""),
    ("takeover from a stalled owner", ""),
    ("superseded owner acked a write", "stale"),
    ("superseded owner acked a flush", "stale"),
    ("old holder's call during the new one's", "stale"),
    ("attached back to an earlier holder", ""),
    // The daemon restarts under guests.
    ("handoff reached a new boot", "handoff"),
    ("handoff under writes", "handoff"),
    ("stop reached a new boot", "stop"),
    ("crash with unflushed writes", ""),
    ("crash during a write", ""),
    ("crash during a flush", ""),
    ("crash during a call", ""),
    ("crash during an attach", ""),
    // Two head stores, which fail apart from the objects.
    ("story with DynamoDB heads", ""),
    ("story with S3 heads", "s3 heads"),
    ("story whose pack-index cache keeps nothing", "no indexes kept"),
    ("one store's link failed", "one store's link"),
    // Blessed bases.
    ("base blessed", ""),
    ("base forked", ""),
    ("image blessed", ""),
    ("two blesses at once", ""),
    ("bless killed or refused", ""),
    ("bless abandoned", ""),
    // Damage.
    ("bits flipped on a disk", "flipped bits"),
    ("disk reads failed", "failed reads"),
    ("replies damaged", "damaged replies"),
    // Data kept: read with no cache to lean on.
    ("read on an empty disk at the end", ""),
    ("copy read on an empty disk at the end", ""),
    // The seams between calls.
    ("attach answered cache_lost", ""),
    ("loss accepted", ""),
    ("refused as superseded or fenced", ""),
    ("write racing a snapshot", ""),
    ("write racing a fork", ""),
    ("purged name created again", ""),
    ("purge during a gc pass", ""),
    ("create cut off by a crash", ""),
    ("flush answered after a failed one", ""),
    ("power loss", ""),
    ("disk lost", ""),
    ("disk full", ""),
    ("syncs failed", ""),
    ("clock skewed", ""),
    ("store link failed", ""),
    ("no answer in time", ""),
    // An untidy caller and guest.
    ("request delivered late or twice", ""),
    ("caller gave up", ""),
    ("power loss just after a purge", ""),
    ("volume withheld at settle", ""),
    ("guest request given to a successor", "handoff"),
    ("two attaches of a volume in flight on two nodes", ""),
    ("two attaches of a volume in flight on one node", ""),
    ("fork sent again by a node that lost its cache and kept its name", ""),
    // Guests delete, and compaction drops what they deleted.
    ("trim through the handler", ""),
    ("trim through zero-copy", "zero copy"),
    ("trim of whole blocks only", ""),
    ("trim with partial edges", ""),
    ("trim that covers no whole block", ""),
    ("trim at a 512-byte offset", ""),
    ("trim across chunks", ""),
    ("trim of a whole chunk", ""),
    ("trim of the whole volume", ""),
    ("trim of never-written blocks", ""),
    ("trim of a fork's inherited blocks", ""),
    ("trim of published blocks", ""),
    ("trim just after an upload ended", ""),
    ("trim while an upload was under way", ""),
    ("trim while its chunk was compacted", ""),
    ("trim while a snapshot was cut", ""),
    ("trim while a drain or detach was under way", ""),
    ("trim of blocks another boot published", ""),
    ("trim racing a write of its block", ""),
    ("trim racing write zeroes of its block", ""),
    ("trim on a full disk", ""),
    ("trim after a failed sync", ""),
    ("crash during a trim", ""),
    ("handoff with a trim in flight", "handoff"),
    ("process death after an unflushed trim", ""),
    ("power loss after an unflushed trim", ""),
    ("power loss after a flushed trim", ""),
    ("handoff after a trim", "handoff"),
    ("trim sent while a handoff was under way", "handoff"),
    ("trimmed block written again", ""),
    ("trimmed block read back", ""),
    ("snapshot cut after a trim", ""),
    ("fork taken after a trim", ""),
    ("compaction of a chunk with an emptied block", ""),
    ("compaction emptied a chunk", ""),
    ("stored bytes audited after a trim", ""),
    ("audit after compaction of a trimmed volume", ""),
];

/// The part a situation that never happened may be waiting for.
pub fn needs(situation: &str) -> &'static str {
    SITUATIONS.iter().find(|s| s.0 == situation).map_or("", |s| s.1)
}

/// The parts of the plan the world did not do as asked: what it said it does not simulate, and where what it ran with is not what was asked.
pub fn unbuilt(plan: &Plan, history: &[Event]) -> BTreeSet<&'static str> {
    let act = |id: StepId| plan.steps.iter().find(|s| s.id == id).map(|s| &s.act);
    let mut parts = BTreeSet::new();
    for e in history {
        match e.what {
            What::NotSimulated { step } => {
                parts.insert(match act(step) {
                    Some(Act::Stale(..)) => "stale",
                    Some(Act::Chaos(Fault::Handoff { .. })) => "handoff",
                    Some(Act::Chaos(Fault::Stop { .. })) => "stop",
                    Some(Act::Chaos(Fault::FailReads { .. })) => "failed reads",
                    Some(Act::Chaos(Fault::FlipBits { .. })) => "flipped bits",
                    Some(Act::Chaos(Fault::Link { what: LinkFault::Damaged { .. }, .. })) => "damaged replies",
                    Some(Act::Chaos(Fault::Link { .. })) => "one store's link",
                    _ => "another act",
                });
            }
            What::Skipped { step, .. } => {
                if let Some(Act::Chaos(Fault::Kill { node, .. })) = act(step)
                    && *node == plan.nodes
                {
                    parts.insert("collector kill");
                }
            }
            What::Built(built) => {
                let Setup { heads, path, flush_blocks, forgets_indexes } = plan.setup;
                if built.forgets_indexes != forgets_indexes {
                    parts.insert("no indexes kept");
                }
                if built.heads != heads {
                    parts.insert("s3 heads");
                }
                if built.path != path {
                    parts.insert("zero copy");
                }
                if built.flush_blocks != flush_blocks {
                    parts.insert("flush threshold");
                }
            }
            What::GcBegan { step, grace_ms } => {
                if matches!(act(step), Some(Act::Gc { grace_ms: asked }) if *asked != grace_ms) {
                    parts.insert("gc grace");
                }
            }
            _ => {}
        }
    }
    parts
}

#[derive(Default)]
struct Seen {
    counts: BTreeMap<&'static str, u32>,
    built: Setup,
    nodes: NodeId,
    /// Writes and calls sent and not answered.
    ios: BTreeMap<StepId, (Boot, Vol, Io)>,
    calls: BTreeMap<(StepId, u32), (Boot, Vol, Control, Request, Token)>,
    /// The blocks with acknowledged writes no flush covers, by the boot that took them.
    dirty: BTreeMap<(Boot, Vol), BTreeSet<u32>>,
    /// Where each volume was last attached, and at what token.
    owner: BTreeMap<Vol, (Boot, Token)>,
    /// Every node that has held the volume since it was made.
    held: BTreeMap<Vol, BTreeSet<NodeId>>,
    /// The nodes told to hand over whose new daemon is not up yet.
    handing: BTreeSet<NodeId>,
    stalled: BTreeMap<NodeId, Duration>,
    handoff: BTreeSet<NodeId>,
    stopping: BTreeSet<NodeId>,
    purged: BTreeSet<Vol>,
    /// When each node last answered a purge Ok.
    rid: BTreeMap<NodeId, Duration>,
    /// The fork creates sent, by step, with the node; and whether that node has lost its cache since and kept its name.
    forks: BTreeMap<StepId, (NodeId, bool)>,
    /// The collector run going on, and its grace.
    gc: Option<(StepId, u32)>,
    failed_flush: BTreeSet<Vol>,
    settled: bool,
    /// The blesses and abandons not yet answered.
    blessing: BTreeSet<StepId>,
    abandoning: BTreeSet<StepId>,
    /// The nodes whose disk was emptied, or which first came up, after settle; and the volumes forked since.
    empty: BTreeSet<NodeId>,
    forked_late: BTreeSet<Vol>,
    deletes: Deletes,
}

/// What the story knows of each block (`(volume, block)`), for the trim situations.
#[derive(Default)]
struct Deletes {
    at: Duration,
    /// Written and answered Ok since the last trim of it.
    written: BTreeSet<(Vol, u32)>,
    /// Held by a fork from its source.
    inherited: BTreeSet<(Vol, u32)>,
    /// Written and since uploaded, by the boot that did.
    published: BTreeMap<(Vol, u32), Boot>,
    /// Emptied by an answered trim and not written since; `true`: an upload has ended since, so the store may name it empty.
    trimmed: BTreeMap<(Vol, u32), bool>,
    /// Answered trims no flush covers, by boot; and those one does.
    unflushed: BTreeSet<(Boot, Vol)>,
    flushed: BTreeSet<(Boot, Vol)>,
    uploading: BTreeSet<NodeId>,
    uploaded_at: BTreeMap<NodeId, Duration>,
    compacting: BTreeSet<(NodeId, u32)>,
    full_until: BTreeMap<NodeId, Duration>,
    sync_failed: BTreeSet<NodeId>,
}

const CHUNK_BLOCKS: u32 = 1024;

fn blocks(pages: std::ops::Range<u32>) -> std::ops::Range<u32> {
    if pages.is_empty() { 0..0 } else { pages.start / BLOCK_PAGES..(pages.end - 1) / BLOCK_PAGES + 1 }
}

/// Blocks of a volume, as the daemon counts them against its flush threshold (128 KiB).
const BLOCK_PAGES: u32 = 32;

impl Seen {
    fn hit(&mut self, what: &'static str) {
        *self.counts.get_mut(what).expect("a listed situation") += 1;
    }

    fn down(&mut self, boot: Boot, disk: DiskLeft) {
        match disk {
            DiskLeft::Whole => {}
            DiskLeft::SyncedAtLeast => self.hit("power loss"),
            DiskLeft::Nothing => {
                self.hit("disk lost");
                if self.settled {
                    self.empty.insert(boot.node);
                }
            }
        }
        if self.dirty.iter().any(|((b, _), blocks)| *b == boot && !blocks.is_empty()) {
            self.hit("crash with unflushed writes");
        }
        let ios: Vec<Io> = self.ios.values().filter(|i| i.0 == boot).map(|i| i.2).collect();
        if ios.iter().any(|io| matches!(io, Io::Zero { trim: true, .. })) {
            self.hit("crash during a trim");
        }
        let (unflushed, flushed) = (self.deletes.unflushed.iter().any(|k| k.0 == boot), self.deletes.flushed.iter().any(|k| k.0 == boot));
        match disk {
            DiskLeft::Whole if unflushed => self.hit("process death after an unflushed trim"),
            DiskLeft::SyncedAtLeast => {
                if unflushed {
                    self.hit("power loss after an unflushed trim");
                }
                if flushed {
                    self.hit("power loss after a flushed trim");
                }
            }
            _ => {}
        }
        // A handoff's successor, or a restart, takes what the process left: its trims count against the next death only once.
        self.deletes.unflushed.retain(|k| k.0 != boot);
        self.deletes.flushed.retain(|k| k.0 != boot);
        self.deletes.uploading.remove(&boot.node);
        self.deletes.compacting.retain(|k| k.0 != boot.node);
        self.deletes.sync_failed.remove(&boot.node);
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
        if calls.contains(&Request::Create) {
            self.hit("create cut off by a crash");
        }
        self.ios.retain(|_, i| i.0 != boot);
        self.calls.retain(|_, c| c.0 != boot);
        self.dirty.retain(|(b, _), _| *b != boot);
    }

    /// What has been written of `vol` is in the store.
    fn publish(&mut self, vol: Vol, by: Boot) {
        let d = &mut self.deletes;
        for &k in d.written.iter().filter(|k| k.0 == vol) {
            d.published.insert(k, by);
        }
        d.trimmed.iter_mut().filter(|(k, _)| k.0 == vol).for_each(|(_, up)| *up = true);
    }

    /// The situations a trim is in as it is sent.
    fn trim(&mut self, vol: Vol, on: Boot, page: u32, pages: u32, cut: [u16; 2]) {
        let (offset, length) = zero_bytes(page, pages, cut);
        let block = u64::from(BLOCK_PAGES) * crate::history::PAGE as u64;
        let whole = blocks(zeroed(page, pages, true, cut));
        if cut != [0, 0] {
            self.hit("trim at a 512-byte offset");
        }
        if whole.is_empty() {
            self.hit("trim that covers no whole block");
            return;
        }
        let aligned = offset % block == 0 && u64::from(length) % block == 0;
        self.hit(if aligned { "trim of whole blocks only" } else { "trim with partial edges" });
        if whole.start / CHUNK_BLOCKS != (whole.end - 1) / CHUNK_BLOCKS {
            self.hit("trim across chunks");
        }
        if whole.start.next_multiple_of(CHUNK_BLOCKS) + CHUNK_BLOCKS <= whole.end {
            self.hit("trim of a whole chunk");
        }
        if whole.start == 0 && whole.end >= VOLUME_PAGES / BLOCK_PAGES {
            self.hit("trim of the whole volume");
        }
        let d = &self.deletes;
        let any = |f: &dyn Fn((Vol, u32)) -> bool| whole.clone().any(|b| f((vol, b)));
        let ios = || self.ios.values().filter(|i| i.1 == vol);
        let overlaps = |page: u32, pages: u32| blocks(page..page + pages).any(|b| whole.contains(&b));
        let found = [
            ("trim of never-written blocks", any(&|k| !d.written.contains(&k) && !d.inherited.contains(&k) && !d.published.contains_key(&k))),
            ("trim of a fork's inherited blocks", any(&|k| d.inherited.contains(&k) && !d.written.contains(&k))),
            ("trim of published blocks", any(&|k| d.published.contains_key(&k))),
            ("trim of blocks another boot published", any(&|k| d.published.get(&k).is_some_and(|&by| by != on))),
            ("trim just after an upload ended", d.uploaded_at.get(&on.node).is_some_and(|&t| d.at - t < Duration::from_millis(20))),
            ("trim while an upload was under way", d.uploading.contains(&on.node)),
            ("trim while its chunk was compacted", d.compacting.iter().any(|&(n, c)| n == on.node && whole.start / CHUNK_BLOCKS <= c && c <= (whole.end - 1) / CHUNK_BLOCKS)),
            ("trim while a snapshot was cut", self.calls.values().any(|c| c.1 == vol && c.3 == Request::Snapshot)),
            ("trim while a drain or detach was under way", self.calls.values().any(|c| c.1 == vol && matches!(c.3, Request::Drain | Request::Detach))),
            ("trim racing a write of its block", ios().any(|i| matches!(i.2, Io::Write { page, pages, .. } if overlaps(page, pages)))),
            ("trim racing write zeroes of its block", ios().any(|i| matches!(i.2, Io::Zero { page, pages, trim: false, .. } if overlaps(page, pages)))),
            ("trim on a full disk", d.full_until.get(&on.node).is_some_and(|&t| d.at < t)),
            ("trim after a failed sync", d.sync_failed.contains(&on.node)),
        ];
        found.into_iter().filter(|f| f.1).for_each(|f| self.hit(f.0));
    }

    fn superseded(&self, vol: Vol, on: Boot) -> bool {
        self.owner.get(&vol).is_some_and(|(o, _)| o.node != on.node)
    }

    fn answered(&mut self, step: StepId, call: u32, answer: &Answer) {
        if self.gc.is_some_and(|(g, _)| g == step) {
            self.gc = None;
        }
        if *answer == Answer::TimedOut {
            self.hit("no answer in time");
        }
        if self.blessing.remove(&step) {
            self.hit(if *answer == Answer::Ok { "image blessed" } else { "bless killed or refused" });
        }
        if self.abandoning.remove(&step) && *answer == Answer::Ok {
            self.hit("bless abandoned");
        }
        let ok = matches!(answer, Answer::Ok | Answer::Pages(_) | Answer::Snapshot(_) | Answer::Dropped(_));
        if let Some((boot, vol, op, request, token)) = self.calls.remove(&(step, call)) {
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
                    if request == Request::Create {
                        if self.purged.remove(&vol) {
                            self.hit("purged name created again");
                        }
                        if matches!(op, Control::Fork { from: Source::Base(_), .. }) {
                            self.hit("base forked");
                        }
                        if self.settled && matches!(op, Control::Fork { .. }) {
                            self.forked_late.insert(vol);
                        }
                        self.held.remove(&vol);
                    }
                    let elsewhere = self.owner.get(&vol).is_some_and(|(o, _)| o.node != boot.node);
                    if request == Request::Attach && elsewhere && self.held.get(&vol).is_some_and(|h| h.contains(&boot.node)) {
                        self.hit("attached back to an earlier holder");
                    }
                    if let (Request::Create, Control::Fork { from, .. }) = (request, op)
                        && let Source::Volume(of) | Source::Snapshot(of, _) = from
                    {
                        let of_it = |k: &&(Vol, u32)| k.0 == of;
                        let held: Vec<u32> = self.deletes.written.iter().chain(&self.deletes.inherited).filter(of_it).map(|k| k.1).collect();
                        self.deletes.inherited.extend(held.into_iter().map(|b| (vol, b)));
                        if self.deletes.trimmed.keys().any(|k| k.0 == of) {
                            self.hit("fork taken after a trim");
                        }
                    }
                    self.held.entry(vol).or_default().insert(boot.node);
                    self.owner.insert(vol, (boot, token));
                }
                // The owner stays on record: an attach after a detach may still go back to an earlier holder.
                Request::Detach => {
                    self.publish(vol, boot);
                    self.dirty.remove(&(boot, vol));
                }
                Request::Purge => {
                    self.owner.remove(&vol);
                    self.held.remove(&vol);
                    self.dirty.remove(&(boot, vol));
                    self.purged.insert(vol);
                }
                Request::Snapshot => {
                    self.publish(vol, boot);
                    if self.deletes.trimmed.keys().any(|k| k.0 == vol) {
                        self.hit("snapshot cut after a trim");
                    }
                }
                Request::Drain => self.publish(vol, boot),
                Request::Rollback => self.hit("loss accepted"),
                Request::Promote => self.hit("base blessed"),
                _ => {}
            }
        } else if let Some((boot, vol, io)) = self.ios.remove(&step) {
            if io == Io::Flush && !ok {
                self.failed_flush.insert(vol);
            }
            if !ok {
                return;
            }
            match io {
                Io::Write { page, pages, fua, fill } => {
                    for b in blocks(page..page + pages) {
                        if self.deletes.trimmed.remove(&(vol, b)).is_some() {
                            self.hit("trimmed block written again");
                        }
                        self.deletes.written.insert((vol, b));
                    }
                    self.hit(match self.built.path {
                        GuestPath::Handler => "guest write through the handler",
                        GuestPath::ZeroCopy => "guest write through zero-copy",
                    });
                    match fill {
                        Fill::Own => {}
                        Fill::Noise => self.hit("wrote bytes that do not compress"),
                        Fill::Like(_) => self.hit("equal bytes written again"),
                    }
                    self.wrote(boot, vol, page, pages, fua);
                }
                Io::Zero { page, pages, trim, fua, cut } => {
                    let empty = zeroed(page, pages, trim, cut);
                    if !empty.is_empty() {
                        self.wrote(boot, vol, empty.start, empty.len() as u32, fua);
                    }
                    if trim {
                        self.hit(match self.built.path {
                            GuestPath::Handler => "trim through the handler",
                            GuestPath::ZeroCopy => "trim through zero-copy",
                        });
                        for b in blocks(empty) {
                            self.deletes.written.remove(&(vol, b));
                            self.deletes.inherited.remove(&(vol, b));
                            self.deletes.trimmed.insert((vol, b), false);
                        }
                        if fua {
                            self.deletes.flushed.insert((boot, vol));
                        } else {
                            self.deletes.unflushed.insert((boot, vol));
                        }
                    }
                }
                Io::Flush => {
                    if self.deletes.unflushed.remove(&(boot, vol)) {
                        self.deletes.flushed.insert((boot, vol));
                    }
                    if self.failed_flush.remove(&vol) {
                        self.hit("flush answered after a failed one");
                    }
                    if self.superseded(vol, boot) {
                        self.hit("superseded owner acked a flush");
                    }
                    self.dirty.remove(&(boot, vol));
                }
                Io::Read { page, pages } => {
                    if blocks(page..page + pages).any(|b| self.deletes.trimmed.contains_key(&(vol, b))) {
                        self.hit("trimmed block read back");
                    }
                    if self.settled && self.empty.contains(&boot.node) {
                        self.hit("read on an empty disk at the end");
                        if self.forked_late.contains(&vol) {
                            self.hit("copy read on an empty disk at the end");
                        }
                    }
                }
            }
        }
    }

    fn wrote(&mut self, boot: Boot, vol: Vol, page: u32, pages: u32, fua: bool) {
        if self.superseded(vol, boot) {
            self.hit("superseded owner acked a write");
        }
        if fua {
            return;
        }
        let dirty = self.dirty.entry((boot, vol)).or_default();
        let before = dirty.len();
        dirty.extend(page / BLOCK_PAGES..=(page + pages - 1) / BLOCK_PAGES);
        let now = dirty.len();
        if self.built.flush_blocks.is_some_and(|n| before < usize::from(n) && now >= usize::from(n)) {
            self.hit("wrote past the flush threshold");
        }
    }

    fn io(&mut self, step: StepId, vol: Vol, on: Boot, io: Io) {
        if let Io::Zero { page, pages, trim: true, cut, .. } = io {
            self.trim(vol, on, page, pages, cut);
        }
        if matches!(io, Io::Write { .. } | Io::Zero { .. }) {
            if self.calls.values().any(|c| c.1 == vol && c.3 == Request::Snapshot) {
                self.hit("write racing a snapshot");
            }
            if self.calls.values().any(|c| matches!(c.2, Control::Fork { from: Source::Volume(s), .. } if s == vol)) {
                self.hit("write racing a fork");
            }
            if self.gc.is_some() {
                self.hit("write during a gc pass");
                if matches!(io, Io::Write { fill: Fill::Like(_), .. }) {
                    self.hit("equal bytes written during a gc pass");
                }
            }
        }
        if self.superseded(vol, on) && self.calls.values().any(|c| c.1 == vol && c.0.node != on.node) {
            self.hit("old holder's call during the new one's");
        }
        self.ios.insert(step, (on, vol, io));
    }

    fn fault(&mut self, at: Duration, fault: Fault) {
        match fault {
            Fault::Stall { node, for_ms } => {
                self.stalled.insert(node, at + Duration::from_millis(u64::from(for_ms)));
            }
            Fault::Handoff { node } => {
                self.handing.insert(node);
                if self.ios.values().any(|i| i.0.node == node && matches!(i.2, Io::Zero { trim: true, .. })) {
                    self.hit("handoff with a trim in flight");
                }
                if self.deletes.unflushed.iter().chain(&self.deletes.flushed).any(|k| k.0.node == node) {
                    self.hit("handoff after a trim");
                }
                let writing = self.ios.values().any(|i| i.0.node == node && matches!(i.2, Io::Write { .. }));
                if writing || self.dirty.iter().any(|((b, _), blocks)| b.node == node && !blocks.is_empty()) {
                    self.hit("handoff under writes");
                }
                self.handoff.insert(node);
            }
            Fault::Stop { node } => {
                self.stopping.insert(node);
            }
            Fault::Kill { node, .. } if node >= self.nodes => {
                if self.gc.is_some() {
                    self.hit("collector killed during a pass");
                }
            }
            Fault::DiskFull { node, for_ms } => {
                self.hit("disk full");
                self.deletes.full_until.insert(node, at + Duration::from_millis(u64::from(for_ms)));
            }
            // Counted when one fails.
            Fault::FailSyncs { .. } => {}
            Fault::ClockSkew { .. } => self.hit("clock skewed"),
            Fault::FlipBits { .. } => self.hit("bits flipped on a disk"),
            Fault::FailReads { .. } => self.hit("disk reads failed"),
            Fault::Link { store, what, .. } => {
                self.hit("store link failed");
                if store != Store::Both {
                    self.hit("one store's link failed");
                }
                if matches!(what, LinkFault::Narrow { .. }) {
                    self.hit("store link narrowed");
                }
                if matches!(what, LinkFault::Damaged { .. }) {
                    self.hit("replies damaged");
                }
            }
            // A node that dies first restarts for that, not because it was handed over.
            Fault::LoseDisk { node, keeps_holder, .. } => {
                self.handoff.remove(&node);
                for f in self.forks.values_mut().filter(|f| f.0 == node) {
                    f.1 = keeps_holder;
                }
            }
            Fault::Kill { node, .. } | Fault::PowerLoss { node, .. } => {
                self.handoff.remove(&node);
            }
            Fault::KillSuccessor { .. } => {}
        }
    }

    fn see(&mut self, e: &Event) {
        self.deletes.at = e.at;
        match &e.what {
            What::TrimAsked { .. } | What::AuditEnd { .. } => {}
            What::Audit { vol, compacted, .. } => {
                if self.deletes.trimmed.keys().any(|k| k.0 == *vol) {
                    self.hit("stored bytes audited after a trim");
                    if *compacted {
                        self.hit("audit after compaction of a trimmed volume");
                    }
                }
            }
            What::Uploading { node, done: false } => drop(self.deletes.uploading.insert(*node)),
            What::Uploading { node, done: true } => {
                self.deletes.uploading.remove(node);
                self.deletes.uploaded_at.insert(*node, e.at);
                let held: Vec<(Vol, Boot)> = self.owner.iter().filter(|(_, o)| o.0.node == *node).map(|(&v, o)| (v, o.0)).collect();
                held.into_iter().for_each(|(vol, boot)| self.publish(vol, boot));
            }
            What::Compacting { node, chunk } => {
                self.deletes.compacting.insert((*node, *chunk));
                let here = |vol: &Vol| self.owner.get(vol).is_some_and(|o| o.0.node == *node);
                if self.deletes.trimmed.iter().any(|((vol, b), &up)| up && b / CHUNK_BLOCKS == *chunk && here(vol)) {
                    self.hit("compaction of a chunk with an emptied block");
                }
            }
            What::Compacted { node, chunk, emptied, .. } => {
                self.deletes.compacting.remove(&(*node, *chunk));
                if *emptied {
                    self.hit("compaction emptied a chunk");
                }
            }
            What::Built(setup) => {
                self.built = *setup;
                self.hit(match setup.heads {
                    Heads::Dynamo => "story with DynamoDB heads",
                    Heads::S3 => "story with S3 heads",
                });
                if setup.forgets_indexes {
                    self.hit("story whose pack-index cache keeps nothing");
                }
            }
            What::Io { step, vol, on, io } => {
                if matches!(io, Io::Zero { trim: true, .. }) && self.handing.contains(&on.node) {
                    self.hit("trim sent while a handoff was under way");
                }
                self.io(*step, *vol, *on, *io)
            }
            What::Control { step, call, vol, on, op, request, token } => {
                if let (Control::Takeover { .. }, Request::Attach, Some(&(old, _))) = (op, request, self.owner.get(vol))
                    && old.node != on.node
                {
                    let stalled = self.stalled.get(&old.node).is_some_and(|&until| e.at < until);
                    self.hit(if stalled { "takeover from a stalled owner" } else { "takeover from a live owner" });
                }
                if self.calls.values().any(|c| c.1 == *vol && c.0.node != on.node && c.4 != *token) {
                    self.hit("old holder's call during the new one's");
                }
                if *request == Request::Attach {
                    let others = self.calls.values().filter(|c| c.1 == *vol && c.3 == Request::Attach);
                    let (two, one) = others.fold((false, false), |(two, one), c| (two || c.0.node != on.node, one || c.0 == *on));
                    if two {
                        self.hit("two attaches of a volume in flight on two nodes");
                    }
                    if one {
                        self.hit("two attaches of a volume in flight on one node");
                    }
                }
                if *request == Request::Create && matches!(op, Control::Fork { .. }) {
                    if self.forks.get(step).is_some_and(|&(node, lost)| lost && node == on.node) {
                        self.hit("fork sent again by a node that lost its cache and kept its name");
                    }
                    self.forks.insert(*step, (on.node, false));
                }
                if *request == Request::Purge && self.gc.is_some() {
                    self.hit("purge during a gc pass");
                }
                self.calls.insert((*step, *call), (*on, *vol, *op, *request, *token));
            }
            What::Answer { step, call, answer } => {
                if let (Some((on, _, _, Request::Purge, _)), Answer::Ok) = (self.calls.get(&(*step, *call)), answer) {
                    self.rid.insert(on.node, e.at);
                }
                self.answered(*step, *call, answer);
            }
            What::Skipped { step, .. } => {
                self.ios.remove(step);
            }
            What::Fault { fault, .. } => self.fault(e.at, *fault),
            What::Rotted { .. } => {}
            What::GcBegan { step, grace_ms } => {
                self.gc = Some((*step, *grace_ms));
                if *grace_ms == 0 {
                    self.hit("gc pass with no grace");
                }
                if self.ios.values().any(|i| matches!(i.2, Io::Write { .. } | Io::Zero { .. })) {
                    self.hit("write during a gc pass");
                }
            }
            What::GcPass { deleted, .. } => {
                if *deleted > 0 {
                    self.hit("gc deleted something");
                    if self.gc.is_some_and(|(_, grace)| grace == 0) {
                        self.hit("gc deleted something with no grace");
                    }
                }
            }
            What::Multipart { uploads } => {
                if *uploads > 0 {
                    self.hit("upload sent in parts");
                }
            }
            What::Up(boot) => {
                self.handing.remove(&boot.node);
                if boot.boot == 1 && !self.settled {
                    self.nodes = self.nodes.max(boot.node + 1);
                }
                if boot.boot == 1 && self.settled {
                    self.empty.insert(boot.node);
                }
                if self.handoff.remove(&boot.node) {
                    self.hit("handoff reached a new boot");
                }
                if self.stopping.remove(&boot.node) {
                    self.hit("stop reached a new boot");
                }
            }
            What::Down { boot, disk } => {
                if *disk == DiskLeft::SyncedAtLeast && self.rid.get(&boot.node).is_some_and(|&t| e.at - t < Duration::from_secs(5)) {
                    self.hit("power loss just after a purge");
                }
                self.down(*boot, *disk);
            }
            What::Bless { step, .. } => {
                if !self.blessing.is_empty() {
                    self.hit("two blesses at once");
                }
                self.blessing.insert(*step);
            }
            What::Abandon { step, .. } => drop(self.abandoning.insert(*step)),
            What::Settled => {
                self.settled = true;
                // Those still unanswered were killed.
                for _ in 0..self.blessing.len() {
                    self.hit("bless killed or refused");
                }
                self.blessing.clear();
            }
            What::Late { .. } => self.hit("request delivered late or twice"),
            What::GaveUp { .. } => self.hit("caller gave up"),
            What::Reissued { step, on } => {
                if let Some(io) = self.ios.get_mut(step) {
                    io.0 = *on;
                    self.hit("guest request given to a successor");
                }
            }
            What::NotSimulated { .. } | What::Held { .. } | What::Said { .. } | What::Stale { .. } | What::Owner { .. } | What::Stored { .. } | What::LostTail { .. } => {}
            What::Withheld { .. } => self.hit("volume withheld at settle"),
            What::Files { .. } | What::Standing { .. } => {}
            What::SyncFailed { node, .. } => {
                self.hit("syncs failed");
                self.deletes.sync_failed.insert(*node);
            }
        }
    }
}

pub fn reach(history: &[Event]) -> BTreeMap<&'static str, u32> {
    let mut seen = Seen { counts: SITUATIONS.iter().map(|s| (s.0, 0)).collect(), ..Seen::default() };
    history.iter().for_each(|e| seen.see(e));
    seen.counts
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::history::What;
    use crate::plan::Step;

    fn told(whats: Vec<What>) -> Vec<Event> {
        whats.into_iter().map(|what| Event { at: Duration::ZERO, what }).collect()
    }

    fn reached(whats: Vec<What>) -> Vec<(&'static str, u32)> {
        reach(&told(whats)).into_iter().filter(|(_, n)| *n > 0).collect()
    }

    const N0: Boot = Boot { node: 0, boot: 1 };
    const WRITE: Io = Io::Write { page: 0, pages: 1, fua: false, fill: Fill::Own };

    #[test]
    fn a_crash_is_counted_by_what_it_cut() {
        let seen = reached(vec![
            What::Io { step: 1, vol: 0, on: N0, io: WRITE },
            What::Answer { step: 1, call: 0, answer: Answer::Ok },
            What::Io { step: 2, vol: 0, on: N0, io: Io::Flush },
            What::Down { boot: N0, disk: DiskLeft::SyncedAtLeast },
        ]);
        let want = [("crash during a flush", 1), ("crash with unflushed writes", 1), ("guest write through the handler", 1), ("power loss", 1)];
        assert_eq!(seen, want);
    }

    #[test]
    fn a_collector_run_is_what_happens_between_its_start_and_its_answer() {
        let like = Io::Write { page: 0, pages: 1, fua: false, fill: Fill::Like(1) };
        let seen = reached(vec![
            What::Up(N0),
            What::GcBegan { step: 3, grace_ms: 0 },
            What::Fault { step: 4, fault: Fault::Kill { node: 1, down_ms: 1 } },
            What::Io { step: 5, vol: 0, on: N0, io: like },
            What::GcPass { step: 3, deleted: 2 },
            What::Answer { step: 3, call: 0, answer: Answer::Ok },
            What::Io { step: 6, vol: 0, on: N0, io: WRITE },
        ]);
        let want = [
            ("collector killed during a pass", 1),
            ("equal bytes written during a gc pass", 1),
            ("gc deleted something", 1),
            ("gc deleted something with no grace", 1),
            ("gc pass with no grace", 1),
            ("write during a gc pass", 1),
        ];
        assert_eq!(seen, want);
    }

    #[test]
    fn what_was_asked_and_not_built_is_named() {
        let setup = Setup { heads: Heads::S3, path: GuestPath::ZeroCopy, flush_blocks: Some(2), forgets_indexes: false };
        let acts = [Act::Gc { grace_ms: 0 }, Act::Chaos(Fault::Kill { node: 1, down_ms: 1 }), Act::Chaos(Fault::Handoff { node: 0 })];
        let steps = acts.into_iter().zip(1..).map(|(act, id)| Step { id, gap_ms: 0, act, when: None }).collect();
        let plan = Plan { seed: 0, nodes: 1, setup, steps };
        let history = told(vec![
            What::Built(Setup { heads: Heads::S3, ..Setup::default() }),
            What::GcBegan { step: 1, grace_ms: 9 },
            What::Skipped { step: 2, why: String::new() },
            What::NotSimulated { step: 3 },
        ]);
        let want = BTreeSet::from(["collector kill", "flush threshold", "gc grace", "handoff", "zero copy"]);
        assert_eq!(unbuilt(&plan, &history), want);
    }

    #[test]
    fn every_part_a_situation_waits_for_can_be_named() {
        let parts = [
            "", "stale", "handoff", "stop", "failed reads", "flipped bits", "damaged replies", "one store's link", "collector kill", "s3 heads",
            "zero copy", "flush threshold", "gc grace", "no indexes kept",
        ];
        for (what, part) in SITUATIONS {
            assert!(parts.contains(&part), "{what} waits for {part}");
        }
        assert_eq!(SITUATIONS.iter().map(|s| s.0).collect::<BTreeSet<_>>().len(), SITUATIONS.len());
    }
}
