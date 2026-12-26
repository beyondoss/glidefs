//! What happened: facts in the order they happened, with no verdicts. The world writes it; the rules read nothing else.
use crate::plan::{Control, Fault, Fill, Io, NodeId, Setup, StepId, Vol};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

pub const PAGE: usize = 4096;

/// A node's process, counted from 1: a restart is the same node with a new boot.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Boot {
    pub node: NodeId,
    pub boot: u32,
}

/// What one page holds. A write's id is its step's.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Page {
    Zero,
    Written(StepId),
    /// A few bits from one whole page of that write at its own place, or (`None`) from zeros.
    Flipped(Option<StepId>),
    /// No whole write, but each 512-byte sector is one of a write's page at its own place, or zeros: what a power cut leaves of an unsynced page.
    Torn,
    /// Anything else.
    Garbage,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Event {
    pub at: Duration,
    pub what: What,
}

/// A manifest's chunks: each one's index, and of each of its packs the entries (block of the chunk, whether it holds data).
pub type Chunks = Vec<(u32, Vec<Vec<(u32, bool)>>)>;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum What {
    /// Guest I/O was sent to the node the volume is attached to.
    Io { step: StepId, vol: Vol, on: Boot, io: Io },
    /// A control call was sent. A step may make several (a takeover: attach, rollback, attach), each with its own `call`.
    Control { step: StepId, call: u32, vol: Vol, on: Boot, op: Control, request: Request, token: Token },
    /// The answer to the call. A call with none was cut off: its node died, and it may or may not have happened.
    Answer { step: StepId, call: u32, answer: Answer },
    /// What follows of this step is a replaced holder's doing ([`crate::plan::Act::Stale`]): the caller does not learn how it ends.
    Stale { step: StepId },
    /// What a node said with a status of 400 or above, before its answer: an answer keeps one word, and Beyond's operators see all of it.
    Said { step: StepId, call: u32, text: String },
    /// The network keeps the call: its node has not seen it, whatever its caller is told. A `Late` says when it arrives.
    Held { step: StepId, call: u32 },
    /// The call that follows is one the network delivers late, or a second time: no caller waits for its answer or acts on it.
    Late { step: StepId, call: u32 },
    /// The call names the owner tag of the capture's cut that step `cut` made.
    Owner { step: StepId, call: u32, cut: StepId },
    /// The caller will never finish what it has unanswered on the volume. `used`: its guest runs on, so only a cut that was owed is given up.
    GaveUp { step: StepId, vol: Vol, used: bool },
    /// A handoff: the device keeps the guest's unanswered request of `step` and gives it to `on`, the successor.
    Reissued { step: StepId, on: Boot },
    /// The step had nothing to act on, and why.
    Skipped { step: StepId, why: String },
    /// The step's target exists and the world cannot do this to it: a plan with it has not been tried in full.
    NotSimulated { step: StepId },
    Fault { step: StepId, fault: Fault },
    /// A flipped bit landed in `file`, a name in the node's cache directory. `vol`: whose file it is; `None` for one of the node's own. `page`: the
    /// volume's page it hit, in a file that holds the volume's data.
    Rotted { node: NodeId, file: String, vol: Option<Vol>, page: Option<u32> },
    /// A power cut read back a flipped record of `vol`'s WAL that no later record shows a completed sync to cover: GlideFS cannot tell it from
    /// an unfinished write, so it drops it, and what it marked, if flushed and not published, may be gone.
    LostTail { node: NodeId, vol: Vol },
    /// A sync of `file`, a name in the node's cache directory (empty: the directory), failed, and its caller is told next. `vol`: whose file it is.
    SyncFailed { node: NodeId, file: String, vol: Option<Vol> },
    Up(Boot),
    /// The process is gone. `disk` says what it left.
    Down { boot: Boot, disk: DiskLeft },
    /// What the world was built as, which need not be all that the plan's setup asks: the part that honours a field records it here.
    Built(Setup),
    /// A collector run of the plan's began, with the grace it in fact runs with: what happens until its answer happens during it.
    GcBegan { step: StepId, grace_ms: u32 },
    GcPass { step: StepId, deleted: u64 },
    /// `glidefs bless --image` of `image` as `base-{base}` started. Its `Answer` has call 0; a bless that was killed has none.
    Bless { step: StepId, base: u8, image: u8 },
    /// `glidefs gc --abandon-bless base-{base}` started. Its `Answer` has call 0.
    Abandon { step: StepId, base: u8 },
    /// Uploads the store took in parts, over the whole story.
    Multipart { uploads: u64 },
    /// What `glidefs::fsck` says of the store, after a collector run and at settle (`settled`: what stays). `gc_error`: a settle's run failed.
    Stored { settled: bool, findings: Vec<glidefs::fsck::Finding>, gc_error: Option<String> },
    /// At settle, what the store itself lists: the volumes that have a head, and the snapshots that have an index entry.
    Standing { heads: BTreeSet<Vol>, indexed: BTreeSet<(Vol, u64)> },
    /// At settle, node `on` still owes `vol` and cannot serve it (its recovery at a start failed, and every retry since), and why.
    Withheld { on: Boot, vol: Vol, why: String },
    /// At settle, the files of `vol` in node `on`'s cache directory, if any.
    Files { on: Boot, vol: Vol, files: Vec<String> },
    /// While the trim of `step` ran, its own task sent the store `request`.
    TrimAsked { step: StepId, request: String },
    /// A compaction of chunk `chunk` of some volume `node` serves began, or ended: `done` it replaced the chunk's packs, `emptied` it left none.
    /// Read off GlideFS's log ([`note`]), for what a story reached; no rule judges by it.
    Compacting { node: NodeId, chunk: u32 },
    Compacted { node: NodeId, chunk: u32, done: bool, emptied: bool },
    /// `node` rotated a data file to upload it, or ended that upload. Read off the log as [`What::Compacting`].
    Uploading { node: NodeId, done: bool },
    /// The look at a drained, quiet volume: what `GET` answered as `stored_bytes`, and the packs its stored head names, chunk by chunk, oldest
    /// first, each as `(block of the chunk, holds data)`. `compacted`: a background flush was provoked after the last write, so every chunk has
    /// been looked at by a compaction. Reads of everything written follow, up to [`What::AuditEnd`].
    Audit { vol: Vol, on: Boot, stored: Option<u64>, chunks: Chunks, compacted: bool },
    AuditEnd { vol: Vol },
    /// Faults healed, nodes up, writers quiet. What follows is judged as "eventually".
    Settled,
}

/// Which request of the API a call is. One step makes several and only some of them publish, so `op` alone does not say what an `Ok` means.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Request {
    /// `PUT ?intent=create`: a blank volume or a fork.
    Create,
    /// `PUT ?intent=attach`: a placement, its re-assertion, or a resize.
    Attach,
    Get,
    Drain,
    Tag,
    /// `DELETE` that keeps the volume's data.
    Detach,
    Purge,
    Rollback,
    Snapshot,
    CloseOwner,
    ListOwned,
    DeleteSnapshot,
    Promote,
}

/// The fence token of a placement: a newer one owns the volume.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Token {
    pub generation: u64,
    pub lease: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DiskLeft {
    Whole,
    SyncedAtLeast,
    Nothing,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Answer {
    Ok,
    Pages(Vec<Page>),
    /// The snapshot's sequence.
    Snapshot(u64),
    /// The sequences listed under an owner tag.
    Listed(Vec<u64>),
    /// A detach that let go of a superseded export and says how many unpublished blocks went with it: done, and published nothing.
    Dropped(u64),
    /// A refusal with its status and the stable code before the colon (`cache_lost`, `superseded`, ...).
    Refused { status: u16, code: String },
    /// The device answered EIO, ENOSPC or another I/O error.
    IoError(String),
    /// No answer by the call's deadline, from a node that is up.
    TimedOut,
}

/// Told of each event as it is recorded, so the story of a process that dies is not lost with it.
static TAP: OnceLock<fn(&Event)> = OnceLock::new();

pub fn tap(f: fn(&Event)) {
    TAP.set(f).expect("one listener");
}

/// The history of the story this process plays, for what is only learned from GlideFS's log ([`note`]).
static STORY: OnceLock<std::sync::Arc<History>> = OnceLock::new();

pub fn story(history: std::sync::Arc<History>) {
    let _ = STORY.set(history);
}

/// Add to the story what a line of GlideFS's log says happened.
pub fn note(what: What) {
    if let Some(history) = STORY.get() {
        history.push(what);
    }
}

#[derive(Default)]
pub struct History(Mutex<Vec<Event>>);

impl History {
    pub fn push(&self, what: What) {
        let at = simos::now();
        let event = Event { at, what };
        if let Some(tap) = TAP.get() {
            tap(&event);
        }
        self.0.lock().expect("no thread dies holding the history").push(event);
    }
    pub fn events(&self) -> Vec<Event> {
        self.0.lock().expect("no thread dies holding the history").clone()
    }
}

/// The id of every page an image holds: no step's.
pub const IMAGE: StepId = 0x4000_0000;
/// The raw images that can be blessed.
pub const IMAGES: u8 = 3;
/// The pages image `image` holds that are not zero: a few in two of its blocks. Two images share the content of a block they both fill.
pub fn image_pages(image: u8) -> impl Iterator<Item = u32> {
    let blocks: [u32; 2] = [[0, 32], [0, 0], [32, 64]][usize::from(image % IMAGES)];
    let second = (blocks[1] != blocks[0]).then_some(blocks[1]);
    [Some(blocks[0]), second].into_iter().flatten().flat_map(|at| at..at + 4)
}

/// The bytes of page `page` of write `step`.
pub fn stamp(step: StepId, page: u32) -> [u8; PAGE] {
    let mut b = [0; PAGE];
    for c in b.chunks_exact_mut(16) {
        c[..4].copy_from_slice(b"SIMW");
        c[4..8].copy_from_slice(&step.to_le_bytes());
        c[8..12].copy_from_slice(&page.to_le_bytes());
        c[12..].copy_from_slice(&(step ^ page).to_le_bytes());
    }
    b
}

/// The bytes page `page` gets from the write of `step`.
pub fn fill(step: StepId, page: u32, fill: Fill) -> [u8; PAGE] {
    match fill {
        Fill::Own => stamp(step, page),
        Fill::Like(other) => stamp(other, page),
        Fill::Noise => noise(step, page),
    }
}

/// What a disk writes whole or not at all.
const SECTOR: usize = 512;

fn noise(step: StepId, page: u32) -> [u8; PAGE] {
    let mut b = stamp(step, page);
    let mut rng = simos::Rng::new(u64::from(step) << 32 | u64::from(page));
    // Each sector says whose it is.
    for c in b.chunks_exact_mut(SECTOR).flat_map(|s| s[16..].chunks_exact_mut(8)) {
        c.copy_from_slice(&rng.next().to_le_bytes());
    }
    b
}

/// What the pages of `step`'s write hold afterwards.
pub fn holds(step: StepId, fill: Fill) -> Page {
    match fill {
        Fill::Own | Fill::Noise => Page::Written(step),
        Fill::Like(other) => Page::Written(other),
    }
}

/// The most bits a page can be off by and still be taken for a flipped one. Two writes' pages differ by hundreds, and so does a torn page.
const FLIPPED: u32 = 32;

/// What `bytes`, read at `page`, hold.
pub fn read_stamp(bytes: &[u8], page: u32) -> Page {
    if bytes.iter().all(|b| *b == 0) {
        return Page::Zero;
    }
    let word = |at: usize| StepId::from_le_bytes(bytes[at..at + 4].try_into().expect("a page"));
    let step = word(4);
    if bytes == stamp(step, page) || bytes == noise(step, page) {
        return Page::Written(step);
    }
    let near = |want: [u8; PAGE]| bytes.iter().zip(want).map(|(a, b)| (a ^ b).count_ones()).sum::<u32>() <= FLIPPED;
    if near([0; PAGE]) {
        return Page::Flipped(None);
    }
    let whole = |at: usize| {
        let (here, step) = (at..at + SECTOR, word(at + 4));
        bytes[here.clone()].iter().all(|b| *b == 0) || bytes[here.clone()] == stamp(step, page)[here.clone()] || bytes[here.clone()] == noise(step, page)[here]
    };
    if (0..PAGE).step_by(SECTOR).all(whole) {
        return Page::Torn;
    }
    // The flip may be in the step itself: a stamp says it again, and a page of noise says it once in a sector, so every value one bit from that is tried.
    let mut steps = [step, word(20)].into_iter().chain((0..StepId::BITS).map(|bit| step ^ 1 << bit));
    steps.find(|&s| near(stamp(s, page)) || near(noise(s, page))).map_or(Page::Garbage, |s| Page::Flipped(Some(s)))
}
