//! What to try, as plain data. Removing any step leaves a valid plan: a step whose target does not exist is skipped.
use serde::{Deserialize, Serialize};

pub type StepId = u32;
/// What a volume is created with: two 128 MiB chunks of 4 KiB pages, so a story can write across a chunk edge.
pub const VOLUME_PAGES: u32 = 2 * 32 * 1024;
/// How long after a fault of the store's link, a disk or a daemon ends before a healthy answer is owed: the store circuit breaker stays open 30 s
/// (`block/router.rs`, `reset_timeout`) and a withheld export is retried every 30 s (`cli/server.rs`, `retry_withheld`). Settle waits this long
/// before it records `Settled`.
pub const RECOVERY: std::time::Duration = std::time::Duration::from_secs(60);
/// How long a disk goes on failing reads after `Fault::FailReads`, if not all of them have failed by then.
pub const READS_FAIL: std::time::Duration = std::time::Duration::from_secs(30);
/// Volumes, snapshots and bases are small numbers here; the world names them.
pub type Vol = u8;
pub type NodeId = u8;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Plan {
    /// Decides the schedule, the latencies and every random byte. The steps are explicit.
    pub seed: u64,
    pub nodes: NodeId,
    #[serde(default)]
    pub setup: Setup,
    pub steps: Vec<Step>,
}

/// How every node is configured, for the whole story.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Setup {
    pub heads: Heads,
    pub path: GuestPath,
    /// `flush_threshold`, in blocks. `None`: production's default, which only a long story reaches.
    pub flush_blocks: Option<u16>,
    /// The pack-index cache keeps nothing: every index is asked of the store each time, and may answer after a later one.
    #[serde(default)]
    pub forgets_indexes: bool,
}

/// `[metastore] backend`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Heads {
    #[default]
    Dynamo,
    S3,
}

/// How guest writes reach the cache.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum GuestPath {
    /// `BlockHandler::write`, as the NBD server calls it.
    #[default]
    Handler,
    /// The steps of the ublk zero-copy device, which writes to the cache file itself (`block/ublk/device.rs`).
    ZeroCopy,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Step {
    pub id: StepId,
    /// Virtual milliseconds after the lane's previous step ended, or after `when` if that is later.
    pub gap_ms: u32,
    pub act: Act,
    /// What the step waits for besides its lane. Lanes drift apart, so a step aimed at a moment of another lane's names the moment.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub when: Option<When>,
}

/// A moment of an earlier step's. A step the plan does not have, or has not before this one, is not waited for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum When {
    Began(StepId),
    Ended(StepId),
    /// `by` (a node, or the collector's machine) sent its `nth` request to the cloud since the step began, or the step ended first.
    Asked { step: StepId, by: NodeId, nth: u32 },
    /// The same of the `nth` sync asked of node `by`'s disk.
    Synced { step: StepId, by: NodeId, nth: u32 },
}

impl When {
    pub fn step(self) -> StepId {
        match self {
            When::Began(s) | When::Ended(s) | When::Asked { step: s, .. } | When::Synced { step: s, .. } => s,
        }
    }
}

/// Steps of one lane run in order; lanes race.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Lane {
    Guest(Vol),
    Control(Vol),
    Stale(Vol),
    Gc,
    /// The operator's blesses, at most [`BLESSES`] at once.
    Bless,
    Chaos,
}

/// How many blesses the operator runs at once.
pub const BLESSES: usize = 2;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Act {
    Guest(Vol, Io),
    Control(Vol, Control),
    /// What the volume's previous holder still does after a takeover: nobody told its guest or its instd.
    Stale(Vol, Stale),
    /// One collector pass that spares what is younger than the grace.
    Gc { grace_ms: u32 },
    /// `glidefs bless --image` of the raw image `image` ([`crate::history::image_pages`]) as `base-{base}`, on the operator's machine (the
    /// collector's). `kill_ms`: the process is killed that long after it started, at whatever it was doing.
    Bless { base: u8, image: u8, kill_ms: Option<u32> },
    /// `glidefs gc --abandon-bless base-{base}`, skipped while a bless of that name or a collector runs: the operator asserts neither does.
    AbandonBless { base: u8 },
    Chaos(Fault),
}

impl Act {
    pub fn lane(&self) -> Lane {
        match self {
            Act::Guest(v, _) => Lane::Guest(*v),
            Act::Control(v, _) => Lane::Control(*v),
            Act::Stale(v, _) => Lane::Stale(*v),
            Act::Gc { .. } => Lane::Gc,
            Act::Bless { .. } | Act::AbandonBless { .. } => Lane::Bless,
            Act::Chaos(_) => Lane::Chaos,
        }
    }
}

/// Guest I/O, in 4 KiB pages, to wherever the volume is attached.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Io {
    Write { page: u32, pages: u32, fua: bool, #[serde(default)] fill: Fill },
    /// A write of zeros, or (`trim`) a discard. `cut` shaves bytes off the range's start and end, in multiples of 512 (the device's logical
    /// block), of a trim only.
    Zero { page: u32, pages: u32, trim: bool, #[serde(default)] fua: bool, #[serde(default, skip_serializing_if = "uncut")] cut: [u16; 2] },
    Read { page: u32, pages: u32 },
    Flush,
}

impl Io {
    /// Whether an Ok says that what was written is on the disk.
    pub fn syncs(self) -> bool {
        matches!(self, Io::Flush | Io::Write { fua: true, .. } | Io::Zero { fua: true, .. })
    }
}

fn uncut(cut: &[u16; 2]) -> bool {
    *cut == [0, 0]
}

/// The volumes' block, in pages: what a trim empties whole or not at all.
pub const BLOCK_PAGES: u32 = 32;

/// The bytes a zeroing request names.
pub fn zero_bytes(page: u32, pages: u32, cut: [u16; 2]) -> (u64, u32) {
    let offset = u64::from(page) * PAGE_BYTES + u64::from(cut[0]);
    (offset, pages * PAGE_BYTES as u32 - u32::from(cut[0]) - u32::from(cut[1]))
}

const PAGE_BYTES: u64 = crate::history::PAGE as u64;

/// The pages a zeroing request must leave reading zeros: all of a write of zeros, and of a trim those of the whole blocks inside it. Nothing
/// else may change (`ARCHITECTURE.md`, "Trim").
pub fn zeroed(page: u32, pages: u32, trim: bool, cut: [u16; 2]) -> std::ops::Range<u32> {
    if !trim {
        return page..page + pages;
    }
    let (offset, length) = zero_bytes(page, pages, cut);
    let block = u64::from(BLOCK_PAGES) * PAGE_BYTES;
    let (from, to) = (offset.div_ceil(block), (offset + u64::from(length)) / block);
    let from = from as u32 * BLOCK_PAGES;
    from..(to as u32 * BLOCK_PAGES).max(from)
}

/// What a write's pages hold ([`crate::history::fill`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Fill {
    /// Its step's stamp, repeated: compresses to almost nothing.
    #[default]
    Own,
    /// Its step's stamp, then bytes that do not compress.
    Noise,
    /// The bytes a write of `Own` by that step would put in the same pages: equal content is stored once.
    Like(StepId),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Stale {
    Io(Io),
    Drain,
    Snapshot,
    Detach,
}

/// What the control plane does to a volume. `u8` ordinals name the volume's nth snapshot and the nth base.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Control {
    /// A blank volume on a node.
    Create { on: NodeId },
    /// A volume forked from another volume, its snapshot or a base.
    Fork { on: NodeId, from: Source },
    Attach { on: NodeId },
    Detach,
    Drain,
    /// The holder is taken for dead: attach elsewhere at a newer token without its cooperation. Accepts a cache loss (`rollback`) if told to.
    Takeover { to: NodeId, accept_loss: bool },
    /// The operator accepts, only now, the loss the last `cache_lost` refusal of this volume named: the rollback he was given then.
    RollbackLate,
    Snapshot,
    DeleteSnapshot { nth: u8 },
    Promote { nth: u8, base: u8 },
    Resize { grow_pages: u32 },
    Purge,
    /// instd dies for good, or its row is deleted: what it has unanswered on the volume (a create, a cut, a detach, a purge) is never asked again.
    GiveUp,
    /// The network keeps the `nth` request (0: the next) sent about the volume from here on: its caller hears nothing of it.
    Hold {
        nth: u8,
    },
    /// The network delivers the oldest request it keeps about the volume, late; with none kept, the one sent `back` requests before the newest,
    /// a second time.
    Deliver {
        back: u8,
        /// Not now, but as the caller's next request about the volume leaves: the two are in flight together.
        #[serde(default)]
        with_next: bool,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Source {
    Volume(Vol),
    Snapshot(Vol, u8),
    Base(u8),
}

/// Every fault with a duration heals by itself; settle heals the rest.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Fault {
    /// The process dies; its disk keeps every write. It restarts after `down_ms`.
    Kill { node: NodeId, down_ms: u32 },
    /// The machine dies: unsynced bytes may be gone.
    PowerLoss { node: NodeId, down_ms: u32 },
    /// The machine is replaced by one with an empty disk.
    LoseDisk {
        node: NodeId,
        down_ms: u32,
        /// Only the cache's disk is lost: instd's state is on another, so the node names itself as before (`holder=`).
        #[serde(default)]
        keeps_holder: bool,
    },
    /// Every thread of the node stops and later goes on, unaware.
    Stall { node: NodeId, for_ms: u32 },
    /// A new daemon takes over from the running one.
    Handoff { node: NodeId },
    /// The successor of a handoff still under way dies, and the daemon that started it carries on.
    KillSuccessor { node: NodeId },
    /// `SIGTERM`: the daemon drains and exits, and systemd starts it again.
    Stop { node: NodeId },
    DiskFull { node: NodeId, for_ms: u32 },
    /// The next `n` syncs fail with EIO.
    FailSyncs { node: NodeId, n: u8 },
    /// `n` of the file reads that follow fail with EIO, the seed picking which, for [`READS_FAIL`] at most.
    FailReads { node: NodeId, n: u8 },
    /// One bit flips in each of `n` places of what the disk holds.
    FlipBits { node: NodeId, n: u8 },
    ClockSkew { node: NodeId, ms: i32 },
    Link { node: NodeId, #[serde(default)] store: Store, what: LinkFault, for_ms: u32 },
}

/// Which requests a link fault hits: S3 and DynamoDB fail apart.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Store {
    #[default]
    Both,
    /// Layers, packs, manifests: everything but the heads.
    Objects,
    Heads,
}

/// What goes wrong between a node (or the collector: `node == Plan::nodes`, as in `Kill`) and the cloud.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum LinkFault {
    /// Requests do not arrive.
    Down,
    /// One in `n` fails before it lands.
    Errors { one_in: u8 },
    /// One in `n` lands, and its reply is lost.
    LostReplies { one_in: u8 },
    /// One reply's body in `n` arrives cut short or with a bit flipped.
    Damaged { one_in: u8 },
    Slow { ms: u32 },
    /// Everything in flight on the link shares this rate, each way. It makes answers late and nothing else: GlideFS promises to work on a link that
    /// carries 1 MiB/s in all (`glidefs_kernels::request_bound`), so a rate below that is not drawn.
    Narrow { kib_s: u32 },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_trim_empties_the_whole_blocks_inside_it_and_nothing_else() {
        assert_eq!(zeroed(32, 32, true, [0, 0]), 32..64);
        assert_eq!(zeroed(32, 32, true, [512, 0]), 64..64);
        assert_eq!(zeroed(32, 32, true, [0, 512]), 32..32);
        assert_eq!(zeroed(31, 66, true, [0, 0]), 32..96);
        assert_eq!(zeroed(31, 66, true, [4096 - 512, 512]), 32..96);
        assert_eq!(zeroed(33, 62, true, [0, 0]), 64..64);
        assert_eq!(zeroed(0, 1, true, [0, 0]), 0..0);
        assert_eq!(zeroed(5, 3, false, [0, 0]), 5..8);
    }
}
