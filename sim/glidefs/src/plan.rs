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
    /// Virtual milliseconds after the lane's previous step ended.
    pub gap_ms: u32,
    pub act: Act,
    /// A fault waits, after its gap, for this and falls exactly there; other acts ignore it. If it does not come before the story settles the
    /// step is skipped. The lane does not wait.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at: Option<Door>,
}

/// The `nth` time (1: the next) from the step's start that `node` does `what`. `node == Plan::nodes`: the collector, which has no disk.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Door {
    pub node: NodeId,
    pub what: DoorKind,
    pub nth: u32,
    pub side: Side,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DoorKind {
    Sync,
    Rename,
    Unlink,
    Truncate,
    /// A write of a file of the node's disk.
    Write,
    /// A request leaves for the object store or the table.
    StoreSent,
    /// Its answer arrives.
    StoreAnswered,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Side {
    Before,
    After,
}

/// Steps of one lane run in order; lanes race.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Lane {
    Guest(Vol),
    Control(Vol),
    Stale(Vol),
    Gc,
    Chaos,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Act {
    Guest(Vol, Io),
    Control(Vol, Control),
    /// What the volume's previous holder still does after a takeover: nobody told its guest or its instd.
    Stale(Vol, Stale),
    /// One collector pass that spares what is younger than the grace.
    Gc { grace_ms: u32 },
    Chaos(Fault),
}

impl Act {
    pub fn lane(&self) -> Lane {
        match self {
            Act::Guest(v, _) => Lane::Guest(*v),
            Act::Control(v, _) => Lane::Control(*v),
            Act::Stale(v, _) => Lane::Stale(*v),
            Act::Gc { .. } => Lane::Gc,
            Act::Chaos(_) => Lane::Chaos,
        }
    }
}

/// Guest I/O, in 4 KiB pages, to wherever the volume is attached.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Io {
    Write { page: u32, pages: u32, fua: bool, #[serde(default)] fill: Fill },
    Zero { page: u32, pages: u32, trim: bool },
    Read { page: u32, pages: u32 },
    Flush,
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
    /// The disk GlideFS's cache is on comes back empty. `keeps_identity`: instd's database, which is where the node's identity is, was not on it
    /// (an instance store lost under a root disk, a cache wiped for a new format).
    LoseDisk {
        node: NodeId,
        down_ms: u32,
        #[serde(default)]
        keeps_identity: bool,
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
}
