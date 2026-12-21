//! What to try, as plain data. Removing any step leaves a valid plan: a step whose target does not exist is skipped.
use serde::{Deserialize, Serialize};

pub type StepId = u32;
/// What a volume is created with: two 128 MiB chunks of 4 KiB pages, so a story can write across a chunk edge.
pub const VOLUME_PAGES: u32 = 2 * 32 * 1024;
/// How long after a fault of the store's link, a disk or a daemon ends before a healthy answer is owed: the store circuit breaker stays open 30 s
/// (`block/router.rs`, `reset_timeout`) and a withheld export is retried every 30 s (`cli/server.rs`, `retry_withheld`). Settle waits this long
/// before it records `Settled`.
pub const RECOVERY: std::time::Duration = std::time::Duration::from_secs(60);
/// What a guest waits for its I/O: the Linux block layer's default request timeout.
pub const IO_WITHIN: std::time::Duration = std::time::Duration::from_secs(30);
/// Volumes, snapshots and bases are small numbers here; the world names them.
pub type Vol = u8;
pub type NodeId = u8;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Plan {
    /// Decides the schedule, the latencies and every random byte. The steps are explicit.
    pub seed: u64,
    pub nodes: NodeId,
    pub steps: Vec<Step>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Step {
    pub id: StepId,
    /// Virtual milliseconds after the lane's previous step ended.
    pub gap_ms: u32,
    pub act: Act,
}

/// Steps of one lane run in order; lanes race.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Lane {
    Guest(Vol),
    Control(Vol),
    Gc,
    Chaos,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Act {
    Guest(Vol, Io),
    Control(Vol, Control),
    /// One collector pass.
    Gc,
    Chaos(Fault),
}

impl Act {
    pub fn lane(&self) -> Lane {
        match self {
            Act::Guest(v, _) => Lane::Guest(*v),
            Act::Control(v, _) => Lane::Control(*v),
            Act::Gc => Lane::Gc,
            Act::Chaos(_) => Lane::Chaos,
        }
    }
}

/// Guest I/O, in 4 KiB pages, to wherever the volume is attached.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Io {
    Write { page: u32, pages: u32, fua: bool },
    Zero { page: u32, pages: u32, trim: bool },
    Read { page: u32, pages: u32 },
    Flush,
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
    Snapshot,
    DeleteSnapshot { nth: u8 },
    Promote { nth: u8, base: u8 },
    Resize { grow_pages: u32 },
    Purge,
}

impl Control {
    /// How long the real caller waits for each call of this act: instd's `command_timeout_secs` (30) and, for a snapshot,
    /// `snapshot_timeout_secs` (900), both in `compute/instd/src/config.rs`.
    pub fn within(&self) -> std::time::Duration {
        std::time::Duration::from_secs(if matches!(self, Control::Snapshot) { 900 } else { 30 })
    }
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
    LoseDisk { node: NodeId, down_ms: u32 },
    /// Every thread of the node stops and later goes on, unaware.
    Stall { node: NodeId, for_ms: u32 },
    /// A new daemon takes over from the running one.
    Handoff { node: NodeId },
    DiskFull { node: NodeId, for_ms: u32 },
    /// The next `n` syncs fail with EIO.
    FailSyncs { node: NodeId, n: u8 },
    ClockSkew { node: NodeId, ms: i32 },
    Link { node: NodeId, what: LinkFault, for_ms: u32 },
}

/// What goes wrong between a node (or the collector: `node == Plan::nodes`) and the cloud.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum LinkFault {
    /// Requests do not arrive.
    Down,
    /// One in `n` fails before it lands.
    Errors { one_in: u8 },
    /// One in `n` lands, and its reply is lost.
    LostReplies { one_in: u8 },
    Slow { ms: u32 },
}
