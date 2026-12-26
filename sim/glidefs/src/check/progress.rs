//! Nothing hangs, and every refusal is one the API names, given when it may be.
//!
//! **Answered in time.** A call is answered within what its caller waits if its node stays up and is healthy from the send until that deadline:
//! instd's `command_timeout_secs` (30 s) and, for a cut or an owner's close, `snapshot_timeout_secs` (900 s), both in Beyond's
//! `compute/instd/src/config.rs`; for guest I/O the Linux block layer's default request timeout (30 s).
//!
//! **Refusals.** A 4xx or 507 states a fact about the volume, so bad weather does not excuse it: it is legal only under its condition below
//! (`block/api.rs`, `handle_request` and `create_or_attach_volume`). A 500 or 503 is also legal on an unhealthy node. The conditions read only
//! what was asked and answered, and err towards legal where the history cannot tell.
//!
//! | Status, code | Legal when |
//! |---|---|
//! | 409 `cache_lost` | the writer mark may be on another node, or on a disk that was lost. Never for a node's own mark (#436) |
//! | 409 `superseded`, `fenced` | a newer token, or another node's equal one, was sent before (a rollback raises it too). `superseded`: before the call was answered, even if the node has attached anew since; or a newer attach that failed may have seized the head all the same |
//! | 409 `stale_record`, `expect_mismatch`, 404/410 `lineage_lost` | the volume may be purged, or no create of it was answered Ok. `stale_record` and `expect_mismatch`: or a replaced holder names the record of an incarnation purged since |
//! | 409 `still_attached` | the node may hold the volume |
//! | 409 `head_absent` | a create on a node that may still hold the files of a volume since purged elsewhere (`kernels/src/cache_loss.rs`, `may_make_head`: with no head, a directory that has served is left alone unless it owes nothing; a purge DELETE on that node releases it) |
//! | 409 `name_exists` | a create of the name by another boot, or of another definition, may have made a head, or the volume was resized |
//! | 409 `fork_source_not_held` | the node is not certain to hold the source, or a resize of it ran there while the call did |
//! | 409 `unnamed` | a fork of a volume's own snapshot (restore in place), or a promote to a base that may be taken |
//! | 409 `owner_closed` | an owner's close may have happened |
//! | 404 `not_found` | the node is not certain to hold the volume, or the snapshot named is not certain to exist; a resize of it ran there while the call did, or one failed (`block/router.rs`, `resize_export`, closes the export and opens it again; a failure between leaves it closed) |
//! | 404 `source_not_found`, `manifest_missing` | the source is not certain to exist. `source_not_found`: or the fork's first try was cut short and the source purged since, so the retry names the one that was there (`resolve_source`, the incarnation in `from_inc`) |
//! | 503 `retry_later`, `unnamed` | a create or purge of the volume (or the fork's source) is in flight or unfinished. `retry_later` on an attach: or another step's call that may write the head ran while it did (`CacheError`, `map_still_current`: nothing was seized). On a fork: its source was taken from the node, so the cut of it may be refused (`CutRefused`). On a snapshot: the volume was |
//! | 503 `retry_later` on a `PUT` or a `DELETE` | or another step's `PUT`, `DELETE` or rollback of the name ran on the node while it did: they take the name one at a time (`block/api.rs`, `held_response`) |
//! | 503 `retry_later` on any | or an attach of the volume (or the fork's source) ran on the node while it did: an upload makes way for an attach (`CacheError::AttachWaits`) |
//! | 500 `detaching` | the node may hold a claim on the volume or its source, or another claiming call of the name ran there while this one did. A node that started with the files of a volume whose purge may have happened withholds it and retries the recovery, and each try claims the name |
//! | 500 `resizing` | the node may be resizing the volume or its source |
//! | 500 `unnamed` | the fork's source was purged or its snapshot deleted; a write raced the drain |
//! | 409 `local_file_damaged` | a flipped bit hit a small file of the volume on that disk (`../ARCHITECTURE.md`, "Local files say when they are damaged") |
//! | 400, 507, anything else | never: an honest caller sends nothing malformed, and there is no ublk to fill |
//!
//! The code is the word `world/control.rs` records: the prefix before the colon, or `fenced`, `not_found`, `detaching`, `resizing`, `unnamed`.
//!
//! A guest I/O error is legal on an unhealthy node, on a superseded one, past the volume's size, while a call that moves the volume runs, or
//! while a claim or an unfinished purge is left. After `Settled` every fault is healed, and every live volume must have been written, flushed
//! and read. Not one whose purge was refused `fenced` and that nothing attached since: instd drops its record then (`world/control.rs`,
//! `Life::Retired`), and whether the refusal was right is judged by the table.
//!
//! **What the network keeps, sends late or sends twice.** A kept call has no node to answer it. One that arrives late is answered in time like any
//! other, but its refusal is not judged, as the caller it is meant for has moved on: the other rules say what it may do. An Ok to it may have been
//! done or only repeated, so it opens excuses and closes none.
//!
//! **Every excuse ends with its cause.** A call whose node died is over; only what it may have left in the store or on a disk is kept.
//! "May have happened" is an answer that is not a 4xx, or none because the node died.
//!
//! | Excuse | Opened by | Closed by |
//! |---|---|---|
//! | unhealthy: every deadline and 500/503 | a link, stall or full disk fault, a stop, a successor killed | its end plus `RECOVERY` (a `Slow` link under 10 s: its own length); `Settled` |
//! | the same, but no guest I/O error | a handoff | `RECOVERY`; `Settled` |
//! | of these, a guest's flush is excused by none of the link's, wide or narrow: it is of the local disk | | |
//! | a deadline, and no error; not an attach's, which sends next to nothing (a resize's is one: it waits for the upload under way) | a `Narrow` link: what shares it is late, and that is all | its end plus `RECOVERY`; `Settled` |
//! | a sync fails: errors of calls that sync | `FailSyncs` | an Ok flush or FUA write sent since (`disk.rs` fails the next `n` syncs, so one that succeeds leaves none); a disk cut or replaced; `Settled` |
//! | a cache may be latched: a flush or FUA write fails, and a call that syncs answers 500 | the same, for a volume open on that disk while a sync may fail | a power cut or a new disk on its node (a restart of the daemon keeps the latch); an Ok detach or purge on that node; an Ok flush or FUA write of it sent since, once no sync is left to fail |
//! | the same, a restart under it | `Up` | `RECOVERY` |
//! | the same, a volume held back: guest I/O finds no export | `Up` | `RECOVERY`; `Settled` |
//! | a cache latched by a handoff's look at its `.boot` record (`ARCHITECTURE.md`, "A restart is not a power loss"): errors of syncs, as above | a handoff while a read may fail, or a read that may fail during one | as a latch |
//! | a read fails: any 500 or 503, `recovery_failed`, guest EIO | `FailReads` | `READS_FAIL` plus `RECOVERY`; a disk cut or replaced; `Settled` |
//! | damage: the same, `cache_lost` and `head_absent`, for a volume with a file hit (all sent there, before or after, if the node's) and its forks | `Rotted` | the disk replaced |
//! | a small file is damaged: `local_file_damaged` for that volume on that node, and nothing else | `Rotted`, outside the data files (`.node-holder`: every volume sent there) | the disk replaced; an Ok create, attach, detach or purge there, sent since |
//! | a body arrives damaged | `Link`, `Damaged` | as any link fault: it is refused, so a deadline or a 500/503 and never a 4xx |
//! | a claim is left (`detaching`; guest EIO, but for an attach or a promote that was refused) | a claiming call that answered 500, or nothing in time | an Ok claiming call on that node; its `Down` |
//! | a resize still runs (`resizing`, guest EIO) | a resize not answered in time | the same, or `Settled` |
//! | head `Creating` | a create that may have happened | an Ok create, attach or purge; for the create's own retry also `Settled` |
//! | head `Purging` | a purge that may have happened | an Ok create, attach or purge |
//! | writer mark, lost disk | an attach that may have happened; a disk replaced | an Ok attach, detach or rollback |
//! | may hold | an attach that may have happened | an Ok detach or purge on that node; its disk replaced |
//! | holder unknown | `Down`, a detach, purge or attach elsewhere | an Ok attach |
//! | purged, owner closed, snapshot deleted, base taken | the call that may have done it | an Ok create after a purge (a base: never, nothing deletes one) |
//! | a newer token | a newer attach sent | an Ok create after a purge |
//! | refused `cache_lost` after settle | that refusal | an Ok attach or rollback |
//!
//! A failed sync latches the open cache it hit (`../ARCHITECTURE.md`, `durability::SyncLatch`): no FLUSH, FUA write or checkpoint of it succeeds
//! again, since the kernel reports a write-back error once and marks the pages clean. Reads and unflushed writes go on. Only opening the cache anew
//! clears it, so the excuse outlives `Settled`, as GlideFS asks for an operator's restart. A sync may be any volume's or a background one, so it
//! covers every volume open on the disk, and never a timeout.
//!
//! A damaged or unreadable disk excuses an error, never silence: the deadlines stand. A flipped bit in bytes nobody else has is a loss that lasts,
//! so its excuse outlives `Settled`: such a volume may be refused for good on that disk. It is not excused anywhere else.
//!
//! Clock skew excuses nothing. A `Slow` link shorter than a head write's 10 s bound (`metastore/objects.rs`, `HEAD_WRITE_TIMEOUT`) costs only
//! its own time.
use super::{Rule, Violation};
use crate::history::{Answer, Boot, DiskLeft, Event, Request, Token, What};
use crate::plan::{Control, Fault, Io, LinkFault, NodeId, READS_FAIL, RECOVERY, Source, StepId, VOLUME_PAGES, Vol};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

const IO_WITHIN: Duration = Duration::from_secs(30);

fn within(request: Request) -> Duration {
    Duration::from_secs(if matches!(request, Request::Snapshot | Request::CloseOwner) { 900 } else { 30 })
}

/// When each node was in some bad state.
type Spans = BTreeMap<NodeId, Vec<(Duration, Duration)>>;

fn clear(spans: &Spans, node: NodeId, from: Duration, to: Duration) -> bool {
    spans.get(&node).is_none_or(|s| s.iter().all(|&(a, b)| b < from || a > to))
}

#[derive(Default)]
pub struct Progress {
    /// When each node was unhealthy.
    sick: Spans,
    /// When a node was handing over to a new daemon: its calls may be refused or late, and its guests may wait, but they see no error (the
    /// repository's `README.md`, "What guests see during a planned handoff").
    turning: Spans,
    /// When a node's link to the store was faulty.
    cut_off: Spans,
    /// When each node's link was narrow: answers may be late, and an error has no more excuse than on any other.
    narrow: Spans,
    /// When a node's disk may still have a sync to fail. An open span ends at `Duration::MAX` until an event closes it.
    failing: Spans,
    /// The volumes whose cache on a node may have taken a failed sync.
    latched: BTreeSet<(NodeId, Vol)>,
    /// When a node's disk may fail a read.
    unreadable: Spans,
    /// When a start of a node under failing syncs may still hold a volume back.
    withheld: Spans,
    /// The volumes whose files on a node's disk may have a flipped bit, until that disk is replaced.
    damaged: BTreeSet<(NodeId, Vol)>,
    /// The nodes with a flipped bit in a file of their own, until that disk is replaced: every volume sent there later depends on it too.
    hurt: BTreeSet<NodeId>,
    /// Nodes with a flipped bit in their device map: the next start fails.
    unstartable: BTreeSet<NodeId>,
    /// The volumes a small file of GlideFS's own was flipped for, on a node's disk, and when.
    small: BTreeMap<(NodeId, Vol), Duration>,
    calls: BTreeMap<(StepId, u32), Call>,
    ios: BTreeMap<StepId, Guest>,
    vols: BTreeMap<Vol, State>,
    promoted: BTreeSet<u8>,
    /// The blesses not yet answered, and the base each names.
    blessing: BTreeMap<StepId, u8>,
    /// Bases a promote or a bless may have made.
    taken: BTreeSet<u8>,
    settled: bool,
    /// What came with the answer about to be judged, for the violation's text.
    said: Option<String>,
    /// The steps of a replaced holder: what they cut, no plan can name.
    stale: BTreeSet<StepId>,
    /// Until when a node may still be handing over to a new daemon.
    handing: BTreeMap<NodeId, Duration>,
    /// The calls the network delivers late or twice.
    late: BTreeSet<(StepId, u32)>,
    /// Forks of a live volume not yet answered Ok or refused: how often the source had been purged at the first try.
    forks: Vec<((Vol, Control), u32)>,
}

#[derive(Clone, Copy)]
struct Call {
    at: Duration,
    on: Boot,
    vol: Vol,
    op: Control,
    request: Request,
    token: Token,
    stale: bool,
    late: bool,
    /// Its node was superseded, or was reopening a volume it reads for a resize, at some point since the call was sent.
    superseded: bool,
    reopened: bool,
    /// An attach of the volume, or of the one a fork reads, was in its node at some point since the call was sent: an upload makes way for it.
    attached: bool,
    /// Another step's call that writes the head was pending at some point while this attach was.
    raced: bool,
    /// Another step's claiming call of the name was pending on its node at some point while this one was.
    claimed: bool,
    /// This call and another step's `PUT`, `DELETE` or rollback of the name were pending on its node together.
    held: bool,
    /// A fork sent again after its first try was cut short and its source purged: it still names the source that was there then.
    remade: bool,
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
    /// The newest token each node was sent in a `PUT`.
    sent: BTreeMap<NodeId, Token>,
    /// The same, less the attaches it refused: what the node may hold the volume under.
    mine: BTreeMap<NodeId, Token>,
    /// The newest token of an attach each node answered without refusing it.
    took: BTreeMap<NodeId, Token>,
    top: Token,
    /// The newest token of an attach that was not answered Ok: it may have seized the head all the same.
    unproven: Token,
    /// The nodes whose cache the head's writer mark may name, and whether that disk was lost.
    mark: BTreeSet<NodeId>,
    lost: bool,
    /// The boot that certainly serves the volume.
    holder: Option<Boot>,
    may_hold: BTreeSet<NodeId>,
    /// A create was answered Ok and no purge may have taken it away.
    live: bool,
    purged: bool,
    /// The creates that may have made a head.
    made: Vec<(Boot, Control)>,
    /// The head may be `Creating`, or `Purging`.
    creating: bool,
    purging: bool,
    /// Nodes that may keep a claim on the name (`detach_handoff`: a teardown that runs or is stranded), or still run a resize.
    held: BTreeSet<NodeId>,
    resizing: BTreeSet<NodeId>,
    /// The same as `held`, but for an attach or a promote that was refused: the node then serves its guest as before.
    stranded: BTreeSet<NodeId>,
    /// Nodes that stopped with the volume's files still on their disk: their next start recovers it.
    kept: BTreeSet<NodeId>,
    snapshots: u32,
    deleted: BTreeSet<u8>,
    closed: bool,
    /// Counts the sends and answers of calls that move or resize the volume.
    moves: u32,
    grown: u32,
    /// A grow failed and may have been recorded: the caller still knows the old size, and a smaller grow is a shrink.
    half_grown: bool,
    refused_after_settle: bool,
    /// Purges sent, over every life of the name.
    purges: u32,
    /// `purges` when each node was last sent an attach: the record a replaced holder there still names.
    knew: BTreeMap<NodeId, u32>,
    /// Its purge was refused `fenced` and nothing has attached it since: the caller's record is gone and it asks for the volume no more.
    given_up: bool,
    wrote: bool,
    flushed: bool,
    read: bool,
}

/// The volume a call names, and the one a fork reads.
fn touches(vol: Vol, op: Control) -> impl Iterator<Item = Vol> {
    let source = match op {
        Control::Fork { from: Source::Volume(s) | Source::Snapshot(s, _), .. } => Some(s),
        _ => None,
    };
    [Some(vol), source].into_iter().flatten()
}

/// Whether the request attaches the volume where it is sent.
fn attaches(r: Request) -> bool {
    matches!(r, Request::Create | Request::Attach)
}

/// Whether guest I/O may fail while the request runs.
fn moves(r: Request) -> bool {
    matches!(r, Request::Create | Request::Attach | Request::Detach | Request::Purge | Request::Rollback | Request::Promote)
}

/// Whether the node claims the name while the request runs, and refuses others that do.
fn claims(r: Request) -> bool {
    matches!(r, Request::Create | Request::Attach | Request::Detach | Request::Purge | Request::Promote)
}

/// Whether the request takes the volume's name: a `PUT`, a `DELETE` or a rollback (`block/router.rs`, `hold_attach`).
fn takes_name(r: Request) -> bool {
    matches!(r, Request::Create | Request::Attach | Request::Detach | Request::Purge | Request::Rollback)
}

/// Whether the request may sync the node's disk, and so answer a failed sync.
fn syncs(r: Request) -> bool {
    !matches!(r, Request::Get | Request::ListOwned | Request::DeleteSnapshot | Request::Tag)
}

impl State {
    /// Whether a newer token than the one the node may hold was sent.
    fn superseded(&self, node: NodeId) -> bool {
        self.mine.get(&node).is_none_or(|&mine| self.top > mine)
    }

    /// What a call that was not refused may have done, whether or not it says so.
    fn may_have(&mut self, c: &Call) {
        if attaches(c.request) {
            self.mark.insert(c.on.node);
            self.may_hold.insert(c.on.node);
            self.unproven = self.unproven.max(c.token);
        }
        match (c.request, c.op) {
            (Request::Create, op) => {
                self.creating = true;
                self.made.push((c.on, op));
            }
            (Request::Purge, _) => {
                (self.live, self.purged, self.purging) = (false, true, true);
            }
            (Request::DeleteSnapshot, Control::DeleteSnapshot { nth }) => {
                self.deleted.insert(nth);
            }
            (Request::CloseOwner, _) => self.closed = true,
            _ => {}
        }
    }
}

impl Progress {
    fn healthy(&self, node: NodeId, from: Duration, to: Duration) -> bool {
        [&self.sick, &self.turning, &self.cut_off].into_iter().all(|spans| clear(spans, node, from, to))
    }

    /// Healthy, and on a link wide enough, so that a late answer has no excuse.
    fn prompt(&self, node: NodeId, from: Duration, to: Duration) -> bool {
        self.healthy(node, from, to) && clear(&self.narrow, node, from, to)
    }

    /// Whether a late answer to the call has no excuse. An attach sends next to nothing, so that others fill the link excuses it nothing.
    fn prompt_call(&self, c: &Call, limit: Duration) -> bool {
        match c.request {
            // A resize closes the export, and so waits for the upload under way.
            Request::Attach if !matches!(c.op, Control::Resize { .. }) => self.healthy(c.on.node, c.at, c.at + limit),
            _ => self.prompt(c.on.node, c.at, c.at + limit),
        }
    }

    /// The same of a guest's request. A flush is of the local disk (`ARCHITECTURE.md`, "writes continue to local SSD"): the store excuses it nothing.
    fn prompt_io(&self, g: &Guest) -> bool {
        let (node, from, to) = (g.on.node, g.at, g.at + IO_WITHIN);
        match g.io {
            Io::Flush => clear(&self.sick, node, from, to) && clear(&self.turning, node, from, to),
            _ => self.prompt(node, from, to),
        }
    }

    /// Healthy enough that an error has no excuse; `syncs` says whether a failed sync could have caused it.
    fn well(&self, node: NodeId, from: Duration, to: Duration, syncs: bool) -> bool {
        self.healthy(node, from, to) && !(syncs && !clear(&self.failing, node, from, to))
    }

    fn fault(&mut self, at: Duration, fault: Fault) {
        let (node, lasts) = match fault {
            Fault::Link { node, what: LinkFault::Narrow { .. }, for_ms, .. } => {
                let ends = at + Duration::from_millis(u64::from(for_ms)) + RECOVERY;
                return self.narrow.entry(node).or_default().push((at, ends));
            }
            Fault::Link { node, what, for_ms, .. } => {
                let lasts = Duration::from_millis(u64::from(for_ms));
                let extra = match what {
                    LinkFault::Slow { ms } if ms < 10_000 => Duration::from_millis(u64::from(ms)),
                    _ => RECOVERY,
                };
                return self.cut_off.entry(node).or_default().push((at, at + lasts + extra));
            }
            Fault::Stall { node, for_ms } | Fault::DiskFull { node, for_ms } => (node, Duration::from_millis(u64::from(for_ms)) + RECOVERY),
            Fault::Handoff { node } => {
                self.handing.insert(node, at + RECOVERY);
                // The other process's look at the `.boot` record may fail to read it, and a record it cannot read latches the cache.
                if !clear(&self.unreadable, node, at, at) {
                    self.latch_all(node);
                }
                return self.turning.entry(node).or_default().push((at, at + RECOVERY));
            }
            Fault::KillSuccessor { node } | Fault::Stop { node } => (node, RECOVERY),
            Fault::FailSyncs { node, .. } => {
                self.latch_all(node);
                return self.failing.entry(node).or_default().push((at, Duration::MAX));
            }
            Fault::FailReads { node, .. } => {
                if self.handing.get(&node).is_some_and(|&until| at < until) {
                    self.latch_all(node);
                }
                return self.unreadable.entry(node).or_default().push((at, at + READS_FAIL + RECOVERY));
            }
            Fault::Kill { .. } | Fault::PowerLoss { .. } | Fault::LoseDisk { .. } | Fault::ClockSkew { .. } | Fault::FlipBits { .. } => return,
        };
        self.sick.entry(node).or_default().push((at, at + lasts));
    }

    /// Every cache on `node` may be latched: those open there, and those a call is opening.
    fn latch_all(&mut self, node: NodeId) {
        let open = self.vols.iter().filter(|(_, v)| v.may_hold.contains(&node)).map(|(&vol, _)| vol);
        let opening = self.calls.values().filter(|c| c.on.node == node && attaches(c.request)).map(|c| c.vol);
        self.latched.extend(open.chain(opening).map(|vol| (node, vol)));
    }

    /// A flipped bit in a file of `vol`, or in one of the node's own, which every volume sent there depends on. `small`: a file GlideFS checks
    /// before it reads it, not a data file.
    fn rotted(&mut self, at: Duration, node: NodeId, file: &str, vol: Option<Vol>, small: bool) {
        // Of the node's own files only the holder's identity is asked for by a request: a device map is read at boot.
        if small && (vol.is_some() || file == ".node-holder") {
            let sent = self.vols.iter().filter(|(_, v)| v.sent.contains_key(&node)).map(|(&vol, _)| vol);
            let hit: Vec<Vol> = vol.map_or_else(|| sent.collect(), |vol| vec![vol]);
            self.small.extend(hit.into_iter().map(|vol| ((node, vol), at)));
        }
        match vol {
            Some(vol) => {
                self.damaged.insert((node, vol));
            }
            // Read at a start only: what runs has no excuse.
            None if file.ends_with("_devices.json") => drop(self.unstartable.insert(node)),
            None if file != ".node-holder" => {}
            None => {
                self.hurt.insert(node);
                let there = self.vols.iter().filter(|(_, v)| v.sent.contains_key(&node));
                self.damaged.extend(there.map(|(&vol, _)| (node, vol)));
            }
        }
    }

    /// No sync is left to fail of those asked for before `before`.
    fn synced(&mut self, node: NodeId, before: Duration, at: Duration) {
        for (_, to) in self.failing.entry(node).or_default().iter_mut().filter(|(from, to)| *from < before && *to == Duration::MAX) {
            *to = at;
        }
    }

    /// Whether a sync may yet fail on the node's disk.
    fn may_fail(&self, node: NodeId) -> bool {
        self.failing.get(&node).is_some_and(|s| s.iter().any(|&(_, to)| to == Duration::MAX))
    }

    /// A start under failing syncs may withhold a volume, which the daemon tries again (`cli/server.rs`, `retry_withheld`).
    fn up(&mut self, at: Duration, boot: Boot) {
        let spans = self.failing.entry(boot.node).or_default();
        if spans.iter().any(|&(_, to)| to == Duration::MAX) {
            spans.push((at, at + RECOVERY));
            self.withheld.entry(boot.node).or_default().push((at, at + RECOVERY));
        }
    }

    fn down(&mut self, at: Duration, boot: Boot, disk: DiskLeft) {
        // `disk.rs`: a cut or a new disk has no sync left to fail; a killed process leaves them.
        if disk != DiskLeft::Whole {
            self.synced(boot.node, at, at);
            for (_, to) in self.unreadable.entry(boot.node).or_default() {
                *to = (*to).min(at);
            }
        }
        if disk == DiskLeft::Nothing {
            self.damaged.retain(|&(node, _)| node != boot.node);
            self.hurt.remove(&boot.node);
            self.unstartable.remove(&boot.node);
            self.small.retain(|&(node, _), _| node != boot.node);
        }
        if self.unstartable.remove(&boot.node) {
            self.hurt.insert(boot.node);
            let there = self.vols.iter().filter(|(_, v)| v.sent.contains_key(&boot.node));
            self.damaged.extend(there.map(|(&vol, _)| (boot.node, vol)));
        }
        // A failed sync latches until the machine restarts, across restarts of the daemon (`ARCHITECTURE.md`, "A failed sync").
        if disk != DiskLeft::Whole {
            self.latched.retain(|&(node, _)| node != boot.node);
        }
        self.ios.retain(|_, g| g.on != boot);
        for c in self.calls.values().filter(|c| c.on == boot) {
            self.vols.entry(c.vol).or_default().may_have(c);
            if let Control::Promote { base, .. } = c.op {
                self.taken.insert(base);
            }
        }
        self.calls.retain(|_, c| c.on != boot);
        for v in self.vols.values_mut() {
            if v.holder == Some(boot) {
                v.holder = None;
            }
            v.held.remove(&boot.node);
            v.stranded.remove(&boot.node);
            v.resizing.remove(&boot.node);
            if disk == DiskLeft::Nothing {
                v.lost |= v.mark.contains(&boot.node);
                v.may_hold.remove(&boot.node);
                v.kept.remove(&boot.node);
            } else if v.may_hold.contains(&boot.node) {
                v.kept.insert(boot.node);
            }
        }
    }

    fn control(&mut self, step: StepId, call: u32, c: Call) {
        if let Control::Fork { from: Source::Volume(s) | Source::Snapshot(s, _), .. } = c.op
            && self.damaged.contains(&(c.on.node, s))
        {
            self.damaged.insert((c.on.node, c.vol));
        }
        if attaches(c.request) && self.hurt.contains(&c.on.node) {
            self.damaged.insert((c.on.node, c.vol));
        }
        if attaches(c.request) && self.may_fail(c.on.node) {
            self.latched.insert((c.on.node, c.vol));
        }
        let v = self.vols.entry(c.vol).or_default();
        if attaches(c.request) {
            for newest in [&mut v.sent, &mut v.mine] {
                let token = newest.entry(c.on.node).or_default();
                *token = (*token).max(c.token);
            }
            v.top = v.top.max(c.token);
            v.knew.insert(c.on.node, v.purges);
            if v.holder.is_some_and(|h| h != c.on) {
                v.holder = None;
            }
        }
        if matches!(c.request, Request::Detach | Request::Purge) {
            v.holder = None;
        }
        v.moves += u32::from(moves(c.request));
        let mut c = c;
        if c.request == Request::Purge {
            v.purges += 1;
            self.forks.retain(|&((vol, _), _)| vol != c.vol);
        }
        if let Control::Fork { from: Source::Volume(source), .. } = c.op
            && c.request == Request::Create
        {
            let purges = self.vols.get(&source).map_or(0, |s| s.purges);
            let first = self.forks.iter().find(|(fork, _)| *fork == (c.vol, c.op)).map(|&(_, at)| at);
            if first.is_none() {
                self.forks.push(((c.vol, c.op), purges));
            }
            c.remade = first.is_some_and(|at| at < purges);
        }
        self.calls.insert((step, call), c);
        let writes_head = |r: Request| !matches!(r, Request::Get | Request::ListOwned);
        let writers: Vec<(StepId, Vol)> = self.calls.iter().filter(|(_, o)| writes_head(o.request)).map(|(&(step, _), o)| (step, o.vol)).collect();
        let claimers: Vec<(StepId, Boot, Vol)> = self.calls.iter().filter(|(_, o)| claims(o.request)).map(|(&(step, _), o)| (step, o.on, o.vol)).collect();
        let takers: Vec<(StepId, Boot, Vol)> = self.calls.iter().filter(|(_, o)| takes_name(o.request)).map(|(&(step, _), o)| (step, o.on, o.vol)).collect();
        for (&(step, _), o) in &mut self.calls {
            o.held |= takes_name(o.request) && takers.iter().any(|&(other, on, vol)| other != step && on == o.on && vol == o.vol);
            o.raced |= attaches(o.request) && writers.iter().any(|&(other, vol)| other != step && vol == o.vol);
            o.claimed |= claimers.iter().any(|&(other, on, vol)| other != step && on == o.on && vol == o.vol);
        }
        let resizes = |o: &Call| matches!(o.op, Control::Resize { .. });
        let resizing: Vec<(Boot, Vol)> = self.calls.values().filter(|o| resizes(o)).map(|o| (o.on, o.vol)).collect();
        let attaching: Vec<((StepId, u32), Boot, Vol)> = self.calls.iter().filter(|(_, o)| attaches(o.request)).map(|(&key, o)| (key, o.on, o.vol)).collect();
        for (&key, o) in &mut self.calls {
            o.attached |= attaching.iter().any(|&(other, on, vol)| other != key && on == o.on && touches(o.vol, o.op).any(|t| t == vol));
            o.superseded |= self.vols.get(&o.vol).is_some_and(|v| v.mine.get(&o.on.node).is_some_and(|&mine| v.top > mine));
            o.reopened |= !resizes(o)
                && touches(o.vol, o.op).any(|vol| resizing.contains(&(o.on, vol)) || self.vols.get(&vol).is_some_and(|v| v.resizing.contains(&o.on.node)));
        }
    }

    /// Whether the disk could have caused an error: a read that failed, or a flipped bit in a file of one of `vols`.
    fn rotten(&self, node: NodeId, from: Duration, to: Duration, mut vols: impl Iterator<Item = Vol>) -> bool {
        !clear(&self.unreadable, node, from, to) || vols.any(|vol| self.damaged.contains(&(node, vol)))
    }

    /// What a call's answer leaves of the volume.
    fn answered(&mut self, c: Call, answer: &Answer) {
        // Nobody acts on the answer of a delivery: the caller goes on with the source it asked for.
        if !c.late && (done(answer) || matches!(answer, Answer::Refused { status: ..500, .. })) {
            self.forks.retain(|(fork, _)| *fork != (c.vol, c.op));
        }
        if c.request == Request::Purge && done(answer) {
            // Its files went with it.
            self.damaged.remove(&(c.on.node, c.vol));
        }
        let v = self.vols.entry(c.vol).or_default();
        v.moves += u32::from(moves(c.request));
        if c.request == Request::Purge && matches!(answer, Answer::Refused { code, .. } if code == "fenced") {
            v.given_up = true;
        } else if attaches(c.request) && done(answer) && !c.late {
            // One the network delivers late has no caller: nobody wants the volume again.
            v.given_up = false;
        }
        if matches!(answer, Answer::Refused { status: ..500, .. }) {
            if attaches(c.request) {
                // The node holds what it held. The token stays the newest sent: the attach may have raised the head before it was refused.
                let here = |o: &&Call| o.vol == c.vol && o.on.node == c.on.node && attaches(o.request);
                match self.calls.values().filter(here).map(|o| o.token).chain(v.took.get(&c.on.node).copied()).max() {
                    Some(token) => v.mine.insert(c.on.node, token),
                    None => v.mine.remove(&c.on.node),
                };
            }
            return;
        }
        if attaches(c.request) {
            let took = v.took.entry(c.on.node).or_default();
            *took = (*took).max(c.token);
        }
        let ok = done(answer);
        // The files a flip hit are dropped, removed or written again by a call that opens or closes the volume there.
        if ok && (attaches(c.request) || matches!(c.request, Request::Detach | Request::Purge)) && self.small.get(&(c.on.node, c.vol)).is_some_and(|&hit| hit < c.at) {
            self.small.remove(&(c.on.node, c.vol));
        }
        if ok && c.request == Request::Create && v.purged {
            // A new head: nothing of the purged volume is left in it. The files other nodes kept of the old one are still on their disks.
            let (knew, may_hold, kept) = (std::mem::take(&mut v.knew), std::mem::take(&mut v.may_hold), std::mem::take(&mut v.kept));
            *v = State { moves: v.moves, purges: v.purges, knew, may_hold, kept, ..State::default() };
        }
        v.may_have(&c);
        if let Control::Promote { base, .. } = c.op {
            self.taken.insert(base);
        }
        if !ok {
            v.half_grown |= matches!(c.op, Control::Resize { .. });
            // A resize that failed may have left the export closed.
            if matches!(c.op, Control::Resize { .. }) && v.holder == Some(c.on) {
                v.holder = None;
            }
            if claims(c.request) {
                v.held.insert(c.on.node);
                if *answer == Answer::TimedOut || !matches!(c.request, Request::Attach | Request::Promote) {
                    v.stranded.insert(c.on.node);
                }
            }
            if *answer == Answer::TimedOut && matches!(c.op, Control::Resize { .. }) {
                v.resizing.insert(c.on.node);
            }
            return;
        }
        // It may have done its work now, or be told of work done long ago. The history does not say which, so it proves nothing.
        if c.late {
            if let Control::Resize { grow_pages } = c.op {
                v.grown += grow_pages;
            }
            return;
        }
        // Either closes the export, and with it the cache.
        // A latched cache cannot drain (`ARCHITECTURE.md`, `SyncLatch`), and only a drain that emptied it clears the mark.
        let latched = matches!(c.request, Request::Detach | Request::Purge) && self.latched.remove(&(c.on.node, c.vol));
        if claims(c.request) {
            v.kept.remove(&c.on.node);
            v.held.remove(&c.on.node);
            v.stranded.remove(&c.on.node);
            v.resizing.remove(&c.on.node);
        }
        if attaches(c.request) || c.request == Request::Purge {
            (v.creating, v.purging) = (false, false);
        }
        if attaches(c.request) {
            (v.live, v.purged, v.refused_after_settle) = (true, false, false);
        }
        if c.request == Request::Create {
            v.top = c.token;
            v.sent = BTreeMap::from([(c.on.node, c.token)]);
            (v.mine, v.took) = (v.sent.clone(), v.sent.clone());
        }
        match (c.request, c.op) {
            (Request::Create | Request::Attach, op) => {
                if c.token >= v.unproven {
                    v.unproven = Token::default();
                }
                if c.token >= v.top {
                    v.mark = BTreeSet::from([c.on.node]);
                    v.lost = false;
                    v.holder = Some(c.on);
                }
                if let Control::Resize { grow_pages } = op {
                    v.grown += grow_pages;
                }
            }
            // A detach that drained clears the mark; a superseded node's clears nothing.
            (Request::Detach, _) => {
                v.may_hold.remove(&c.on.node);
                // `c.superseded`: the node may have been sent a newer attach since, which this answer is not about.
                // A clear passes only a writer at least at the head's token (`HeadHandle::clear_mark`), and an attach that failed may have
                // raised the head past it.
                if !latched && v.unproven <= c.token && !c.superseded && !v.superseded(c.on.node) {
                    v.mark.clear();
                    v.lost = false;
                }
            }
            (Request::Purge, _) => {
                v.may_hold.remove(&c.on.node);
                v.made.clear();
            }
            (Request::Rollback, _) => {
                v.mark.clear();
                v.lost = false;
                v.refused_after_settle = false;
                v.top.lease += 1;
            }
            // Only a snapshot step's cuts are ones a plan can name: a create's tag is not.
            (Request::Snapshot, Control::Snapshot) if !c.stale => v.snapshots += 1,
            (Request::Promote, Control::Promote { base, .. }) => {
                self.promoted.insert(base);
            }
            _ => {}
        }
    }

    /// Whether a call for the volume that is not yet answered fits.
    fn pending(&self, vol: Vol, fits: impl Fn(&Call) -> bool) -> bool {
        self.calls.values().any(|c| c.vol == vol && fits(c))
    }

    /// Whether the volume may have been purged.
    fn purged(&self, vol: Vol) -> bool {
        self.vols.get(&vol).is_some_and(|v| v.purged) || self.pending(vol, |c| c.request == Request::Purge)
    }

    /// Whether the volume's nth snapshot is certainly there.
    fn snapshot_stands(&self, vol: Vol, nth: u8) -> bool {
        self.vols.get(&vol).is_some_and(|v| v.snapshots > u32::from(nth) && !v.deleted.contains(&nth))
            && !self.pending(vol, |c| matches!(c.op, Control::DeleteSnapshot { nth: n } if n == nth))
    }

    /// Whether the source of a fork is certainly there.
    fn source_stands(&self, from: Source) -> bool {
        let stands = |v: Vol| self.vols.get(&v).is_some_and(|s| s.live) && !self.purged(v);
        match from {
            Source::Volume(v) => stands(v),
            Source::Snapshot(v, nth) => stands(v) && self.snapshot_stands(v, nth),
            Source::Base(b) => self.promoted.contains(&b),
        }
    }

    /// Whether the table allows this refusal. `v` is the volume as it is when the answer arrives, and `c` is no longer pending.
    fn allowed(&self, c: &Call, status: u16, code: &str) -> bool {
        let Some(v) = self.vols.get(&c.vol) else { return false };
        let node = c.on.node;
        let holds = v.holder == Some(c.on);
        let source = match c.op {
            Control::Fork { from, .. } => Some(from),
            _ => None,
        };
        let source_vol = match source {
            Some(Source::Volume(s) | Source::Snapshot(s, _)) => Some(s),
            _ => None,
        };
        // The volume, and the one a fork reads.
        let touched = || [Some(c.vol), source_vol].into_iter().flatten();
        let any = |fits: &dyn Fn(Vol, &State) -> bool| touched().any(|vol| self.vols.get(&vol).is_some_and(|s| fits(vol, s)));
        // A start that cannot recover a volume (its head is claimed by a purge) retries it, and each try claims the name.
        let detaching = any(&|vol, s| {
            s.held.contains(&node) || s.purging && s.kept.contains(&node) || self.pending(vol, |o| o.on == c.on && claims(o.request))
        }) || c.claimed;
        let resizing = any(&|vol, s| s.resizing.contains(&node) || self.pending(vol, |o| o.on == c.on && matches!(o.op, Control::Resize { .. })));
        let unfinished = any(&|vol, s| {
            // Once all is healed, a create's own retry adopts the head it left.
            let own_head = vol == c.vol && c.request == Request::Create && self.settled;
            s.purging || s.creating && !own_head || self.pending(vol, |o| matches!(o.request, Request::Create | Request::Purge))
        });
        let fenced = v.top > c.token || v.sent.iter().any(|(&n, &t)| n != node && t >= c.token);
        let superseded = c.superseded || v.superseded(node);
        let gone = self.purged(c.vol) || !v.live;
        let other_attach = self.pending(c.vol, |o| o.on.node != node && attaches(o.request));
        let source_gone = source.is_some_and(|s| !self.source_stands(s));
        let another_head = |&(on, op): &(Boot, Control)| (on, op) != (c.on, c.op);
        match status {
            409 if code == "cache_lost" => v.lost || other_attach || v.mark.iter().any(|&n| n != node),
            // The writer a rollback names took a new name since: another attach, or its own re-open.
            409 if code == "mark_moved" => c.request == Request::Rollback,
            // An attach that failed may have seized the head all the same, over the node's own export.
            // Until the node's own newer attach is done, it holds what the older token held, and another may have taken that.
            409 if code == "superseded" => {
                superseded || v.unproven > c.token || v.top > c.token && self.pending(c.vol, |o| o.on == c.on && attaches(o.request))
            }
            409 if code == "fenced" => fenced || superseded,
            409 if code == "stale_record" || code == "expect_mismatch" => {
                self.purged(c.vol) || c.stale && v.knew.get(&node).is_some_and(|&at| v.purges > at)
            }
            409 if code == "head_absent" => c.request == Request::Create && self.purged(c.vol) && v.may_hold.contains(&node),
            409 if code == "still_attached" => v.may_hold.contains(&node) || self.pending(c.vol, |o| o.on.node == node && attaches(o.request)),
            409 if code == "name_exists" => {
                v.grown > 0 || v.made.iter().any(another_head) || self.pending(c.vol, |o| o.request == Request::Create && another_head(&(o.on, o.op)))
            }
            409 if code == "fork_source_not_held" => c.reopened || source_vol.is_none_or(|s| self.vols.get(&s).is_none_or(|s| s.holder != Some(c.on))),
            409 if code == "owner_closed" => v.closed || self.pending(c.vol, |o| o.request == Request::CloseOwner),
            409 if code == "unnamed" => {
                matches!(source, Some(Source::Snapshot(s, _)) if s == c.vol)
                    || v.half_grown && matches!(c.op, Control::Resize { .. })
                    || matches!(c.op, Control::Promote { base, .. } if self.taken.contains(&base))
            }
            404 if code == "not_found" => {
                !holds || c.reopened || matches!(c.op, Control::Promote { nth, .. } | Control::DeleteSnapshot { nth } if !self.snapshot_stands(c.vol, nth))
            }
            404 if code == "source_not_found" => source_gone || c.remade,
            404 if code == "manifest_missing" => source_gone,
            404 | 410 if code == "lineage_lost" => gone || source_gone,
            // A fork cuts its live source, and a head another node has since written refuses the cut's recheck (`CutRefused`).
            503 if code == "retry_later" => {
                let taken = |s: &State| s.mine.get(&node).is_some_and(|&mine| s.top > mine || s.sent.iter().any(|(&n, &t)| n != node && t >= mine));
                // A call that got no answer may run on, and holds the name until it ends. Once all is healed there is none.
                let runs_on = !self.settled && takes_name(c.request) && v.held.contains(&node);
                // The head a cut names its commit in is another owner's now.
                let cut_refused = c.request == Request::Snapshot && (fenced || superseded);
                unfinished || cut_refused || c.raced || c.held || c.attached || runs_on || source_vol.and_then(|s| self.vols.get(&s)).is_some_and(taken)
            }
            503 if code == "unnamed" => unfinished,
            500 if code == "detaching" => detaching,
            500 if code == "resizing" => resizing,
            500 if code == "unnamed" => {
                source_gone || c.request == Request::Drain && self.ios.values().any(|g| g.vol == c.vol && matches!(g.io, Io::Write { .. } | Io::Zero { .. }))
            }
            _ => false,
        }
    }

    fn judge_call(&self, at: Duration, step: StepId, c: &Call, answer: &Answer) -> Result<(), Violation> {
        let what = format!("step {step}, {:?} of volume {} on node {}", c.request, c.vol, c.on.node);
        let limit = within(c.request);
        if *answer == Answer::TimedOut || at - c.at > limit {
            if self.prompt_call(c, limit) {
                return broken("no_answer", format!("{what}: no answer within {limit:?} on a healthy node"));
            }
            return Ok(());
        }
        if c.late {
            return Ok(());
        }
        // A fork reads its source's files, and leaves what was damaged in them in its own.
        let source = match c.op {
            Control::Fork { from: Source::Volume(s) | Source::Snapshot(s, _), .. } => Some(s),
            _ => None,
        };
        let rotten = self.rotten(c.on.node, c.at, at, [Some(c.vol), source].into_iter().flatten());
        let latched = syncs(c.request) && [Some(c.vol), source].into_iter().flatten().any(|vol| self.latched.contains(&(c.on.node, vol)));
        let well = |syncs| !rotten && self.well(c.on.node, c.at, at, syncs);
        match answer {
            // What the node owes is unknown once its files are damaged, so it makes no head either (`cache_loss::may_make_head`).
            Answer::Refused { code, .. } if (code == "cache_lost" || code == "head_absent") && self.damaged.contains(&(c.on.node, c.vol)) => Ok(()),
            Answer::Refused { status: 409, code } if code == "local_file_damaged" && self.small.contains_key(&(c.on.node, c.vol)) => Ok(()),
            Answer::Refused { status, code } if !self.allowed(c, *status, code) => {
                // A volume a start could not recover answers this to any request.
                let healthy = well(syncs(c.request) || code == "recovery_failed");
                match status {
                    500 if healthy && !latched => broken("unexplained_error", format!("{what}: 500 {code} on a healthy node")),
                    500 => Ok(()),
                    503 if !healthy => Ok(()),
                    _ => broken("wrong_refusal", format!("{what}: {status} {code}, and nothing before it allows that")),
                }
            }
            Answer::IoError(e) if well(syncs(c.request)) => broken("unexplained_error", format!("{what}: {e} on a healthy node")),
            _ => Ok(()),
        }
    }

    fn judge_io(&self, at: Duration, step: StepId, g: &Guest, answer: &Answer) -> Result<(), Violation> {
        let what = format!("step {step}, {:?} of volume {} on node {}", g.io, g.vol, g.on.node);
        if *answer == Answer::TimedOut || at - g.at > IO_WITHIN {
            if self.prompt_io(g) {
                return broken("no_answer", format!("{what}: no answer within {IO_WITHIN:?} on a healthy node"));
            }
            return Ok(());
        }
        let Answer::IoError(e) = answer else { return Ok(()) };
        let Some(v) = self.vols.get(&g.vol) else { return broken("unexplained_error", format!("{what}: {e}")) };
        let node = g.on.node;
        let superseded = v.superseded(node);
        let moved = v.moves != g.moves || self.pending(g.vol, |c| moves(c.request)) || v.stranded.contains(&node) || v.resizing.contains(&node) || v.purging;
        let past_end = match g.io {
            Io::Write { page, pages, .. } | Io::Zero { page, pages, .. } | Io::Read { page, pages } => page + pages > VOLUME_PAGES + v.grown,
            Io::Flush => false,
        };
        let synced = g.io.syncs();
        let latched = synced && self.latched.contains(&(node, g.vol));
        let withheld = e.starts_with("no export serves") && !clear(&self.withheld, node, g.at, at);
        if superseded || moved || past_end || latched || withheld || self.rotten(node, g.at, at, [g.vol].into_iter()) || !clear(&self.sick, node, g.at, at) || g.io != Io::Flush && !clear(&self.cut_off, node, g.at, at) || synced && !clear(&self.failing, node, g.at, at) {
            return Ok(());
        }
        broken("unexplained_error", format!("{what}: {e} on a healthy node"))
    }

    /// A guest answer that was Ok: what it shows of the disk and, after settle, of the volume.
    fn works(&mut self, at: Duration, g: Guest) {
        if g.io.syncs() {
            self.synced(g.on.node, g.at, at);
            // A latched cache answers no flush Ok, and with no sync left to fail none latches it.
            if !self.may_fail(g.on.node) {
                self.latched.remove(&(g.on.node, g.vol));
            }
        }
        if !self.settled {
            return;
        }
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
    matches!(a, Answer::Ok | Answer::Pages(_) | Answer::Snapshot(_) | Answer::Dropped(_))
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
            What::Down { boot, disk } => self.down(at, *boot, *disk),
            What::Settled => {
                self.settled = true;
                self.sick.clear();
                self.turning.clear();
                self.cut_off.clear();
                self.narrow.clear();
                self.failing.clear();
                self.withheld.clear();
                self.unreadable.clear();
                self.vols.values_mut().for_each(|v| v.resizing.clear());
            }
            What::Control { step, call, vol, on, op, request, token } => {
                let stale = self.stale.contains(step);
                let late = self.late.contains(&(*step, *call));
                let c = Call { at, on: *on, vol: *vol, op: *op, request: *request, token: *token, stale, late, superseded: false, reopened: false, attached: false, raced: false, claimed: false, held: false, remade: false };
                self.control(*step, *call, c);
            }
            What::Io { step, vol, on, io } => {
                let moves = self.vols.entry(*vol).or_default().moves;
                self.ios.insert(*step, Guest { at, on: *on, vol: *vol, io: *io, moves });
            }
            What::Said { text, .. } => self.said = Some(text.clone()),
            What::Answer { step, call, answer } => {
                let said = self.said.take();
                if let Some(base) = self.blessing.remove(step)
                    && matches!(answer, Answer::Ok)
                {
                    self.promoted.insert(base);
                }
                if let Some(c) = self.calls.remove(&(*step, *call)) {
                    self.judge_call(at, *step, &c, answer).map_err(|mut v| {
                        if let Some(said) = &said {
                            v.text = format!("{}: {said}", v.text);
                        }
                        v
                    })?;
                    if self.settled && matches!(answer, Answer::Refused { code, .. } if code == "cache_lost") {
                        self.vols.entry(c.vol).or_default().refused_after_settle = true;
                    }
                    self.answered(c, answer);
                } else if let Some(g) = self.ios.remove(step) {
                    self.judge_io(at, *step, &g, answer)?;
                    if done(answer) {
                        self.works(at, g);
                    }
                }
            }
            What::Skipped { step, .. } => {
                self.ios.remove(step);
            }
            What::Stale { step } => {
                self.stale.insert(*step);
            }
            What::Bless { step, base, .. } => {
                self.blessing.insert(*step, *base);
                self.taken.insert(*base);
            }
            What::Abandon { .. } => {}
            What::Built(_) | What::GcBegan { .. } | What::GcPass { .. } | What::Multipart { .. } | What::Stored { .. } | What::Withheld { .. } | What::Files { .. } | What::Standing { .. } | What::SyncFailed { .. } | What::NotSimulated { .. } | What::LostTail { .. } => {}
            What::TrimAsked { .. } | What::Compacting { .. } | What::Compacted { .. } | What::Uploading { .. } | What::Audit { .. } | What::AuditEnd { .. } => {}
            What::Rotted { node, file, vol, page } => self.rotted(at, *node, file, *vol, page.is_none()),
            What::Reissued { step, on } => {
                if let Some(io) = self.ios.get_mut(step) {
                    io.on = *on;
                }
            }
            // No node has it to answer.
            What::Held { step, call } => drop(self.calls.remove(&(*step, *call))),
            What::Late { step, call } => drop(self.late.insert((*step, *call))),
            What::GaveUp { vol, used, .. } => self.vols.entry(*vol).or_default().given_up |= !used,
            What::Owner { .. } => {}
        }
        Ok(())
    }

    fn end(&mut self) -> Result<(), Violation> {
        for (&(step, _), c) in &self.calls {
            if self.prompt_call(c, within(c.request)) {
                return broken("no_answer", format!("step {step}, {:?} of volume {} on node {}: never answered", c.request, c.vol, c.on.node));
            }
        }
        for (&step, g) in &self.ios {
            if self.prompt_io(g) {
                return broken("no_answer", format!("step {step}, {:?} of volume {} on node {}: never answered", g.io, g.vol, g.on.node));
            }
        }
        for (vol, v) in &self.vols {
            let latched = self.latched.iter().any(|&(node, of)| of == *vol && v.may_hold.contains(&node));
            let rotten = self.damaged.iter().any(|&(node, of)| of == *vol && (v.may_hold.contains(&node) || v.mark.contains(&node)));
            if self.settled && v.live && !v.given_up && !v.refused_after_settle && !rotten && !(v.wrote && (v.flushed || latched) && v.read) {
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
    const W: Io = Io::Write { page: 0, pages: 1, fua: false, fill: crate::plan::Fill::Own };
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
        fn call(&mut self, on: Boot, vol: Vol, op: Control, request: Request, generation: u64) -> &mut Self {
            self.step += 1;
            self.again(0, on, vol, op, request, generation)
        }
        /// Another call of the same step.
        fn again(&mut self, call: u32, on: Boot, vol: Vol, op: Control, request: Request, generation: u64) -> &mut Self {
            let token = Token { generation, lease: 1 };
            self.push(What::Control { step: self.step, call, vol, on, op, request, token })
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
            self.io_of(0, on, io, answer)
        }
        fn io_of(&mut self, vol: Vol, on: Boot, io: Io, answer: Answer) -> &mut Self {
            self.step += 1;
            self.push(What::Io { step: self.step, vol, on, io });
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
        h.call(N0, 0, Control::Create { on: 0 }, Request::Create, 1).ok();
        h
    }

    fn settle(h: &mut H) {
        h.push(What::Settled).io(N0, W, Answer::Ok).io(N0, Io::Flush, Answer::Ok).io(N0, R, Answer::Pages(vec![]));
    }

    #[test]
    fn a_create_over_the_files_of_a_purged_volume_may_be_refused() {
        let recreate = |held: bool, purged: bool| {
            let mut h = made();
            if held {
                h.call(N0, 0, Control::Attach { on: 0 }, Request::Attach, 1).ok();
            } else {
                h.call(N0, 0, Control::Detach, Request::Detach, 1).ok();
            }
            if purged {
                h.call(N1, 0, Control::Purge, Request::Purge, 2).ok();
            }
            h.call(N0, 0, Control::Create { on: 0 }, Request::Create, 3).refused(409, "head_absent");
            h.judge()
        };
        assert_eq!(recreate(true, true), None, "its files are there, and may hold writes");
        assert_eq!(recreate(false, true).as_deref(), Some("wrong_refusal"), "a clean detach removed them");
        assert_eq!(recreate(true, false).as_deref(), Some("wrong_refusal"), "nothing removed the head");
        // The name was made again and purged again elsewhere in between; node 0 still has the first life's files.
        let twice = |detached: bool| {
            let mut h = made();
            if detached {
                h.call(N0, 0, Control::Detach, Request::Detach, 1).ok();
            }
            h.call(N1, 0, Control::Purge, Request::Purge, 2).ok();
            h.call(N1, 0, Control::Create { on: 1 }, Request::Create, 3).ok();
            h.call(N1, 0, Control::Purge, Request::Purge, 3).ok();
            h.call(N0, 0, Control::Create { on: 0 }, Request::Create, 4).refused(409, "head_absent");
            h.judge()
        };
        assert_eq!(twice(false), None, "a purge elsewhere removes nothing here");
        assert_eq!(twice(true).as_deref(), Some("wrong_refusal"), "a clean detach removed them");
    }

    /// The caller gives up in the middle of a detach, with the head's mark still up: nobody uses the volume any more.
    #[test]
    fn a_volume_given_up_is_not_looked_for() {
        let given_up = |used: bool| {
            let mut h = made();
            h.call(N0, 0, Control::Detach, Request::Drain, 1).ok();
            h.push(What::GaveUp { step: 9, vol: 0, used }).push(What::Settled);
            h.judge()
        };
        assert_eq!(given_up(false), None);
        assert_eq!(given_up(true).as_deref(), Some("stuck_after_settle"), "its guest runs on");
        let attached = |late: bool| {
            let (mut h, create) = (made(), Control::Create { on: 0 });
            h.push(What::GaveUp { step: 9, vol: 0, used: false });
            if late {
                h.push(What::Late { step: h.step, call: 9 }).again(9, N0, 0, create, Request::Create, 1).answer(9, Answer::Ok);
            } else {
                h.call(N0, 0, create, Request::Create, 1).ok();
            }
            h.push(What::Settled);
            h.judge()
        };
        assert_eq!(attached(true), None, "a create nobody waits for");
        assert_eq!(attached(false).as_deref(), Some("stuck_after_settle"), "its caller is back");
    }

    #[test]
    fn an_attach_beside_a_head_write_may_be_told_to_retry() {
        let attach = |beside: bool| {
            let mut h = made();
            h.call(N0, 0, Control::Detach, Request::Drain, 1);
            let drain = h.step;
            if !beside {
                h.ok();
            }
            h.call(N1, 0, Control::Attach { on: 1 }, Request::Attach, 2);
            let attach = h.step;
            if beside {
                h.step = drain;
                h.ok();
                h.step = attach;
            }
            h.refused(503, "retry_later");
            h.judge()
        };
        assert_eq!(attach(true), None);
        assert_eq!(attach(false).as_deref(), Some("wrong_refusal"), "the head write was over");
    }

    #[test]
    fn an_attach_after_one_that_got_no_answer_may_be_told_to_retry() {
        let after = |answer: Answer| {
            let mut h = made();
            // A link that was down for a moment excuses the first, and nothing after it.
            h.push(What::Fault { step: 0, fault: Fault::Link { node: 0, store: crate::plan::Store::Both, what: LinkFault::Down, for_ms: 1 } });
            h.call(N0, 0, Control::Attach { on: 0 }, Request::Attach, 1).wait(29).answer(0, answer);
            h.wait(600).call(N0, 0, Control::Attach { on: 0 }, Request::Attach, 1).refused(503, "retry_later");
            h.judge()
        };
        assert_eq!(after(Answer::TimedOut), None, "the first may still run");
        assert_eq!(after(Answer::Ok).as_deref(), Some("wrong_refusal"), "the first is over");
    }

    #[test]
    fn a_cut_of_a_superseded_holder_may_be_told_to_retry() {
        let cut = |taken: bool| {
            let mut h = made();
            if taken {
                h.call(N1, 0, Control::Attach { on: 1 }, Request::Attach, 2).ok();
            }
            h.call(N0, 0, Control::Snapshot, Request::Snapshot, 1).refused(503, "retry_later");
            h.judge()
        };
        assert_eq!(cut(true), None);
        assert_eq!(cut(false).as_deref(), Some("wrong_refusal"), "the head still names its commits");
    }

    #[test]
    fn a_detach_beside_an_attach_of_the_name_may_be_told_to_retry() {
        // Another step's attach of the volume, pending on `on` while a `request` on node 0 is refused.
        let during = |on: Boot, pending: bool, request: Request| {
            let mut h = made();
            h.call(on, 0, attach_on(on.node).0, Request::Attach, 1);
            let attach = h.step;
            if !pending {
                h.ok();
            }
            h.call(N0, 0, Control::Detach, request, 1).refused(503, "retry_later");
            if pending {
                h.step = attach;
                h.ok();
            }
            h.judge()
        };
        assert_eq!(during(N0, true, Request::Detach), None);
        assert_eq!(during(N0, false, Request::Detach).as_deref(), Some("wrong_refusal"), "the attach was over");
        assert_eq!(during(N1, true, Request::Detach).as_deref(), Some("wrong_refusal"), "it held the name on another node");
        assert_eq!(during(N0, true, Request::Drain), None, "a drain takes no name, but its upload makes way for the attach");
        let mut h = made();
        h.call(N0, 0, Control::Takeover { to: 0, accept_loss: true }, Request::Rollback, 1);
        let rollback = h.step;
        h.call(N0, 0, Control::Purge, Request::Purge, 1).refused(503, "retry_later");
        h.step = rollback;
        h.ok();
        assert_eq!(h.judge(), None, "a rollback holds the name too");
    }

    #[test]
    fn a_create_over_damaged_files_may_find_what_is_owed_unknown() {
        let create = |hurt: bool| {
            let mut h = made();
            if hurt {
                h.push(What::Rotted { node: 0, file: "vol-0.wal".into(), vol: Some(0), page: Some(0) });
            }
            h.call(N0, 0, Control::Create { on: 0 }, Request::Create, 1).refused(409, "head_absent");
            h.judge()
        };
        assert_eq!(create(true), None);
        assert_eq!(create(false).as_deref(), Some("wrong_refusal"));
    }

    #[test]
    fn a_fork_of_a_source_taken_from_the_node_may_be_told_to_retry() {
        let fork = |taken: bool| {
            let mut h = made();
            if taken {
                h.call(N1, 0, attach_on(1).0, Request::Attach, 2).ok();
            }
            h.call(N0, 1, Control::Fork { on: 0, from: Source::Volume(0) }, Request::Create, 3).refused(503, "retry_later");
            h.judge()
        };
        assert_eq!(fork(true), None);
        assert_eq!(fork(false).as_deref(), Some("wrong_refusal"), "nothing wrote the source's head elsewhere");
    }

    #[test]
    fn a_fork_sent_again_may_name_a_source_since_made_anew() {
        let fork = |purged: bool| {
            let mut h = made();
            let fork = Control::Fork { on: 0, from: Source::Volume(0) };
            h.call(N0, 1, fork, Request::Create, 2);
            h.push(What::Down { boot: N0, disk: DiskLeft::Whole });
            let back = Boot { node: 0, boot: 2 };
            if purged {
                h.call(back, 0, Control::Purge, Request::Purge, 3).ok();
                h.call(back, 0, Control::Create { on: 0 }, Request::Create, 4).ok();
            }
            h.call(back, 1, fork, Request::Create, 2).refused(404, "source_not_found");
            h.judge()
        };
        assert_eq!(fork(true), None);
        assert_eq!(fork(false).as_deref(), Some("wrong_refusal"), "the source is the one it was");
    }

    #[test]
    fn a_volume_whose_purge_was_refused_fenced_is_asked_for_no_more() {
        let after = |request| {
            let mut h = made();
            h.fault(Fault::FailSyncs { node: 1, n: 1 });
            h.call(N1, 0, Control::Attach { on: 1 }, Request::Attach, 2).answer(0, server_error("unnamed"));
            h.call(N0, 0, Control::Purge, request, 1).refused(409, "fenced");
            h.push(What::Settled);
            h.judge()
        };
        assert_eq!(after(Request::Purge), None);
        assert_eq!(after(Request::Drain).as_deref(), Some("stuck_after_settle"), "only a purge gives the volume up");
    }

    #[test]
    fn a_flipped_small_file_may_be_refused_until_it_is_replaced() {
        let flip = |h: &mut H, node: NodeId, file: &str, vol: Option<Vol>, page: Option<u32>| {
            h.push(What::Rotted { node, file: file.into(), vol, page });
        };
        let create = |h: &mut H, on: Boot, vol: Vol| {
            h.call(on, vol, Control::Create { on: 0 }, Request::Create, 5).refused(409, "local_file_damaged");
            h.judge()
        };
        let after = |node, file, vol, page| {
            let mut h = made();
            flip(&mut h, node, file, vol, page);
            create(&mut h, N0, 0)
        };
        assert_eq!(after(0, "vol-0.wal", Some(0), None), None);
        assert_eq!(after(0, ".node-holder", None, None), None, "every volume sent there needs it");
        let later = |node| {
            let mut h = made();
            flip(&mut h, node, ".node-holder", None, None);
            h.call(N0, 1, Control::Create { on: 0 }, Request::Create, 1).ok();
            h.push(What::Down { boot: N0, disk: DiskLeft::Whole }).push(What::Up(Boot { node: 0, boot: 2 })).wait(3600);
            h.io_of(1, Boot { node: 0, boot: 2 }, W, Answer::IoError("no export serves the device".into()));
            h.judge()
        };
        assert_eq!(later(0), None, "a volume sent there after the flip needs it at the next start");
        assert_eq!(later(1).as_deref(), Some("unexplained_error"), "another node's");
        assert_eq!(made().call(N0, 0, Control::Create { on: 0 }, Request::Create, 5).refused(409, "local_file_damaged").judge().as_deref(), Some("wrong_refusal"), "no flip");
        for (node, file, vol, page) in [(0, "vol-0.cache", Some(0), Some(1)), (0, "vol-1.wal", Some(1), None), (1, "vol-0.wal", Some(0), None), (0, "nbd_devices.json", None, None)] {
            assert_eq!(after(node, file, vol, page).as_deref(), Some("wrong_refusal"), "{file} on node {node}");
        }
        let flipped = || {
            let mut h = made();
            flip(&mut h, 0, "vol-0.wal", Some(0), None);
            h
        };
        let mut h = flipped();
        h.push(What::Down { boot: N0, disk: DiskLeft::Nothing });
        assert_eq!(create(&mut h, Boot { node: 0, boot: 2 }, 0).as_deref(), Some("wrong_refusal"), "the disk was replaced");
        for (request, op) in [(Request::Attach, Control::Attach { on: 0 }), (Request::Detach, Control::Detach), (Request::Purge, Control::Purge)] {
            let mut h = flipped();
            h.call(N0, 0, op, request, 2).ok();
            assert_eq!(create(&mut h, N0, 0).as_deref(), Some("wrong_refusal"), "{request:?} took the file away");
            // The flip landed while the call ran: it may have read the file before.
            let mut h = made();
            h.call(N0, 0, op, request, 2);
            flip(&mut h, 0, "vol-0.wal", Some(0), None);
            h.ok();
            assert_eq!(create(&mut h, N0, 0), None, "{request:?} ran beside the flip");
        }
    }

    #[test]
    fn a_disk_that_fails_reads_excuses_errors_for_a_while() {
        let after = |secs| {
            let mut h = made();
            h.fault(Fault::FailReads { node: 0, n: 1 }).wait(secs).io(N0, R, Answer::IoError("Io".into()));
            h.judge()
        };
        assert_eq!(after(80), None);
        assert_eq!(after(100).as_deref(), Some("unexplained_error"));
        let mut h = made();
        h.fault(Fault::FailReads { node: 0, n: 1 }).io(N0, W, Answer::TimedOut);
        assert_eq!(h.judge().as_deref(), Some("no_answer"), "an error, never silence");
    }

    #[test]
    fn damage_excuses_what_was_on_the_disk_until_the_disk_is_replaced() {
        let flipped = || {
            let mut h = made();
            h.push(What::Rotted { node: 0, file: "vol-0.meta".into(), vol: Some(0), page: None }).wait(3600);
            h
        };
        let eio = || Answer::IoError("Io".into());
        let mut h = flipped();
        h.push(What::Settled).io(N0, W, eio());
        h.call(N0, 0, Control::Attach { on: 0 }, Request::Attach, 1).refused(409, "cache_lost");
        assert_eq!(h.judge(), None, "for good");
        let mut h = flipped();
        h.call(N0, 1, Control::Create { on: 0 }, Request::Create, 1).refused(500, "unnamed");
        assert_eq!(h.judge().as_deref(), Some("unexplained_error"), "a volume made since");
        let mut h = flipped();
        h.call(N0, 1, Control::Fork { on: 0, from: Source::Volume(0) }, Request::Create, 1).refused(500, "unnamed");
        assert_eq!(h.judge(), None, "a fork reads the damaged files");
        let beside = |file: &str, vol| {
            let mut h = made();
            h.call(N0, 1, Control::Create { on: 0 }, Request::Create, 1).ok();
            h.push(What::Rotted { node: 0, file: file.into(), vol, page: None }).wait(3600);
            h.io(N0, W, eio());
            h.judge()
        };
        assert_eq!(beside("vol-1.meta", Some(1)).as_deref(), Some("unexplained_error"), "another volume's file");
        assert_eq!(beside(".node-holder", None), None, "a file of the node's own");
        let mut h = flipped();
        h.push(What::Down { boot: N0, disk: DiskLeft::Nothing }).io(N0, W, eio());
        assert_eq!(h.judge().as_deref(), Some("unexplained_error"), "a new disk");
    }

    const LINK_DOWN: Fault = Fault::Link { node: 0, store: crate::plan::Store::Both, what: LinkFault::Down, for_ms: 100 };

    #[test]
    fn a_quiet_story_passes() {
        let mut h = made();
        h.io(N0, W, Answer::Ok).call(N0, 0, Control::Snapshot, Request::Snapshot, 1).answer(0, Answer::Snapshot(1));
        settle(&mut h);
        assert_eq!(h.judge(), None);
    }

    #[test]
    fn no_answer() {
        let snapshot_after = |secs| {
            let mut h = made();
            h.call(N0, 0, Control::Snapshot, Request::Snapshot, 1).wait(secs).ok();
            h.judge()
        };
        assert_eq!(snapshot_after(899), None, "a snapshot's caller waits 900 s");
        assert_eq!(snapshot_after(901).as_deref(), Some("no_answer"));
        let mut h = made();
        h.call(N0, 0, Control::Drain, Request::Drain, 1).wait(30).answer(0, Answer::TimedOut);
        assert_eq!(h.judge().as_deref(), Some("no_answer"));
        let mut h = made();
        h.call(N0, 0, Control::Drain, Request::Drain, 1);
        assert_eq!(h.judge().as_deref(), Some("no_answer"), "never answered");
        h.push(What::Down { boot: N0, disk: DiskLeft::Whole });
        assert_eq!(h.judge(), None, "its node died");
        let mut h = made();
        h.fault(LINK_DOWN).wait(50).call(N0, 0, Control::Drain, Request::Drain, 1).wait(40).answer(0, Answer::TimedOut);
        assert_eq!(h.judge(), None, "the breaker may still be open");
        let mut h = made();
        h.fault(LINK_DOWN).wait(61).io(N0, W, Answer::TimedOut);
        assert_eq!(h.judge().as_deref(), Some("no_answer"), "long healed");
        let mut h = made();
        h.fault(Fault::Link { node: 1, store: crate::plan::Store::Both, what: LinkFault::Down, for_ms: 100 }).io(N0, W, Answer::TimedOut);
        assert_eq!(h.judge().as_deref(), Some("no_answer"), "another node's link excuses nothing");
    }

    #[test]
    fn a_narrow_link_excuses_a_late_answer_and_no_error() {
        let drain = |secs, answer: Answer| {
            let mut h = made();
            h.fault(Fault::Link { node: 0, store: crate::plan::Store::Both, what: LinkFault::Narrow { kib_s: 2048 }, for_ms: 100_000 });
            h.call(N0, 0, Control::Drain, Request::Drain, 1).wait(secs).answer(0, answer);
            h.judge()
        };
        assert_eq!(drain(30, Answer::TimedOut), None);
        let mut h = made();
        h.fault(Fault::Link { node: 0, store: crate::plan::Store::Both, what: LinkFault::Narrow { kib_s: 2048 }, for_ms: 100_000 });
        h.call(N0, 0, Control::Attach { on: 0 }, Request::Attach, 1).wait(31).answer(0, Answer::TimedOut);
        assert_eq!(h.judge().as_deref(), Some("no_answer"), "an attach waits for no upload");
        let mut h = made();
        h.fault(Fault::Link { node: 0, store: crate::plan::Store::Both, what: LinkFault::Narrow { kib_s: 2048 }, for_ms: 100_000 });
        h.call(N0, 0, Control::Resize { grow_pages: 32 }, Request::Attach, 1).wait(31).answer(0, Answer::TimedOut);
        assert_eq!(h.judge(), None, "a resize does");
        assert_eq!(drain(5, Answer::Refused { status: 500, code: "Cache error".into() }).as_deref(), Some("unexplained_error"));
    }

    #[test]
    fn unexplained_error() {
        let drain = |sick: bool| {
            let mut h = made();
            if sick {
                h.fault(LINK_DOWN);
            }
            h.call(N0, 0, Control::Drain, Request::Drain, 1).refused(500, "Cache error");
            h.judge()
        };
        assert_eq!(drain(false).as_deref(), Some("unexplained_error"));
        assert_eq!(drain(true), None);
        let eio = || Answer::IoError("Io".into());
        let mut h = made();
        h.io(N0, W, eio());
        assert_eq!(h.judge().as_deref(), Some("unexplained_error"));
        let mut h = made();
        h.io(N0, Io::Write { page: VOLUME_PAGES, pages: 1, fua: false, fill: crate::plan::Fill::Own }, eio());
        assert_eq!(h.judge(), None, "past the end");
        let mut h = made();
        h.call(N1, 0, Control::Takeover { to: 1, accept_loss: false }, Request::Attach, 2).ok().io(N0, W, eio());
        assert_eq!(h.judge(), None, "superseded");
    }

    const DETACH: (Control, Request) = (Control::Detach, Request::Detach);
    const PURGE: (Control, Request) = (Control::Purge, Request::Purge);
    const DRAIN: (Control, Request) = (Control::Drain, Request::Drain);

    fn attach_on(node: NodeId) -> (Control, Request) {
        (Control::Attach { on: node }, Request::Attach)
    }

    #[test]
    fn a_nodes_own_mark_never_refuses_it() {
        let attach = |mut h: H, on: Boot| {
            h.call(on, 0, Control::Attach { on: on.node }, Request::Attach, 2).refused(409, "cache_lost");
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
        h.call(N0, 0, DETACH.0, DETACH.1, 1).ok();
        assert_eq!(attach(h, N1).as_deref(), Some("wrong_refusal"), "a detach cleared the mark");
        let mut h = made();
        h.call(N0, 0, DETACH.0, DRAIN.1, 1).ok();
        assert_eq!(attach(h, N1), None, "a drain alone clears nothing");
        let mut h = made();
        h.fault(LINK_DOWN).call(N0, 0, DETACH.0, DETACH.1, 1).answer(0, Answer::TimedOut);
        assert_eq!(attach(h, N1), None, "a detach that did not finish may have left it");
    }

    #[test]
    fn a_replaced_holders_detach_clears_no_mark() {
        let mut h = made();
        h.call(N1, 0, attach_on(1).0, Request::Attach, 2).ok();
        h.call(N0, 0, DETACH.0, DETACH.1, 1);
        let detach = h.step;
        h.call(N0, 0, attach_on(0).0, Request::Attach, 3);
        let attach = h.step;
        h.late(detach, Answer::Ok);
        h.step = attach;
        h.refused(409, "cache_lost");
        assert_eq!(h.judge(), None, "the mark is still node 1's, whatever node 0 has been sent since");
    }

    #[test]
    fn a_replaced_holder_names_a_record_since_purged() {
        let detach = |purged: bool| {
            let mut h = made();
            h.call(N1, 0, attach_on(1).0, Request::Attach, 2).ok();
            if purged {
                h.call(N1, 0, PURGE.0, PURGE.1, 2).ok().call(N1, 0, Control::Create { on: 1 }, Request::Create, 3).ok();
            }
            h.push(What::Stale { step: h.step + 1 });
            h.call(N0, 0, DETACH.0, DETACH.1, 1).refused(409, "stale_record");
            h.judge()
        };
        assert_eq!(detach(true), None);
        assert_eq!(detach(false).as_deref(), Some("wrong_refusal"), "its record is the volume's");
    }

    #[test]
    fn a_detach_of_a_latched_cache_may_leave_the_mark() {
        let takeover = |failed: bool| {
            let mut h = made();
            if failed {
                h.fault(Fault::FailSyncs { node: 0, n: 1 });
            }
            h.call(N0, 0, DETACH.0, DETACH.1, 1).ok();
            h.call(N1, 0, attach_on(1).0, Request::Attach, 2).refused(409, "cache_lost");
            h.judge()
        };
        assert_eq!(takeover(true), None);
        assert_eq!(takeover(false).as_deref(), Some("wrong_refusal"), "it drained, and cleared the mark");
    }

    #[test]
    fn a_failed_attach_may_supersede_the_nodes_own_export() {
        let call = |failed: bool| {
            let mut h = made();
            if failed {
                h.fault(LINK_DOWN).call(N0, 0, attach_on(0).0, Request::Attach, 2).answer(0, server_error("unnamed")).wait(100);
            }
            h.call(N0, 0, DRAIN.0, DRAIN.1, 1).refused(409, "superseded");
            h.judge()
        };
        assert_eq!(call(true), None);
        assert_eq!(call(false).as_deref(), Some("wrong_refusal"));
    }

    #[test]
    fn a_detach_below_a_failed_attachs_token_may_leave_the_mark() {
        let takeover = |failed: bool| {
            let mut h = made();
            if failed {
                h.fault(LINK_DOWN).call(N0, 0, attach_on(0).0, Request::Attach, 2).answer(0, server_error("unnamed")).wait(100);
            }
            h.call(N0, 0, DETACH.0, DETACH.1, 1).ok();
            h.call(N1, 0, attach_on(1).0, Request::Attach, 3).refused(409, "cache_lost");
            h.judge()
        };
        assert_eq!(takeover(true), None);
        assert_eq!(takeover(false).as_deref(), Some("wrong_refusal"), "it was cleared");
    }

    #[test]
    fn a_refusal_needs_its_reason() {
        let refused = |(op, request): (Control, Request), on: Boot, generation, status, code: &str| {
            let mut h = made();
            h.call(on, 0, op, request, generation).refused(status, code);
            h.judge()
        };
        for (act, on, generation, status, code) in [
            (DRAIN, N0, 1, 409, "superseded"),
            (attach_on(1), N1, 2, 409, "fenced"),
            (DRAIN, N0, 1, 409, "stale_record"),
            (DRAIN, N0, 1, 404, "not_found"),
            (attach_on(1), N1, 2, 404, "lineage_lost"),
            (DRAIN, N0, 1, 400, "missing_pool"),
            (DRAIN, N0, 1, 507, "ublk_capacity"),
            (DRAIN, N0, 1, 503, "retry_later"),
            (DRAIN, N0, 1, 409, "unnamed"),
        ] {
            assert_eq!(refused(act, on, generation, status, code).as_deref(), Some("wrong_refusal"), "{status} {code}");
        }
        let after_takeover = |(op, request): (Control, Request), status, code: &str| {
            let mut h = made();
            h.call(N1, 0, Control::Takeover { to: 1, accept_loss: false }, Request::Attach, 2).ok();
            h.call(N0, 0, op, request, 1).refused(status, code);
            h.judge()
        };
        assert_eq!(after_takeover(DRAIN, 409, "superseded"), None);
        assert_eq!(after_takeover(attach_on(0), 409, "fenced"), None);
        assert_eq!(after_takeover(PURGE, 409, "fenced"), None);
        let mut h = made();
        h.call(N0, 0, PURGE.0, PURGE.1, 1).ok().call(N1, 0, attach_on(1).0, Request::Attach, 2).refused(404, "lineage_lost");
        assert_eq!(h.judge(), None);
        assert_eq!(refused(DRAIN, N1, 1, 404, "not_found"), None, "node 1 never held it");
    }

    #[test]
    fn a_call_overtaken_while_it_runs_may_be_superseded() {
        let back = Control::Takeover { to: 0, accept_loss: true };
        let mut h = made();
        h.call(N0, 0, DRAIN.0, DRAIN.1, 1);
        let drain = h.step;
        h.call(N1, 0, attach_on(1).0, Request::Attach, 2).ok().call(N0, 0, back, Request::Attach, 3).ok();
        h.late(drain, Answer::Refused { status: 409, code: "superseded".into() });
        assert_eq!(h.judge(), None);
        let mut h = made();
        h.call(N1, 0, attach_on(1).0, Request::Attach, 2).ok().call(N0, 0, back, Request::Attach, 3).ok();
        assert_eq!(h.then(DRAIN, 3, 409, "superseded").as_deref(), Some("wrong_refusal"), "it had attached anew before the call");
        let mut h = made();
        h.call(N1, 0, attach_on(1).0, Request::Attach, 2).ok().call(N0, 0, back, Request::Attach, 3);
        let attach = h.step;
        h.call(N0, 0, DRAIN.0, DRAIN.1, 1).refused(409, "superseded").late(attach, Answer::Ok);
        assert_eq!(h.judge(), None, "its new attach still ran");
    }

    #[test]
    fn an_upload_makes_way_for_an_attach() {
        let told = |on: NodeId| {
            let mut h = made();
            h.call(N0, 0, DRAIN.0, DRAIN.1, 1);
            let drain = h.step;
            h.call(Boot { node: on, boot: 1 }, 0, attach_on(on).0, Request::Attach, 1).ok();
            h.late(drain, Answer::Refused { status: 503, code: "retry_later".into() });
            h.judge()
        };
        assert_eq!(told(0), None);
        assert_eq!(told(1).as_deref(), Some("wrong_refusal"), "an attach on another node stops nothing here");
    }

    #[test]
    fn a_refused_attach_leaves_a_replaced_holder_replaced() {
        let flip = |h: &mut H| {
            h.push(What::Rotted { node: 0, file: "vol-0.wal".into(), vol: Some(0), page: None });
        };
        let mut h = made();
        flip(&mut h);
        h.call(N1, 0, attach_on(1).0, Request::Attach, 2).ok().call(N0, 0, attach_on(0).0, Request::Attach, 3).refused(409, "local_file_damaged");
        assert_eq!(h.then(DRAIN, 3, 409, "superseded"), None);
        let mut h = made();
        flip(&mut h);
        h.call(N1, 0, attach_on(1).0, Request::Attach, 2).ok().call(N0, 0, attach_on(0).0, Request::Attach, 3).ok();
        assert_eq!(h.then(DRAIN, 3, 409, "superseded").as_deref(), Some("wrong_refusal"), "this one was not refused");
    }

    #[test]
    fn a_resize_takes_the_export_away_while_it_runs() {
        let fork = (Control::Fork { on: 0, from: Source::Volume(0) }, Request::Create);
        for (during, code, status) in [(DRAIN, "not_found", 404), (fork, "fork_source_not_held", 409)] {
            let vol = u8::from(during.1 == Request::Create);
            let mut h = made();
            h.call(N0, 0, RESIZE.0, RESIZE.1, 1);
            let resize = h.step;
            h.call(N0, vol, during.0, during.1, 1);
            h.late(resize, Answer::Ok).refused(status, code);
            // `late` answers the resize; `refused` answers the call made during it.
            assert_eq!(h.judge(), None, "{code}");
            let mut h = made();
            h.call(N0, 0, RESIZE.0, RESIZE.1, 1).ok().call(N0, vol, during.0, during.1, 1).refused(status, code);
            assert_eq!(h.judge().as_deref(), Some("wrong_refusal"), "{code}: the resize had ended");
        }
        let mut h = made();
        h.failed(RESIZE, 1, server_error("unnamed"));
        assert_eq!(h.then(DRAIN, 1, 404, "not_found"), None, "it may have failed with the export closed");
        h.call(N0, 0, attach_on(0).0, Request::Attach, 1).ok();
        assert_eq!(h.then(DRAIN, 1, 404, "not_found").as_deref(), Some("wrong_refusal"), "attached again");
        let mut h = made();
        h.failed(DRAIN, 1, server_error("unnamed"));
        assert_eq!(h.then(DRAIN, 1, 404, "not_found").as_deref(), Some("wrong_refusal"), "a drain closes nothing");
    }

    #[test]
    fn a_rollback_raises_the_token() {
        let takeover = Control::Takeover { to: 1, accept_loss: true };
        let mut h = made();
        h.call(N1, 0, takeover, Request::Attach, 2).refused(409, "cache_lost");
        h.again(1, N1, 0, takeover, Request::Rollback, 2).answer(1, Answer::Ok);
        h.again(2, N1, 0, takeover, Request::Attach, 2).answer(2, Answer::Refused { status: 409, code: "fenced".into() });
        assert_eq!(h.judge(), None);
    }

    #[test]
    fn stuck_after_settle() {
        let mut h = made();
        h.push(What::Settled);
        assert_eq!(h.judge().as_deref(), Some("stuck_after_settle"));
        let mut h = made();
        h.call(N0, 0, PURGE.0, PURGE.1, 1).ok().push(What::Settled);
        assert_eq!(h.judge(), None, "purged");
        let mut h = made();
        h.fault(Fault::FailSyncs { node: 1, n: 1 }).push(What::Settled);
        h.io(N0, W, Answer::Ok).io(N0, Io::Flush, Answer::IoError("Io".into()));
        assert_eq!(h.judge().as_deref(), Some("unexplained_error"), "another node's sync excuses nothing after settle");
        let mut h = made();
        h.push(What::Settled).call(N1, 0, attach_on(1).0, Request::Attach, 2).refused(409, "cache_lost");
        assert_eq!(h.judge(), None, "a loss nobody accepted stays refused");
    }

    impl H {
        /// The answer to the first call of step `step`, which may not be the last one.
        fn late(&mut self, step: StepId, answer: Answer) -> &mut Self {
            self.push(What::Answer { step, call: 0, answer })
        }
        /// A call of node 0 that fails with `answer` while its link is down, and the time the node takes to be healthy again.
        fn failed(&mut self, (op, request): (Control, Request), generation: u64, answer: Answer) -> &mut Self {
            self.fault(LINK_DOWN).call(N0, 0, op, request, generation).answer(0, answer).wait(100)
        }
        /// A call of node 0 for volume 0, refused.
        fn then(&self, (op, request): (Control, Request), generation: u64, status: u16, code: &str) -> Option<String> {
            let mut h = H { events: self.events.clone(), now: self.now, step: self.step };
            h.call(N0, 0, op, request, generation).refused(status, code);
            h.judge()
        }
    }

    const CREATE: (Control, Request) = (Control::Create { on: 0 }, Request::Create);
    const RESIZE: (Control, Request) = (Control::Resize { grow_pages: 8 }, Request::Attach);

    fn server_error(code: &str) -> Answer {
        Answer::Refused { status: 500, code: code.into() }
    }

    #[test]
    fn a_cut_call_ends_with_its_node() {
        let mut h = made();
        h.call(N1, 0, attach_on(1).0, Request::Attach, 2).push(What::Down { boot: N1, disk: DiskLeft::Whole });
        assert_eq!(h.then(attach_on(0), 3, 409, "cache_lost"), None, "the cut attach may have set node 1's mark");
        h.call(N0, 0, attach_on(0).0, Request::Attach, 3).ok();
        assert_eq!(h.then(attach_on(0), 3, 409, "cache_lost").as_deref(), Some("wrong_refusal"), "node 0 attached since");
        h.io(N0, W, Answer::IoError("Io".into()));
        assert_eq!(h.judge().as_deref(), Some("unexplained_error"), "a dead process moves nothing");

        let mut h = made();
        h.call(N0, 0, DETACH.0, DETACH.1, 1);
        let detach = h.step;
        h.io(N0, W, Answer::IoError("Io".into())).late(detach, Answer::Ok);
        assert_eq!(h.judge(), None, "a detach in flight");
    }

    #[test]
    fn a_start_that_cannot_recover_a_purged_volume_holds_its_name_for_each_try() {
        let again = Boot { node: 0, boot: 2 };
        let mut h = made();
        h.failed(PURGE, 1, Answer::TimedOut);
        h.push(What::Down { boot: N0, disk: DiskLeft::Whole }).push(What::Up(again));
        h.call(again, 0, PURGE.0, PURGE.1, 1).refused(500, "detaching");
        assert_eq!(h.judge(), None);

        let mut h = made();
        h.push(What::Down { boot: N0, disk: DiskLeft::Whole }).push(What::Up(again));
        h.call(again, 0, DETACH.0, DETACH.1, 1).refused(500, "detaching");
        assert_eq!(h.judge().as_deref(), Some("unexplained_error"), "no purge: the recovery has no reason to fail");
    }

    #[test]
    fn a_claim_that_ran_beside_the_call_may_have_refused_it() {
        let attach = |beside: bool| {
            let mut h = made();
            if beside {
                h.call(N0, 0, DETACH.0, DETACH.1, 1);
                h.call(N0, 0, attach_on(0).0, Request::Attach, 2);
                h.push(What::Answer { step: h.step - 1, call: 0, answer: Answer::Ok });
            } else {
                h.call(N0, 0, DETACH.0, DETACH.1, 1).ok();
                h.call(N0, 0, attach_on(0).0, Request::Attach, 2);
            }
            h.refused(500, "detaching");
            h.judge()
        };
        assert_eq!(attach(true), None);
        assert_eq!(attach(false).as_deref(), Some("unexplained_error"), "nothing else claimed the name");
    }

    #[test]
    fn a_leftover_ends_with_its_cause() {
        let mut h = made();
        h.failed(DRAIN, 1, Answer::TimedOut);
        assert_eq!(h.then(DRAIN, 1, 503, "retry_later").as_deref(), Some("wrong_refusal"), "a drain leaves nothing behind");

        let mut h = made();
        h.failed(DETACH, 1, server_error("unnamed"));
        assert_eq!(h.then(attach_on(0), 1, 500, "detaching"), None, "the cache is kept for a retry");
        let mut restarted = H { events: h.events.clone(), now: h.now, step: h.step };
        h.call(N0, 0, DETACH.0, DETACH.1, 1).ok();
        assert_eq!(h.then(attach_on(0), 1, 500, "detaching").as_deref(), Some("unexplained_error"), "the retry closed it");
        restarted.push(What::Down { boot: N0, disk: DiskLeft::Whole }).push(What::Up(Boot { node: 0, boot: 2 }));
        restarted.call(Boot { node: 0, boot: 2 }, 0, attach_on(0).0, Request::Attach, 1).refused(500, "detaching");
        assert_eq!(restarted.judge().as_deref(), Some("unexplained_error"), "it was only in memory");

        let mut h = made();
        h.failed(PURGE, 1, Answer::TimedOut);
        assert_eq!(h.then(CREATE, 2, 503, "retry_later"), None, "the head may be half purged");
        h.call(N0, 0, PURGE.0, PURGE.1, 1).ok();
        assert_eq!(h.then(CREATE, 2, 503, "retry_later").as_deref(), Some("wrong_refusal"), "the purge finished");

        let mut h = made();
        h.failed(RESIZE, 1, Answer::TimedOut);
        assert_eq!(h.then(DETACH, 1, 500, "resizing"), None, "the node may still be resizing");
        h.push(What::Settled);
        let mut h2 = H { events: h.events.clone(), now: h.now, step: h.step };
        h2.call(N0, 0, DETACH.0, DETACH.1, 1).refused(500, "resizing");
        assert_eq!(h2.judge().as_deref(), Some("unexplained_error"), "nothing runs on after settle");
    }

    #[test]
    fn a_latched_cache_fails_its_flushes_until_it_is_opened_anew() {
        let eio = || Answer::IoError("Io".into());
        let latched = || {
            let mut h = made();
            h.fault(Fault::FailSyncs { node: 0, n: 1 }).io(N0, Io::Flush, eio()).wait(3600).push(What::Settled);
            h
        };
        let mut h = latched();
        h.io(N0, Io::Flush, eio()).call(N0, 0, DRAIN.0, DRAIN.1, 1).refused(500, "unnamed");
        h.io(N0, W, Answer::Ok).io(N0, R, Answer::Pages(vec![]));
        assert_eq!(h.judge(), None, "for good, and no flush to show after settle");
        let mut h = latched();
        h.io(N0, R, eio());
        assert_eq!(h.judge().as_deref(), Some("unexplained_error"), "reads go on");
        let mut h = latched();
        h.call(N0, 0, Control::Detach, Request::Detach, 1).ok().call(N0, 0, Control::Attach { on: 0 }, Request::Attach, 1).ok();
        h.io(N0, Io::Flush, eio());
        assert_eq!(h.judge().as_deref(), Some("unexplained_error"), "opened anew");
        let restarted = |disk| {
            let mut h = latched();
            h.push(What::Down { boot: N0, disk }).push(What::Up(Boot { node: 0, boot: 2 })).wait(3600);
            let back = Boot { node: 0, boot: 2 };
            h.io(back, W, Answer::Ok).io(back, R, Answer::Pages(vec![])).io(back, Io::Flush, eio());
            h.judge()
        };
        assert_eq!(restarted(DiskLeft::Whole), None, "a restart keeps the latch");
        assert_eq!(restarted(DiskLeft::SyncedAtLeast).as_deref(), Some("unexplained_error"), "a new boot clears it");
        let mut h = latched();
        h.call(N0, 1, Control::Create { on: 0 }, Request::Create, 1).ok().io_of(1, N0, Io::Flush, Answer::Ok).io_of(1, N0, Io::Flush, eio());
        assert_eq!(h.judge().as_deref(), Some("unexplained_error"), "another volume, which has flushed since");
    }

    #[test]
    fn a_start_under_failing_syncs_may_hold_a_volume_back_for_a_while() {
        let after = |fault: bool, secs| {
            let mut h = made();
            if fault {
                h.fault(Fault::FailSyncs { node: 0, n: 1 });
            }
            let next = Boot { node: 0, boot: 2 };
            h.push(What::Down { boot: N0, disk: DiskLeft::Whole }).push(What::Up(next));
            h.wait(secs).io(next, W, Answer::IoError("no export serves the device".into()));
            h.judge()
        };
        assert_eq!(after(true, 1), None);
        assert_eq!(after(true, 3600).as_deref(), Some("unexplained_error"), "it is tried again");
        assert_eq!(after(false, 1).as_deref(), Some("unexplained_error"), "nothing failed");
    }

    #[test]
    fn a_handoff_that_cannot_read_its_record_latches() {
        let flush = |unreadable: bool| {
            let mut h = made();
            if unreadable {
                h.fault(Fault::FailReads { node: 0, n: 3 });
            }
            h.fault(Fault::Handoff { node: 0 }).wait(3600).push(What::Settled).io(N0, W, Answer::Ok).io(N0, R, Answer::Pages(vec![]));
            h.io(N0, Io::Flush, Answer::IoError("IoError".into()));
            h.judge()
        };
        assert_eq!(flush(true), None);
        assert_eq!(flush(false).as_deref(), Some("unexplained_error"), "a handoff alone latches nothing");
        let mut h = H::default();
        h.fault(Fault::FailReads { node: 0, n: 3 }).call(N0, 0, Control::Create { on: 0 }, Request::Create, 1).fault(Fault::Handoff { node: 0 });
        h.ok().wait(3600).push(What::Settled).io(N0, W, Answer::Ok).io(N0, R, Answer::Pages(vec![])).io(N0, Io::Flush, Answer::IoError("IoError".into()));
        assert_eq!(h.judge(), None, "a volume being created is open to it too");
        let after = |secs: u64| {
            let mut h = made();
            h.fault(Fault::Handoff { node: 0 }).wait(secs).fault(Fault::FailReads { node: 0, n: 3 }).wait(3600).push(What::Settled);
            h.io(N0, W, Answer::Ok).io(N0, R, Answer::Pages(vec![])).io(N0, Io::Flush, Answer::IoError("IoError".into()));
            h.judge()
        };
        assert_eq!(after(0), None, "the reads fail while it runs");
        assert_eq!(after(3600).as_deref(), Some("unexplained_error"), "it was over");
    }

    #[test]
    fn a_failed_sync_excuses_errors_of_syncing_calls_until_one_succeeds() {
        let eio = || Answer::IoError("Io".into());
        let failing = || {
            let mut h = made();
            h.fault(Fault::FailSyncs { node: 0, n: 1 }).wait(100);
            h
        };
        let mut h = failing();
        h.io(N0, Io::Flush, eio()).call(N0, 0, DRAIN.0, DRAIN.1, 1).refused(500, "unnamed");
        assert_eq!(h.judge(), None);
        let mut h = failing();
        h.io(N0, Io::Flush, Answer::TimedOut);
        assert_eq!(h.judge().as_deref(), Some("no_answer"), "a failed sync is an error, not a hang");
        let mut h = failing();
        h.io(N0, R, eio());
        assert_eq!(h.judge().as_deref(), Some("unexplained_error"), "a read syncs nothing");
        let mut h = failing();
        h.io(N0, Io::Flush, Answer::Ok).io(N0, Io::Flush, eio());
        assert_eq!(h.judge().as_deref(), Some("unexplained_error"), "a sync succeeded, so none is left to fail");

        let after = |disk| {
            let mut h = failing();
            let next = Boot { node: 0, boot: 2 };
            h.push(What::Down { boot: N0, disk }).push(What::Up(next)).wait(100).io(next, Io::Flush, eio());
            h.judge()
        };
        assert_eq!(after(DiskLeft::Whole), None, "the disk was not told that the process died");
        assert_eq!(after(DiskLeft::SyncedAtLeast).as_deref(), Some("unexplained_error"));
    }

    #[test]
    fn a_create_refused_after_settle_is_judged() {
        let unanswered = |settled: bool| {
            let mut h = H::default();
            h.failed(CREATE, 1, Answer::TimedOut);
            if settled {
                h.push(What::Settled);
            }
            h
        };
        for (status, code) in [(409, "name_exists"), (503, "retry_later"), (503, "unnamed")] {
            assert_eq!(unanswered(true).then(CREATE, 1, status, code).as_deref(), Some("wrong_refusal"), "{code}: its own retry is adopted");
        }
        let mut h = unanswered(true);
        h.call(N1, 0, Control::Create { on: 1 }, Request::Create, 2).refused(409, "name_exists");
        assert_eq!(h.judge(), None, "another node's create finds the first one's head");
        let mut h = unanswered(true);
        h.failed(PURGE, 1, Answer::TimedOut);
        assert_eq!(h.then(CREATE, 2, 503, "retry_later"), None, "a purge nobody finished");
    }

    #[test]
    fn what_did_not_happen_excuses_nothing() {
        let mut h = made();
        h.call(N1, 0, attach_on(1).0, Request::Attach, 2).ok().call(N0, 0, PURGE.0, PURGE.1, 1).refused(409, "fenced");
        assert_eq!(h.then(attach_on(0), 3, 409, "stale_record").as_deref(), Some("wrong_refusal"), "a refused purge purged nothing");

        let rollback = (Control::Takeover { to: 1, accept_loss: true }, Request::Rollback);
        let mut h = made();
        assert_eq!(h.then(rollback, 1, 409, "still_attached"), None);
        h.call(N0, 0, DETACH.0, DETACH.1, 1).ok();
        assert_eq!(h.then(rollback, 1, 409, "still_attached").as_deref(), Some("wrong_refusal"), "it was detached");

        let delete = |nth| (Control::DeleteSnapshot { nth }, Request::DeleteSnapshot);
        let mut h = made();
        for _ in 0..2 {
            h.call(N0, 0, Control::Snapshot, Request::Snapshot, 1).answer(0, Answer::Snapshot(1));
        }
        h.call(N0, 0, delete(0).0, delete(0).1, 1).ok();
        assert_eq!(h.then(delete(0), 1, 404, "not_found"), None);
        assert_eq!(h.then(delete(1), 1, 404, "not_found").as_deref(), Some("wrong_refusal"), "only snapshot 0 was deleted");
    }
}
