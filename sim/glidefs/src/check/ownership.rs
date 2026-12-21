//! Who may serve a volume, and whose writes count.
//!
//! **The writer mark** (`ARCHITECTURE.md`, "What it does not make durable"; `kernels/src/cache_loss.rs`): an attach marks the head with its
//! disk, only a detach (or a rollback) clears the mark, and an attach from any other disk is refused while it stands. The history cannot say what
//! an unanswered call did, so the mark is the set of things it may be. An attach answered Ok when the mark could be neither clear nor this disk's
//! served a lost cache, whatever bytes it then returns (bug 22).
//!
//! **Fencing**: once an attach at a newer token is answered Ok, a write sent to an older holder can never be published. The older holder may
//! answer its own guest from its own cache, but a drain, snapshot or detach of it that owes such a write must not be answered Ok
//! (`kernels/src/detach_kernel.rs`: a fenced teardown owes its dirty blocks).
use super::content::Time;
use crate::history::{Boot, Token};
use crate::plan::NodeId;
use std::collections::{BTreeMap, BTreeSet};

/// A node's disk; losing it makes another.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Disk {
    pub node: NodeId,
    pub epoch: u32,
}

/// The values the head's mark may have: `None` is clear.
pub type Mark = BTreeSet<Option<Disk>>;

#[derive(Debug, Default)]
pub struct Owner {
    pub mark: Mark,
    /// The disk that last served the volume.
    pub holder: Option<Disk>,
    /// A rollback fenced the holder.
    fenced: bool,
    /// The newest token attached, and when its attach was first answered.
    token: Token,
    token_at: Time,
    held: BTreeMap<NodeId, Token>,
    /// When each superseded process first acknowledged a write it can never publish.
    owes: BTreeMap<Boot, Time>,
}

/// What an attach answered Ok did to what the volume serves.
#[derive(Debug, PartialEq, Eq)]
pub enum Served {
    Same,
    /// From the store, or (`same_disk`) from the store and what this disk still has.
    Reloaded { same_disk: bool },
}

impl Owner {
    pub fn new() -> Owner {
        Owner { mark: Mark::from([None]), ..Owner::default() }
    }

    pub fn holds(&self, node: NodeId) -> bool {
        !self.fenced && self.holder.is_some_and(|d| d.node == node)
    }

    /// Whether an attach from `disk` could be the one that holds the mark: an unanswered attach there may have landed.
    pub fn may_serve(&self, disk: Disk) -> bool {
        self.mark.contains(&Some(disk))
    }

    /// An attach was sent: it may set the mark. Returns the mark as it was.
    pub fn attaching(&mut self, disk: Disk) -> Mark {
        let before = self.mark.clone();
        if before.contains(&None) || before.contains(&Some(disk)) {
            self.mark.insert(Some(disk));
        }
        before
    }

    /// A detach or rollback was sent to `disk`: it may clear the mark.
    pub fn releasing(&mut self, disk: Option<Disk>) -> Mark {
        let before = self.mark.clone();
        if disk.is_none_or(|d| before.contains(&Some(d))) {
            self.mark.insert(None);
        }
        before
    }

    /// The attach was answered Ok. `Err`: it opened a volume it had to refuse.
    pub fn attached(&mut self, disk: Disk, token: Token, before: &Mark, now: Time) -> Result<Served, ()> {
        if !before.contains(&None) && !before.contains(&Some(disk)) {
            return Err(());
        }
        self.held.entry(disk.node).and_modify(|t| *t = (*t).max(token)).or_insert(token);
        // An older token's call that crossed a newer one: it took nothing.
        if token < self.token {
            return Ok(Served::Same);
        }
        if token > self.token {
            (self.token, self.token_at) = (token, now);
        }
        self.mark = Mark::from([Some(disk)]);
        // The newest owner again: what its guest writes from here on can be published.
        self.owes.retain(|boot, _| boot.node != disk.node);
        let served = match self.holder {
            Some(was) if was != disk => Served::Reloaded { same_disk: false },
            Some(_) if self.fenced => Served::Reloaded { same_disk: true },
            _ => Served::Same,
        };
        (self.holder, self.fenced) = (Some(disk), false);
        Ok(served)
    }

    /// The attach was refused `cache_lost`: the mark is neither clear nor this disk's.
    pub fn refused_lost(&mut self, disk: Disk, before: Mark) {
        let mut left = before.clone();
        left.retain(|m| m.is_some_and(|d| d != disk));
        self.mark = if left.is_empty() { before } else { left };
    }

    /// The detach was answered Ok. Says whether it was the holder's, and so published.
    pub fn detached(&mut self, disk: Disk, before: &Mark) -> bool {
        self.mark = before.clone();
        if self.mark.remove(&Some(disk)) {
            self.mark.insert(None);
        }
        self.holder == Some(disk) && !self.fenced
    }

    /// The rollback was answered Ok: the loss is accepted and the old writer fenced.
    pub fn rolled_back(&mut self) {
        self.mark = Mark::from([None]);
        self.fenced = true;
    }

    /// `boot` answered Ok a write sent at `sent`.
    pub fn wrote(&mut self, boot: Boot, sent: Time, now: Time) {
        if self.superseded(boot.node) && sent > self.token_at {
            self.owes.entry(boot).or_insert(now);
        }
    }

    /// Whether a publish sent to `boot` at `sent` and answered Ok was a false promise.
    pub fn published_stale(&self, boot: Boot, sent: Time) -> bool {
        self.superseded(boot.node) && self.owes.get(&boot).is_some_and(|at| *at < sent)
    }

    fn superseded(&self, node: NodeId) -> bool {
        self.held.get(&node).is_some_and(|t| *t < self.token)
    }
}
