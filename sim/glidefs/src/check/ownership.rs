//! Who may serve a volume, and whose writes count.
//!
//! **The writer mark** (`ARCHITECTURE.md`, "What it does not make durable"; `kernels/src/cache_loss.rs`): an attach marks the head with its
//! disk, only a detach by the marked writer (or a rollback) clears the mark, and an attach from any other disk is refused while it stands. Calls
//! overlap (a replaced holder does not know it was replaced), and the history cannot say when between its send and its answer a call ran, or
//! whether an unanswered one did. So the mark is every value that some order of the calls, consistent with sends and answers, could leave
//! ([`Mark`]). An attach answered Ok in no such order served a lost cache, whatever bytes it then returns (bug 22).
//!
//!
//! **Fencing**: once an attach at a newer token is answered Ok, a write sent to an older holder can never be published. The older holder may
//! answer its own guest from its own cache, but a drain, snapshot or detach of it that owes such a write must not be answered Ok
//! (`kernels/src/detach_kernel.rs`: a fenced teardown owes its dirty blocks).
use super::content::Time;
use crate::history::{Boot, Token};
use crate::plan::{NodeId, StepId};
use std::collections::{BTreeMap, BTreeSet};

/// A node's disk; losing it makes another.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Disk {
    pub node: NodeId,
    pub epoch: u32,
}

/// The step and the call of it.
pub type Call = (StepId, u32);

/// What a call does to the mark when it runs.
#[derive(Clone, Copy, Debug)]
pub enum Ask {
    Attach(Disk),
    /// An attach with a new size drains, detaches and opens again (`block/router.rs`, `resize_export`): it may stop half way, mark cleared.
    Resize(Disk),
    /// A detach or a purge: it clears its own disk's mark and no other (`kernels/src/cache_loss.rs`, `may_clear_mark`: not a fenced writer's).
    Release(Disk),
    Rollback,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Ran {
    Did,
    /// A resize that released and did not open again.
    Half,
    /// An attach over another writer's mark.
    Lost,
}

impl Ask {
    /// What the call may do when it runs over `mark`, and what it leaves.
    fn over(self, mark: Option<Disk>) -> Vec<(Ran, Option<Disk>)> {
        let open = |d| mark.is_none_or(|m| m == d);
        match self {
            Ask::Attach(d) if open(d) => vec![(Ran::Did, Some(d))],
            Ask::Resize(d) if open(d) => vec![(Ran::Did, Some(d)), (Ran::Half, None)],
            Ask::Attach(_) | Ask::Resize(_) => vec![(Ran::Lost, mark)],
            Ask::Release(d) => vec![(Ran::Did, mark.filter(|m| *m != d))],
            Ask::Rollback => vec![(Ran::Did, None)],
        }
    }
}

/// One order so far: the mark it left, and which of the calls still unanswered have run in it.
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
struct Way {
    mark: Option<Disk>,
    ran: BTreeMap<Call, Ran>,
}

/// Every order the history allows, as a register the calls in flight act on.
#[derive(Debug)]
pub struct Mark {
    ways: BTreeSet<Way>,
    pending: BTreeMap<Call, (NodeId, Ask)>,
}

impl Default for Mark {
    fn default() -> Mark {
        Mark { ways: BTreeSet::from([Way::default()]), pending: BTreeMap::new() }
    }
}

impl Mark {
    pub fn send(&mut self, call: Call, node: NodeId, ask: Ask) {
        self.pending.insert(call, (node, ask));
        self.close();
    }

    /// Run every call in flight at every point it could.
    fn close(&mut self) {
        let mut todo: Vec<Way> = self.ways.iter().cloned().collect();
        while let Some(way) = todo.pop() {
            for (call, (_, ask)) in &self.pending {
                if way.ran.contains_key(call) {
                    continue;
                }
                for (ran, mark) in ask.over(way.mark) {
                    let mut next = Way { mark, ran: way.ran.clone() };
                    next.ran.insert(*call, ran);
                    if self.ways.insert(next.clone()) {
                        todo.push(next);
                    }
                }
            }
        }
    }

    /// The call was answered: only the orders in which it `fits` are left. `false`: no order does, and all are kept.
    pub fn answer(&mut self, call: Call, fits: impl Fn(Option<Ran>) -> bool) -> bool {
        if self.pending.remove(&call).is_none() {
            return true;
        }
        let fit = self.ways.iter().any(|w| fits(w.ran.get(&call).copied()));
        self.ways = std::mem::take(&mut self.ways)
            .into_iter()
            .filter(|w| !fit || fits(w.ran.get(&call).copied()))
            .map(|mut w| {
                w.ran.remove(&call);
                w
            })
            .collect();
        fit
    }

    /// The node is gone: what it had in flight has run by now or never will.
    pub fn ended(&mut self, node: NodeId) {
        let gone: Vec<Call> = self.pending.iter().filter(|(_, (n, _))| *n == node).map(|(c, _)| *c).collect();
        gone.into_iter().for_each(|c| {
            self.answer(c, |_| true);
        });
    }

    pub fn may_be(&self, mark: Option<Disk>) -> bool {
        self.ways.iter().any(|w| w.mark == mark)
    }
}

#[derive(Debug, Default)]
pub struct Owner {
    pub mark: Mark,
    /// The disk that last served the volume.
    pub holder: Option<Disk>,
    /// Counts the changes of what serves the volume: what was sent before one says nothing of what is served after it.
    pub reign: u32,
    /// A rollback fenced the holder.
    fenced: bool,
    /// The newest token attached, and when its attach was first answered.
    token: Token,
    token_at: Time,
    held: BTreeMap<NodeId, Token>,
    /// The newest token any request carried, answered or not.
    asked: Token,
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
    pub fn holds(&self, node: NodeId) -> bool {
        !self.fenced && self.holder.is_some_and(|d| d.node == node)
    }

    /// The attach was answered Ok. `Err`: it opened a volume it had to refuse.
    pub fn attached(&mut self, call: Call, disk: Disk, token: Token, now: Time) -> Result<Served, ()> {
        if !self.mark.answer(call, |ran| ran == Some(Ran::Did)) {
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
        // The newest owner again: what its guest writes from here on can be published.
        self.owes.retain(|boot, _| boot.node != disk.node);
        Ok(self.serve(disk))
    }

    /// `disk` answered a request. With no attach ever answered, that shows it serves.
    pub fn proved(&mut self, disk: Disk) -> Served {
        if self.token == Token::default() && self.mark.may_be(Some(disk)) { self.serve(disk) } else { Served::Same }
    }

    fn serve(&mut self, disk: Disk) -> Served {
        let served = match self.holder {
            Some(was) if was != disk => Served::Reloaded { same_disk: false },
            Some(_) if self.fenced => Served::Reloaded { same_disk: true },
            _ => Served::Same,
        };
        if served != Served::Same || self.holder != Some(disk) {
            self.reign += 1;
        }
        (self.holder, self.fenced) = (Some(disk), false);
        served
    }

    /// The detach was answered Ok. Says whether it was the holder's, and so published.
    pub fn detached(&mut self, call: Call, disk: Disk) -> bool {
        self.mark.answer(call, |ran| ran == Some(Ran::Did));
        self.holder == Some(disk) && !self.fenced
    }

    /// The rollback was answered Ok: the loss is accepted and the old writer fenced.
    pub fn rolled_back(&mut self, call: Call) {
        self.mark.answer(call, |ran| ran == Some(Ran::Did));
        self.fenced = true;
    }

    /// `boot` answered Ok a write sent at `sent`.
    pub fn wrote(&mut self, boot: Boot, sent: Time, now: Time) {
        if self.replaced(boot.node, sent) {
            self.owes.entry(boot).or_insert(now);
        }
    }

    /// Whether a newer attach had been answered when something was sent to `node` at `sent`.
    pub fn replaced(&self, node: NodeId, sent: Time) -> bool {
        self.superseded(node) && sent > self.token_at
    }

    /// Whether a publish sent to `boot` at `sent` and answered Ok was a false promise.
    pub fn published_stale(&self, boot: Boot, sent: Time) -> bool {
        self.superseded(boot.node) && self.owes.get(&boot).is_some_and(|at| *at < sent)
    }

    /// A request that carries `token` was sent.
    pub fn asked(&mut self, token: Token) {
        self.asked = self.asked.max(token);
    }

    /// Whether anyone was ever sent a newer token than `node` attached with. Nothing else can supersede it.
    pub fn may_be_superseded(&self, node: NodeId) -> bool {
        self.held.get(&node).is_none_or(|t| *t < self.asked)
    }

    pub fn superseded(&self, node: NodeId) -> bool {
        self.held.get(&node).is_some_and(|t| *t < self.token)
    }
}
