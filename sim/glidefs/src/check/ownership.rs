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

/// Orders so far that left one mark. A call still unanswered that changed the mark in them is in `ran`. Any other may have run at a point where it
/// changed nothing, in any way `could` says, or not at all, each independently of the rest: so it is not split into one way for each choice, which
/// with a lane's retries in flight (seed 1103: 18 attaches) is millions of them.
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
struct Way {
    mark: Option<Disk>,
    ran: BTreeMap<Call, Ran>,
    could: BTreeMap<Call, u8>,
}

impl Way {
    /// Whether some order of it has `call` as `fits` says.
    fn fits(&self, call: Call, fits: &impl Fn(Option<Ran>) -> bool) -> bool {
        if let Some(&ran) = self.ran.get(&call) {
            return fits(Some(ran));
        }
        let could = self.could.get(&call).copied().unwrap_or(0);
        fits(None) || [Ran::Did, Ran::Half, Ran::Lost].into_iter().any(|r| could & (1 << r as u8) != 0 && fits(Some(r)))
    }
}

/// Every order the history allows, as a register the calls in flight act on.
#[derive(Debug)]
pub struct Mark {
    ways: BTreeSet<Way>,
    pending: BTreeMap<Call, (NodeId, Ask)>,
    /// More ways than this are not told apart: see [`Mark::blur`].
    most: usize,
}

/// Seed 40597: calls that set the mark and calls that clear it, all in flight, have one way for each order of each subset.
const MOST_WAYS: usize = 2000;

impl Default for Mark {
    fn default() -> Mark {
        Mark { ways: BTreeSet::from([Way::default()]), pending: BTreeMap::new(), most: MOST_WAYS }
    }
}

impl Mark {
    pub fn send(&mut self, call: Call, node: NodeId, ask: Ask) {
        self.pending.insert(call, (node, ask));
        self.close();
    }

    /// Run every call in flight at every point it could.
    fn close(&mut self) {
        let mut todo: Vec<Way> = std::mem::take(&mut self.ways).into_iter().collect();
        while let Some(mut way) = todo.pop() {
            if self.ways.len() >= self.most {
                todo.push(way);
                self.ways.extend(todo);
                return self.blur();
            }
            let open: Vec<(Call, Ask)> = self.pending.iter().filter(|(c, _)| !way.ran.contains_key(c)).map(|(c, (_, a))| (*c, *a)).collect();
            for &(call, ask) in &open {
                for (ran, mark) in ask.over(way.mark) {
                    if mark == way.mark {
                        *way.could.entry(call).or_default() |= 1 << ran as u8;
                    }
                }
            }
            if !self.ways.insert(way.clone()) {
                continue;
            }
            for &(call, ask) in &open {
                for (ran, mark) in ask.over(way.mark) {
                    if mark != way.mark {
                        let mut next = Way { mark, ..way.clone() };
                        next.could.remove(&call);
                        next.ran.insert(call, ran);
                        todo.push(next);
                    }
                }
            }
        }
    }

    /// One way for each mark, in which a call in flight may have run any number of times. That allows every order there is and some there are not,
    /// so the rule may miss a loss here and never invents one.
    fn blur(&mut self) {
        let mut could: BTreeMap<Option<Disk>, BTreeMap<Call, u8>> = BTreeMap::new();
        for way in std::mem::take(&mut self.ways) {
            let at = could.entry(way.mark).or_default();
            way.could.iter().for_each(|(call, bits)| *at.entry(*call).or_default() |= bits);
            way.ran.iter().for_each(|(call, ran)| *at.entry(*call).or_default() |= 1 << *ran as u8);
        }
        let mut before = None;
        while before.as_ref() != Some(&could) {
            before = Some(could.clone());
            for (&mark, had) in before.iter().flatten() {
                for (&call, (_, ask)) in &self.pending {
                    for (ran, next) in ask.over(mark) {
                        let at = could.entry(next).or_default();
                        had.iter().for_each(|(call, bits)| *at.entry(*call).or_default() |= bits);
                        *at.entry(call).or_default() |= 1 << ran as u8;
                    }
                }
            }
        }
        self.ways = could.into_iter().map(|(mark, could)| Way { mark, ran: BTreeMap::new(), could }).collect();
    }

    /// The call was answered: only the orders in which it `fits` are left. `false`: no order does, and all are kept.
    pub fn answer(&mut self, call: Call, fits: impl Fn(Option<Ran>) -> bool) -> bool {
        if self.pending.remove(&call).is_none() {
            return true;
        }
        let fit = self.ways.iter().any(|w| w.fits(call, &fits));
        self.ways = std::mem::take(&mut self.ways)
            .into_iter()
            .filter(|w| !fit || w.fits(call, &fits))
            .map(|mut w| {
                w.ran.remove(&call);
                w.could.remove(&call);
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
    /// Rollbacks sent and neither answered Ok nor refused, that may have run since the holder last opened.
    rollbacks: BTreeSet<Call>,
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

    /// `disk` answered a request. With no attach ever answered, that shows it serves. So it does of the disk that replaced the holder's own: that
    /// one is gone, and a device answers its guest before its attach is answered (seed 94251).
    pub fn proved(&mut self, disk: Disk) -> Served {
        let replaced = self.holder.is_some_and(|was| was.node == disk.node && was != disk);
        if (self.token == Token::default() || replaced) && self.mark.may_be(Some(disk)) { self.serve(disk) } else { Served::Same }
    }

    fn serve(&mut self, disk: Disk) -> Served {
        let served = match self.holder {
            Some(was) if was != disk => Served::Reloaded { same_disk: false },
            Some(_) if self.fenced || !self.rollbacks.is_empty() => Served::Reloaded { same_disk: true },
            _ => Served::Same,
        };
        if served != Served::Same || self.holder != Some(disk) {
            self.reign += 1;
        }
        (self.holder, self.fenced) = (Some(disk), false);
        // One still in its node may run after this.
        self.rollbacks.retain(|c| self.mark.pending.contains_key(c));
        served
    }

    /// Whether a request sent at `sent` with `token` had to be refused: a newer token's attach was answered before it left.
    pub fn below_the_fence(&self, token: Token, sent: Time) -> bool {
        token < self.token && sent > self.token_at
    }

    /// The detach was answered Ok. Says whether it was the holder's, and so published.
    pub fn detached(&mut self, call: Call, disk: Disk) -> bool {
        self.mark.answer(call, |ran| ran == Some(Ran::Did));
        self.holder == Some(disk) && !self.fenced
    }

    pub fn send_rollback(&mut self, call: Call, node: NodeId) {
        self.rollbacks.insert(call);
        self.mark.send(call, node, Ask::Rollback);
    }

    /// The rollback was refused, so it never ran.
    pub fn rollback_refused(&mut self, call: Call) {
        self.rollbacks.remove(&call);
    }

    /// The rollback was answered Ok: the loss is accepted and the old writer fenced.
    pub fn rolled_back(&mut self, call: Call) {
        self.rollbacks.remove(&call);
        self.mark.answer(call, |ran| ran == Some(Ran::Did));
        self.fenced = true;
    }

    /// `boot` answered Ok a write sent at `sent`.
    pub fn wrote(&mut self, boot: Boot, sent: Time, now: Time) {
        if self.replaced(boot.node, sent) {
            self.owes.entry(boot).or_insert(now);
        }
    }

    /// `boot` said that it dropped what it could not publish, so it owes it no more.
    pub fn dropped(&mut self, boot: Boot) {
        self.owes.remove(&boot);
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

#[cfg(test)]
mod tests {
    use super::*;

    /// The definition: every order, one way for each.
    #[derive(Default)]
    struct Plain {
        ways: BTreeSet<(Option<Disk>, BTreeMap<Call, Ran>)>,
        pending: BTreeMap<Call, (NodeId, Ask)>,
    }

    impl Plain {
        fn close(&mut self) {
            let mut todo: Vec<_> = self.ways.iter().cloned().collect();
            while let Some((mark, had)) = todo.pop() {
                for (call, (_, ask)) in self.pending.iter().filter(|(c, _)| !had.contains_key(c)) {
                    for (ran, mark) in ask.over(mark) {
                        let mut next = (mark, had.clone());
                        next.1.insert(*call, ran);
                        if self.ways.insert(next.clone()) {
                            todo.push(next);
                        }
                    }
                }
            }
        }

        fn answer(&mut self, call: Call, fits: impl Fn(Option<Ran>) -> bool) -> bool {
            if self.pending.remove(&call).is_none() {
                return true;
            }
            let fit = self.ways.iter().any(|w| fits(w.1.get(&call).copied()));
            let ways = std::mem::take(&mut self.ways).into_iter().filter(|w| !fit || fits(w.1.get(&call).copied()));
            self.ways = ways.map(|mut w| {
                w.1.remove(&call);
                w
            }).collect();
            fit
        }
    }

    #[test]
    fn the_mark_says_what_every_order_says() {
        let disk = |n| Disk { node: n, epoch: 0 };
        for seed in 0..4000u64 {
            let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
            let mut below = |n: u64| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x % n
            };
            let (mut mark, mut plain) = (Mark { most: usize::MAX, ..Mark::default() }, Plain::default());
            // The one that never tells ways apart allows whatever is so, as long as nothing was wrong.
            let (mut blurred, mut legal) = (Mark { most: 1, ..Mark::default() }, true);
            plain.ways.insert((None, BTreeMap::new()));
            for step in 0..24u32 {
                if below(2) == 0 && plain.pending.len() < 6 {
                    let d = disk(below(3) as NodeId);
                    let ask = [Ask::Attach(d), Ask::Attach(d), Ask::Resize(d), Ask::Release(d), Ask::Rollback][below(5) as usize];
                    mark.send((step, 0), d.node, ask);
                    blurred.send((step, 0), d.node, ask);
                    plain.pending.insert((step, 0), (d.node, ask));
                    plain.close();
                } else if let Some(&call) = plain.pending.keys().nth(below(6) as usize) {
                    let want = [None, Some(Ran::Did), Some(Ran::Half), Some(Ran::Lost)];
                    let allowed = 1 + below(15);
                    let fits = |r| (0..4).any(|i| want[i] == r && allowed & (1 << i) != 0);
                    let fit = plain.answer(call, fits);
                    assert_eq!(mark.answer(call, fits), fit, "seed {seed} step {step}");
                    legal &= fit;
                    assert!(blurred.answer(call, fits) || !legal, "seed {seed} step {step}");
                }
                for m in [None, Some(disk(0)), Some(disk(1)), Some(disk(2))] {
                    let may = plain.ways.iter().any(|w| w.0 == m);
                    assert_eq!(mark.may_be(m), may, "seed {seed} step {step} {m:?}");
                    assert!(blurred.may_be(m) || !may || !legal, "seed {seed} step {step} {m:?}");
                }
            }
        }
    }

    /// Seed 1103: more calls in flight than one way for each order can hold.
    #[test]
    fn forty_attaches_in_flight_are_judged_at_once() {
        let d = Disk { node: 0, epoch: 0 };
        let mut mark = Mark::default();
        (0..40).for_each(|step| mark.send((step, 0), 0, Ask::Attach(d)));
        assert!(mark.ways.len() <= 41, "{}", mark.ways.len());
        assert!(mark.answer((7, 0), |ran| ran == Some(Ran::Did)));
        mark.ended(0);
        assert!(mark.may_be(Some(d)) && !mark.may_be(None));
    }
    /// Seed 40597: attaches and detaches in flight together.
    #[test]
    fn calls_in_flight_that_set_and_clear_the_mark_are_judged_at_once() {
        let mut mark = Mark::default();
        for step in 0..40 {
            let d = Disk { node: (step % 3) as NodeId, epoch: 0 };
            mark.send((step, 0), d.node, if step % 2 == 0 { Ask::Attach(d) } else { Ask::Release(d) });
            assert!(mark.ways.len() <= MOST_WAYS + 1);
        }
        assert!(mark.may_be(None) && mark.may_be(Some(Disk { node: 1, epoch: 0 })));
        assert!(mark.answer((6, 0), |ran| ran == Some(Ran::Did)));
    }
}
