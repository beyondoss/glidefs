//! What one 4 KiB page may hold, judged from what was asked and answered. Pages are independent: nothing is promised across them.
//!
//! **A page is a register.** Each value on it has a *cluster*: the write that made it and the reads that returned it. A cluster has `done`, the
//! time by which the write had taken effect if it ever did (its answer, or the first read of it, or the death of its process), and `s`, the
//! latest time at which something of the cluster was sent. `x` is certainly older than `c` when `x.done < c.s`. A register history with such
//! clusters is linearizable exactly when no two of them are each certainly older than the other (Gibbons and Korach, "Testing shared memories",
//! SIAM J. Comput. 1997), so a read is checked against that and nothing else. A write is certain to have happened only once it is answered Ok or
//! read: one answered with an error, or never answered, may or may not have, and until it is read it forces nothing. An error answer still
//! bounds it, because a write is performed inside its own request (`block/handler.rs`, `write`: no task outlives the call).
//!
//! **Zeros repeat** (a trim, a write of zeros, a page never written), so a read of zeros may belong to any of several clusters. A [`Content`] is the
//! set of [`World`]s, one per way of assigning the reads so far; a read keeps the assignments that stay legal and fails when none does.
//!
//! **A death of the process alone** (a kill, `SIGTERM`, a handoff's predecessor) loses nothing that was answered Ok: the machine and its page cache
//! run on (`ARCHITECTURE.md`, "A restart is not a power loss"). So it changes nothing a page may hold, but for what it left unanswered: a write
//! never answered Ok is there or not, whatever was read of it before, and once it is read, or a flush is sent after the death, that is settled.
//! Kept is not durable: only a cover makes it so, and a power loss before one may still lose it.
//!
//! **A power loss** keeps a page's newest covered write or any write not certainly older than it (`ARCHITECTURE.md`, "What an
//! acknowledged FLUSH makes durable"). Covered: answered before a successful flush, drain, snapshot or detach was sent, or a FUA write itself.
//! Unread, the page stays open: each survivor is what the disk may hold. The first read chooses one, and the rest may only come back through
//! another power loss (they are *shadowed*) if the chosen one is still uncovered. A flush after the crash covers whichever is there.
//!
//! **Another disk** (moved, or lost and rolled back) reads the store, which holds any value not certainly older than a *published* one (answered
//! before a drain, snapshot or detach). The background flush may publish anything, in any order, so nothing more is known of the store.
//!
//! **Cost.** For a page with `w` writes: a read is `O(k w)` and a crash `O(w^2)` per world, `k` being the clusters holding the value read (1 except
//! for zeros). Worlds only multiply when reads of zeros fit several zero writes that race each other, and a world that allows no more than
//! another is dropped.
use crate::history::Page;
use crate::plan::StepId;
use std::collections::BTreeSet;

/// The position of an event in the history: the order in which things happened.
pub type Time = u64;
const NEVER: Time = Time::MAX;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Place {
    /// Written since the disk was last lost track of (a crash, or another disk).
    Write,
    /// The disk may hold it: a survivor not yet read.
    Initial,
    /// The survivor the first read chose.
    Chosen,
    /// A survivor not chosen: not readable, but a second crash may bring it back.
    Shadowed,
    /// Not on the disk; the store may still hold it.
    Lost,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Cluster {
    value: Page,
    step: Option<StepId>,
    /// When the write was sent: unlike `s`, no read moves it.
    sent: Time,
    s: Time,
    done: Time,
    happened: bool,
    /// When the write was answered Ok, else never.
    ok: Time,
    place: Place,
    /// A cover reached it.
    durable: bool,
    /// Whether the disk, and the store, may still hold it. A cover ends that for everything certainly older than what it covers, then and
    /// there: a read that comes later orders nothing that was already covered.
    on_disk: bool,
    in_store: bool,
    /// Came with the copy this volume was forked from.
    origin: bool,
    /// When the process that held it died with it never answered Ok, else never.
    died: Time,
    /// When the first cover after that death was sent, else never.
    swept: Time,
    /// Answered Ok, and a death may have left a failed sync of it unrecorded: a flush no longer covers it.
    unclaimed: bool,
}

impl Cluster {
    fn held(value: Page, at: Time) -> Cluster {
        Cluster { value, step: None, sent: at, s: at, done: at, happened: true, ok: NEVER, place: Place::Initial, durable: true, on_disk: true, in_store: true, origin: false, died: NEVER, swept: NEVER, unclaimed: false }
    }
    /// The finish that reads must respect: a write that may never have happened forces nothing.
    fn f(&self) -> Time {
        if self.happened { self.done } else { NEVER }
    }
}

#[derive(Clone, Debug, PartialEq)]
struct World {
    clusters: Vec<Cluster>,
    /// A cover succeeded since the disk was last lost track of, so what the first read finds is covered too (`true`: and published).
    covered: Option<bool>,
    /// The last death of a process that left the machine running.
    killed: Option<Time>,
}

impl World {
    fn chosen(&self) -> bool {
        self.clusters.iter().any(|c| c.place == Place::Chosen)
    }

    fn readable(&self, c: &Cluster) -> bool {
        match c.place {
            Place::Write | Place::Chosen => true,
            Place::Initial => !self.chosen(),
            Place::Shadowed | Place::Lost => false,
        }
    }

    /// Cluster `i` is covered: what is certainly older than it is gone from the disk, and with `publish` from the store.
    fn supersede(&mut self, i: usize, publish: bool) {
        self.clusters[i].durable = true;
        let s = self.clusters[i].s;
        for (j, x) in self.clusters.iter_mut().enumerate() {
            if j != i && x.done < s {
                x.on_disk = false;
                x.in_store &= !publish;
            }
        }
    }

    /// The world in which the read sent at `sent` and answered `now` returned cluster `i`, if that is legal.
    fn read(&self, i: usize, sent: Time, now: Time) -> Option<World> {
        let mut w = self.clone();
        let before = w.clusters[i];
        let c = &mut w.clusters[i];
        c.s = c.s.max(sent);
        c.done = c.done.min(now);
        c.happened = true;
        let c = *c;
        let cycle = w.clusters.iter().enumerate().any(|(j, u)| j != i && matches!(u.place, Place::Write | Place::Chosen) && c.f() < u.s && u.f() < c.s);
        if cycle {
            return None;
        }
        if before.place == Place::Initial {
            for (j, y) in w.clusters.iter_mut().enumerate() {
                if j != i && y.place == Place::Initial {
                    y.place = if before.done < y.s { Place::Lost } else { Place::Shadowed };
                }
            }
            w.clusters[i].place = Place::Chosen;
            // What was there when the cover ran is what is read now, so the other survivors were not.
            if let Some(publish) = w.covered {
                w.clusters[i].durable = true;
                for (j, x) in w.clusters.iter_mut().enumerate() {
                    if j != i && x.place != Place::Write {
                        x.on_disk = false;
                        x.in_store &= !publish;
                    }
                }
            }
        }
        if before.place == Place::Write {
            // What a death left unanswered and a cover came after is, once read, what was on the disk when that cover ran.
            if c.swept != NEVER {
                w.supersede(i, false);
            }
            // And an answered write read, which that cover claimed, says such a write was not there.
            for (j, x) in w.clusters.iter_mut().enumerate() {
                if j != i && !c.unclaimed && x.swept != NEVER && c.ok < x.swept {
                    x.on_disk = false;
                }
            }
        }
        Some(w)
    }

    /// A cover of what was answered before `before`, and of `fua`'s write.
    fn cover(&mut self, before: Time, publish: bool, fua: Option<StepId>) {
        self.covered = Some(publish || self.covered == Some(true));
        let sole = !self.chosen() && self.clusters.iter().filter(|c| c.place == Place::Initial).count() == 1;
        // A publish carries to the store whatever the disk holds, a torn page included.
        if publish {
            self.clusters.iter_mut().filter(|c| matches!(c.place, Place::Initial | Place::Chosen) && c.on_disk).for_each(|c| c.in_store = true);
        }
        self.clusters.iter_mut().filter(|c| c.died < before && c.swept == NEVER).for_each(|c| c.swept = before);
        for i in 0..self.clusters.len() {
            let c = self.clusters[i];
            let there = c.place == Place::Chosen || (sole && c.place == Place::Initial);
            let answered = c.ok < before && (publish || !c.unclaimed);
            // One a death left unanswered and that was read since is there too.
            let found = c.died < before && c.happened;
            if there || (c.place == Place::Write && (answered || found || (fua.is_some() && c.step == fua))) {
                self.supersede(i, publish);
            }
        }
    }

    fn kill(&mut self, now: Time, unrecorded: bool, carried: &BTreeSet<StepId>) {
        self.killed = Some(now);
        for c in self.clusters.iter_mut().filter(|c| c.place == Place::Write && c.died == NEVER) {
            if c.ok == NEVER && c.step.is_some_and(|s| carried.contains(&s)) {
                // Still on its way.
            } else if c.ok == NEVER {
                (c.died, c.done, c.s, c.happened) = (now, c.done.min(now), c.sent, false);
            } else if unrecorded && !c.durable {
                c.unclaimed = true;
            }
        }
    }

    fn crash(&mut self, now: Time, torn: bool, carried: &BTreeSet<StepId>) {
        for c in &mut self.clusters {
            // Still on its way to the successor: it is performed there, whatever the disk kept.
            if c.place == Place::Write && c.ok == NEVER && c.died == NEVER && c.step.is_some_and(|s| carried.contains(&s)) {
                continue;
            }
            (c.died, c.swept, c.unclaimed) = (NEVER, NEVER, false);
            if c.place == Place::Lost || !c.on_disk {
                (c.place, c.on_disk) = (Place::Lost, false);
            } else {
                c.place = Place::Initial;
                c.done = c.done.min(now);
            }
        }
        (self.covered, self.killed) = (None, None);
        // Power loss may tear unsynced bytes at 512 (`E-powerloss`, `kernels/src/durability.rs`): a page with an uncovered write may be a mix.
        if torn && self.clusters.iter().any(|c| c.place == Place::Initial && !c.durable && c.step.is_some()) {
            // The background flush publishes what the disk holds, a torn page too.
            self.clusters.push(Cluster { durable: false, ..Cluster::held(Page::Torn, now) });
        }
    }

    fn reload(&mut self, now: Time, same_disk: bool) {
        // What neither holds is kept as lost: it still says what a later read of it was.
        self.killed = None;
        for c in &mut self.clusters {
            (c.died, c.swept, c.unclaimed) = (NEVER, NEVER, false);
            let alive = c.in_store || (same_disk && c.place != Place::Lost && c.on_disk);
            c.place = if alive { Place::Initial } else { Place::Lost };
            c.on_disk = alive;
            c.done = c.done.min(now);
            c.durable = c.in_store;
        }
        self.covered = Some(true);
    }

    /// Whether `self` allows everything `other` does, so that `other` adds nothing.
    fn allows(&self, other: &World) -> bool {
        self.covered == other.covered
            && self.clusters.len() == other.clusters.len()
            && self.clusters.iter().zip(&other.clusters).all(|(a, b)| {
                let same = Cluster { s: b.s, done: b.done, happened: b.happened, ..*a } == *b;
                same && a.s <= b.s && a.done >= b.done && (!a.happened || b.happened)
            })
    }
}

/// Why a read is illegal.
#[derive(Debug)]
pub struct Illegal {
    pub kind: &'static str,
    /// What the read could have returned.
    pub could: BTreeSet<Page>,
}

#[derive(Clone, Debug)]
pub struct Content(Vec<World>);

impl Content {
    /// A page nobody wrote.
    pub fn blank() -> Content {
        Content(vec![World { clusters: vec![Cluster::held(Page::Zero, 0)], covered: None, killed: None }])
    }

    /// A page of a fork, holding one of `values` in the store.
    pub fn forked(values: &BTreeSet<Page>) -> Content {
        let clusters = values.iter().map(|v| Cluster { origin: true, ..Cluster::held(*v, 0) }).collect();
        Content(vec![World { clusters, covered: Some(true), killed: None }])
    }

    /// Another fork of the same copy has read it: the copy holds only `values`.
    pub fn narrow(&mut self, values: &BTreeSet<Page>) {
        for w in &mut self.0 {
            w.clusters.retain(|c| !c.origin || c.place != Place::Initial || values.contains(&c.value));
        }
    }

    pub fn write(&mut self, step: StepId, value: Page, now: Time) {
        for w in &mut self.0 {
            let c = Cluster { step: Some(step), done: NEVER, happened: false, place: Place::Write, durable: false, ..Cluster::held(value, now) };
            w.clusters.push(c);
        }
    }

    /// The write of `step` was answered: Ok, or with an error.
    pub fn answered(&mut self, step: StepId, ok: bool, now: Time) {
        for c in self.0.iter_mut().flat_map(|w| &mut w.clusters).filter(|c| c.step == Some(step)) {
            c.done = c.done.min(now);
            if ok {
                c.happened = true;
                c.ok = now;
            }
        }
    }

    /// A flush (or with `publish`, a drain, snapshot or detach) sent at `before` succeeded.
    pub fn cover(&mut self, before: Time, publish: bool) {
        self.0.iter_mut().for_each(|w| w.cover(before, publish, None));
    }

    /// The trim of `step` carried FUA and was answered Ok: it holds, and says nothing of anything else (the contract's rule 6).
    pub fn durable(&mut self, step: StepId) {
        for w in &mut self.0 {
            if let Some(i) = w.clusters.iter().position(|c| c.step == Some(step) && c.place == Place::Write) {
                w.supersede(i, false);
            }
        }
    }

    /// The write of `step`, sent at `before`, carried FUA and was answered Ok: a flush that covers itself too.
    pub fn fua(&mut self, step: StepId, before: Time) {
        self.0.iter_mut().for_each(|w| w.cover(before, false, Some(step)));
    }

    /// The process holding the disk died and the machine runs on. `unrecorded`: a sync failed in it that it may not have recorded. The writes of
    /// the `carried` steps go on at its successor.
    pub fn kill(&mut self, now: Time, unrecorded: bool, carried: &BTreeSet<StepId>) {
        self.0.iter_mut().for_each(|w| w.kill(now, unrecorded, carried));
    }

    /// The machine lost power, or the daemon restarted as after that. `torn`: by power loss. `carried` as for [`Self::kill`]: a handoff's device
    /// keeps a request, a machine without power does not.
    pub fn crash(&mut self, now: Time, torn: bool, carried: &BTreeSet<StepId>) {
        self.0.iter_mut().for_each(|w| w.crash(now, torn, carried));
    }

    /// The disk dropped marks of writes it had flushed: what the store holds may be read again.
    pub fn lose_tail(&mut self) {
        for w in &mut self.0 {
            for c in w.clusters.iter_mut().filter(|c| c.in_store) {
                (c.place, c.on_disk) = (Place::Initial, true);
            }
            w.covered = None;
        }
    }

    /// The volume is served from another disk, or (`same_disk`) from this one after its loss was accepted.
    pub fn reload(&mut self, now: Time, same_disk: bool) {
        self.0.iter_mut().for_each(|w| w.reload(now, same_disk));
    }

    /// A read sent at `sent` and answered at `now` returned `value`. `Ok(true)`: it certainly read what the volume was forked with.
    pub fn read(&mut self, value: Page, sent: Time, now: Time) -> Result<bool, Illegal> {
        let mut after: Vec<World> = Vec::new();
        let mut origin = true;
        for w in &self.0 {
            for (i, c) in w.clusters.iter().enumerate() {
                if c.value != value || !w.readable(c) {
                    continue;
                }
                let Some(next) = w.read(i, sent, now) else { continue };
                origin &= c.origin;
                if !after.iter().any(|a| a.allows(&next)) {
                    after.retain(|a| !next.allows(a));
                    after.push(next);
                }
            }
        }
        if after.is_empty() {
            return Err(self.illegal(value, sent, now));
        }
        self.0 = after;
        Ok(origin)
    }

    fn illegal(&self, value: Page, sent: Time, now: Time) -> Illegal {
        let w = &self.0[0];
        let could = self
            .0
            .iter()
            .flat_map(|w| w.clusters.iter().enumerate().filter(|(i, c)| w.readable(c) && w.read(*i, sent, now).is_some()).map(|(_, c)| c.value))
            .collect();
        let found: Vec<usize> = (0..w.clusters.len()).filter(|i| w.clusters[*i].value == value).collect();
        // An answered write over what was found, and a death of the process since its answer: the death lost it.
        let lost = w.killed.and_then(|k| w.clusters.iter().find(|c| c.place == Place::Write && c.ok < k && found.iter().any(|i| w.clusters[*i].done < c.sent)));
        let kind = if let Some(c) = lost {
            if c.durable { "lost_flushed_write" } else { "lost_acked_write" }
        } else if found.is_empty() {
            if matches!(value, Page::Garbage | Page::Torn | Page::Flipped(_)) { "garbage" } else { "future_or_foreign_write" }
        } else if found.iter().any(|i| w.readable(&w.clusters[*i])) {
            "stale_read"
        } else if found.iter().all(|i| w.clusters[*i].place != Place::Shadowed)
            && found.iter().any(|i| w.clusters.iter().any(|c| c.durable && w.clusters[*i].done < c.sent))
        {
            "lost_flushed_write"
        } else {
            "unsettled"
        };
        Illegal { kind, could }
    }

    /// What a copy sent at `sent` and answered now may hold: a value the page had at some moment in between.
    pub fn cut(&self, sent: Time) -> BTreeSet<Page> {
        let mut values = BTreeSet::new();
        for w in &self.0 {
            for (i, x) in w.clusters.iter().enumerate() {
                let superseded = w.clusters.iter().enumerate().any(|(j, c)| j != i && matches!(c.place, Place::Write | Place::Chosen) && c.f() < sent && x.done < c.s);
                if w.readable(x) && !superseded {
                    values.insert(x.value);
                }
            }
        }
        values
    }
}
