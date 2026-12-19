//! The world: a store, the requests in flight to it, the actors, and the recorder. Generic over the actor type.
//!
//! The only way an [`Actor`] touches the store is a [`Move::Call`] of one [`Op`]. Its answer comes back as a later step, so every I/O
//! is its own step and no actor can read a class of objects in one move. A request has its own life, apart from its caller's:
//!
//! * `Land(req)`: the store applies the op (the linearization point; a LIST page picks one of the answers C8 allows) and, if its caller
//!   still waits, the caller sees the reply; or the reply is lost and the caller learns "ambiguous" (C10: landed, answer lost).
//! * `Timeout(req)`: the caller gives up on a call that has not landed: it learns "ambiguous", and the request stays in flight; it may
//!   still land at any later time (nobody sees the answer), or be dropped (`Drop(req)`): not landed.
//! * A decision an actor makes from what it has read is folded into the step before its next call (`chain`): it touches nothing but the
//!   actor, so it commutes with every other step.
//! * `Kill(actor)` stops an actor at any step, with its requests still in flight; `Restart(actor)` starts its next incarnation.
//!
//! One actor has at most one call outstanding. Any interleaving of concurrent calls is some order of single calls (each call's
//! effect is at its `Land`), so serial issue in every order loses no behaviour of a pipelined caller.
use crate::correspondence::Site;
use crate::recorder::{Note, Recorder};
use crate::store::{Op, Open, PackSet, Reply, Store};
use std::collections::BTreeMap;
use std::fmt::Debug;
use std::hash::Hash;
use stateright::{Model, Property};

/// What an actor does next.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Move<A> {
    /// A step with no I/O: a decision from what the actor already read. `text` names it in a trace; `site` is the production call
    /// site it stands for (`correspondence.rs`).
    Local { to: A, site: Site, text: String },
    /// One I/O. `to` is the actor while it waits: it is told the answer with [`Actor::on_reply`] or [`Actor::on_ambiguous`].
    Call { op: Op, to: A, site: Site },
}

impl<A> Move<A> {
    pub fn local(site: Site, text: impl Into<String>, to: A) -> Move<A> {
        Move::Local { to, site, text: text.into() }
    }
    pub fn call(site: Site, op: Op, to: A) -> Move<A> {
        Move::Call { op, to, site }
    }
    pub fn site(&self) -> Site {
        match self {
            Move::Local { site, .. } | Move::Call { site, .. } => *site,
        }
    }
    fn label(&self) -> String {
        match self {
            Move::Local { site, text, .. } => format!("{text}  [{}]", site.id()),
            Move::Call { op, site, .. } => format!("{}  [{}]", op.short(), site.id()),
        }
    }
}

/// What a reply did to an actor: its next state, and what the recorder should know.
pub struct Reacted<A> {
    pub to: A,
    pub note: Option<Note>,
}

impl<A> From<A> for Reacted<A> {
    fn from(to: A) -> Self {
        Reacted { to, note: None }
    }
}

pub trait Actor: Clone + Debug + Hash + PartialEq + Eq {
    /// The next steps from this state, when idle. Empty: the actor is finished. It reads nothing but itself.
    fn moves(&self) -> Vec<Move<Self>>;
    fn on_reply(&self, op: &Op, reply: &Reply) -> Reacted<Self>;
    fn on_ambiguous(&self, op: &Op) -> Self;
    /// This actor starts only once the actor in that slot has ended, whatever its outcome (`finished`): a retry of a cut that was given up on.
    fn after_finished(&self) -> Option<usize> {
        None
    }
    /// This actor has ended, committed or not.
    fn finished(&self) -> bool {
        false
    }
    /// Whether a call of this actor may time out when the world restricts timeouts to flagged calls (`World::only_flagged_timeouts`).
    fn may_time_out(&self, _op: &Op) -> bool {
        false
    }
    /// The next incarnation after a kill; `n` counts the restarts of this actor so far.
    fn restart(&self, n: u8) -> Self;
    fn name(&self) -> String;
    /// Packs this actor has read or is about to publish and may still make a root name: a fork's copy of its source, a writer's
    /// upload. A pack neither a root, a marker nor a live actor holds is dead.
    fn holds(&self) -> PackSet {
        0
    }
    /// The slot whose actor must have committed before this one starts (a clone of a volume exists only once its fork returned).
    fn needs(&self) -> Option<usize> {
        None
    }
    /// This actor has done what others may depend on.
    fn committed(&self) -> bool {
        false
    }
    /// The volume this actor is creating and has not yet committed (a fork's child before its recheck): its manifest is not a root
    /// anything serves, so a pack it names is not owed.
    fn provisional(&self) -> Option<u8> {
        None
    }
    /// A wake read of this actor answered LineageLost for an `m/` the head it read afterwards no longer named (or could not read): P9.
    fn lost_unnamed(&self) -> bool {
        false
    }
    /// The fence token of a writer.
    fn writer_token(&self) -> Option<(u8, u8)> {
        None
    }
    /// This actor cuts snapshots (layout v5.1): a snapshot object is a root a pack is owed to only once its cut has passed its recheck
    /// (`committed_snapshot`), because only then is its id reported, so only then can a fork or a tag name it.
    fn cuts_snapshots(&self) -> bool {
        false
    }
    /// The snapshot `(volume, seq)` whose cut this actor has committed.
    fn committed_snapshot(&self) -> Option<(u8, u8)> {
        None
    }
    /// This actor as it starts once `src` (the actor in its `needs()` slot) has committed: a fork names the snapshot id the cut returned.
    fn sees(&self, _src: &Self) -> Self {
        self.clone()
    }
    /// The volume whose flush lock this actor holds in its current state (a flush that commits a manifest, a cut, a live tag). The lock is
    /// in-process: a killed actor holds none.
    fn holds_lock(&self) -> Option<u8> {
        None
    }
    /// The volume whose flush lock this actor's next move takes: it may not move while another live actor holds it.
    fn wants_lock(&self) -> Option<u8> {
        None
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Phase {
    Idle,
    Waiting(u16),
    Dead,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Slot<A> {
    pub actor: A,
    pub phase: Phase,
    pub restarts: u8,
    /// Calls issued so far: a request is named by its caller and this count, so the same calls in another interleaving are one state.
    pub sent: u8,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Req {
    /// The slot that issued it, while it still waits for the answer.
    pub by: Option<usize>,
    pub op: Op,
    /// A LIST whose first page has begun and not yet answered: what it opened on (C8: writes between its begin and its answer may or
    /// may not be in the answer, however few the pages).
    pub open: Option<Open>,
}

/// How much adversity a run has: each is a budget, so the state space is finite.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Bounds {
    pub kills: u8,
    pub timeouts: u8,
    /// Keys per LIST page.
    pub page: usize,
    pub liveness: bool,
    /// Check P1 (and P6) alone: a run that looks for a counterexample of one property need not exhaust the space for the others.
    pub only_p1: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct World<A> {
    pub store: Store,
    pub reqs: BTreeMap<u16, Req>,
    pub slots: Vec<Slot<A>>,
    pub kills_left: u8,
    pub timeouts_left: u8,
    /// Only calls an actor says may time out (`Actor::may_time_out`) do: a run that looks at one actor's lost answers keeps the state space to them.
    pub only_flagged_timeouts: bool,
    pub rec: Recorder,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Act {
    /// Slot `0` takes move `1`; `2` is the move's label (it names the step in a trace).
    Step(usize, usize, String),
    /// Request `0` lands; `1` picks the answer a LIST allows; `2`: the reply is lost on its way back (the caller learns "ambiguous").
    /// When it lands with its caller still waiting, the caller sees the reply in the same step: handing a reply over changes nothing
    /// anyone else can see, so a later hand-over is indistinguishable from the caller's next step coming later.
    Land(u16, usize, bool, String),
    /// The caller gives up on a call that has not landed (C10): it may still land later, or be dropped.
    Timeout(u16, String),
    Drop(u16, String),
    Kill(usize),
    Restart(usize),
}

/// Whether slot `i`'s call `op` may time out now.
fn times_out<A: Actor>(w: &World<A>, i: usize, op: &Op) -> bool {
    w.timeouts_left > 0 && (!w.only_flagged_timeouts || w.slots[i].actor.may_time_out(op))
}

pub struct GcModel<A: Actor> {
    pub init: World<A>,
    pub bounds: Bounds,
}

impl<A: Actor> World<A> {
    pub fn new(store: Store, actors: Vec<A>, b: Bounds) -> World<A> {
        let mut rec = Recorder::default();
        rec.seed(&store);
        World {
            store,
            reqs: BTreeMap::new(),
            slots: actors.into_iter().map(|actor| Slot { actor, phase: Phase::Idle, restarts: 0, sent: 0 }).collect(),
            kills_left: b.kills,
            timeouts_left: b.timeouts,
            only_flagged_timeouts: false,
            rec,
        }
    }

    /// Packs held by a live actor or named by a write still in flight.
    pub fn held(&self) -> PackSet {
        let live = self.slots.iter().filter(|s| s.phase != Phase::Dead).fold(0, |acc, s| acc | s.actor.holds());
        self.reqs.values().fold(live, |acc, r| acc | op_names(&r.op))
    }

    /// The packs the committed roots name: every head (a fork child that has not passed its recheck is not committed) and every snapshot
    /// (in a world whose actors cut snapshots, only a snapshot whose cut passed its recheck and that nothing tombed).
    pub fn committed_named(&self) -> PackSet {
        use crate::store::Class;
        let provisional: Vec<u8> = self.slots.iter().filter_map(|s| s.actor.provisional()).collect();
        let cuts = self.slots.iter().any(|s| s.actor.cuts_snapshots());
        self.store
            .iter()
            .filter(|(k, _)| !(matches!(k.class, Class::Manifest | Class::Head | Class::Base) && provisional.contains(&k.a)))
            .filter(|(k, _)| {
                k.class != Class::Snapshot
                    || !cuts
                        || (self.slots.iter().any(|s| s.actor.committed_snapshot() == Some((k.a, k.b)))
                            && self.store.get(&crate::store::Key::tomb_at(k.a, k.b)).is_none()
                            && self.store.get(&crate::store::Key::inc_tomb(k.a)).is_none())
            })
            .fold(0, |acc, (_, o)| acc | o.body.names())
    }

    /// Slot `i`'s actor as it moves: one that needs another's commit sees what that commit returned.
    pub fn view(&self, i: usize) -> A {
        let a = &self.slots[i].actor;
        match a.needs() {
            Some(j) if self.slots[j].actor.committed() => a.sees(&self.slots[j].actor),
            _ => a.clone(),
        }
    }

    fn settle(&mut self, before: &Store) {
        let held = self.held();
        let tokens: Vec<(u8, u8)> =
            self.slots.iter().filter(|s| s.phase != Phase::Dead).filter_map(|s| s.actor.writer_token()).collect();
        self.rec.after_step(before, &self.store, held, &tokens);
    }
}

/// Move `m` of `actor`, with every decision that follows it and has no other choice folded in, up to the actor's next call (or its
/// next real choice). A decision touches nothing but the actor, so doing it now or at the actor's next turn is the same behaviour.
/// Returns the move to apply and its trace label.
fn chain<A: Actor>(actor: &A, m: usize) -> Option<(Move<A>, String)> {
    let mut mv = actor.moves().into_iter().nth(m)?;
    let mut label = mv.label();
    while let Move::Local { to, .. } = &mv {
        let mut next = to.moves();
        if next.len() != 1 {
            break;
        }
        let nx = next.remove(0);
        label = format!("{label}; {}", nx.label());
        // Keep the first Local's effect and continue from the actor it leads to.
        mv = match nx {
            Move::Local { to, site, text } => Move::Local { to, site, text },
            call @ Move::Call { .. } => call,
        };
    }
    Some((mv, label))
}

fn op_names(op: &Op) -> PackSet {
    match op {
        Op::Put { body, .. } | Op::MpuStart { body, .. } => body.names(),
        _ => 0,
    }
}

impl<A: Actor> GcModel<A> {
    /// What request `r` may be answered with now: a LIST's first page begins (one way) and then answers (every way C8 allows).
    fn answers(&self, store: &Store, r: &Req) -> Vec<Reply> {
        match (&r.op, &r.open) {
            (Op::ListPage { token: None, .. }, None) => vec![Reply::NotFound],
            (Op::ListPage { prefix, .. }, Some(open)) => store.pages(*prefix, open.start, None, &open.keys, self.bounds.page),
            (op, _) => store.outcomes(op, self.bounds.page).into_iter().map(|(_, r)| r).collect(),
        }
    }
}

impl<A: Actor> Model for GcModel<A> {
    type State = World<A>;
    type Action = Act;

    fn init_states(&self) -> Vec<World<A>> {
        vec![self.init.clone()]
    }

    fn actions(&self, w: &World<A>, out: &mut Vec<Act>) {
        for (i, s) in w.slots.iter().enumerate() {
            match s.phase {
                Phase::Idle => {
                    let free = s.actor.wants_lock().is_none_or(|v| {
                        !w.slots.iter().enumerate().any(|(j, o)| j != i && o.phase != Phase::Dead && o.actor.holds_lock() == Some(v))
                    });
                    let ready = free
                        && s.actor.needs().is_none_or(|j| w.slots[j].actor.committed())
                        && s.actor.after_finished().is_none_or(|j| w.slots[j].actor.finished());
                    let actor = w.view(i);
                    for m in 0..actor.moves().len() {
                        if !ready {
                            break;
                        }
                        if let Some((_, label)) = chain(&actor, m) {
                            out.push(Act::Step(i, m, format!("{}: {}", s.actor.name(), label)));
                        }
                    }
                    if w.kills_left > 0 && !s.actor.moves().is_empty() {
                        out.push(Act::Kill(i));
                    }
                }
                Phase::Waiting(_) => {
                    if w.kills_left > 0 {
                        out.push(Act::Kill(i));
                    }
                }
                Phase::Dead => {
                    // A restarted actor that has nothing left to do is not worth a state.
                    out.push(Act::Restart(i));
                }
            }
        }
        for (&id, r) in &w.reqs {
            let n = self.answers(&w.store, r).len();
            let who = r.by.map_or("(caller gone)".to_string(), |i| w.slots[i].actor.name());
            let phase = match (&r.op, &r.open) {
                (Op::ListPage { token: None, .. }, None) => "LIST begins",
                (Op::ListPage { .. }, _) => "LIST page answers",
                _ => "lands",
            };
            let what = format!("store: {who}: {} {phase}", r.op.short());
            for c in 0..n {
                out.push(Act::Land(id, c, false, what.clone()));
                let beginning = matches!(&r.op, Op::ListPage { token: None, .. }) && r.open.is_none();
                if r.by.is_some_and(|i| times_out(w, i, &r.op)) && !beginning {
                    out.push(Act::Land(id, c, true, format!("{what}, THE REPLY IS LOST")));
                }
            }
            match r.by {
                Some(i) if times_out(w, i, &r.op) => out.push(Act::Timeout(id, format!("store: {who}: gives up on {}", r.op.short()))),
                None => out.push(Act::Drop(id, format!("store: {} is never applied", r.op.short()))),
                _ => {}
            }
        }
    }

    fn next_state(&self, w: &World<A>, act: Act) -> Option<World<A>> {
        let mut n = w.clone();
        let before = w.store.clone();
        match act {
            Act::Step(i, m, _) => {
                let (mv, _) = chain(&w.view(i), m)?;
                match mv {
                    Move::Local { to, .. } => n.slots[i].actor = to,
                    Move::Call { op, to, .. } => {
                        let id = ((i as u16) << 8) | u16::from(n.slots[i].sent);
                        n.slots[i].sent += 1;
                        n.reqs.insert(id, Req { by: Some(i), op, open: None });
                        n.slots[i].actor = to;
                        n.slots[i].phase = Phase::Waiting(id);
                    }
                }
            }
            Act::Land(id, c, lost, _) => {
                // A LIST's first page lands in two steps: it begins, then it answers.
                if let Op::ListPage { prefix, token: None } = &w.reqs.get(&id)?.op
                    && w.reqs[&id].open.is_none()
                {
                    let (store, open) = w.store.open_list(*prefix);
                    n.store = store;
                    n.reqs.get_mut(&id)?.open = Some(open);
                    n.settle(&before);
                    return Some(n);
                }
                let r = n.reqs.remove(&id)?;
                let (store, reply) = if r.open.is_some() {
                    let Op::ListPage { prefix, .. } = &r.op else { return None };
                    let open = r.open.as_ref()?;
                    let reply = w.store.pages(*prefix, open.start, None, &open.keys, self.bounds.page).into_iter().nth(c)?;
                    (w.store.clone(), reply)
                } else {
                    w.store.outcomes(&r.op, self.bounds.page).into_iter().nth(c)?
                };
                n.store = store;
                n.rec.landed(&before, &r.op, &reply, &n.store);
                if let Some(i) = r.by {
                    if lost {
                        n.timeouts_left = n.timeouts_left.checked_sub(1)?;
                        n.slots[i].actor = n.slots[i].actor.on_ambiguous(&r.op);
                    } else {
                        let Reacted { to, note } = n.slots[i].actor.on_reply(&r.op, &reply);
                        n.slots[i].actor = to;
                        if let Some(note) = note {
                            n.rec.note(note);
                        }
                    }
                    n.slots[i].phase = Phase::Idle;
                }
            }
            Act::Timeout(id, _) => {
                n.timeouts_left = n.timeouts_left.checked_sub(1)?;
                let r = n.reqs.get_mut(&id)?;
                let i = r.by.take()?;
                let op = r.op.clone();
                n.slots[i].actor = n.slots[i].actor.on_ambiguous(&op);
                n.slots[i].phase = Phase::Idle;
            }
            Act::Drop(id, _) => {
                if n.reqs.get(&id)?.by.is_some() {
                    return None;
                }
                n.reqs.remove(&id);
            }
            Act::Kill(i) => {
                n.kills_left = n.kills_left.checked_sub(1)?;
                if let Phase::Waiting(id) = n.slots[i].phase {
                    n.reqs.get_mut(&id)?.by = None;
                }
                n.slots[i].phase = Phase::Dead;
            }
            Act::Restart(i) => {
                let s = &mut n.slots[i];
                s.restarts += 1;
                s.actor = s.actor.restart(s.restarts);
                s.phase = Phase::Idle;
            }
        }
        n.settle(&before);
        Some(n)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        let mut p = vec![
            Property::always("P1 no pack a root names is deleted", |_, w: &World<A>| w.committed_named() & !present(&w.store) == 0),
            Property::always("P2 no acked write is lost", |_, w: &World<A>| w.rec.acked_lost(&w.store) == 0),
            Property::always("P3 at most one live writer per token", |_, w: &World<A>| w.rec.violations & crate::recorder::P3 == 0),
            Property::always("P4 a dead pack stays dead", |_, w: &World<A>| w.rec.violations & crate::recorder::P4 == 0),
            Property::always("P5 counters are monotone", |_, w: &World<A>| w.rec.violations & crate::recorder::P5 == 0),
            Property::always("P6 a Creating head inside the reap margin is never reaped", |_, w: &World<A>| w.rec.violations & crate::recorder::P6 == 0),
            Property::always("P7 no two cuts of one volume share a seq", |_, w: &World<A>| w.rec.violations & crate::recorder::P7 == 0),
            Property::always("P8 a cut's seq is above every earlier cut's of its volume", |_, w: &World<A>| w.rec.violations & crate::recorder::P8 == 0),
            Property::always("P9 a wake read is LineageLost only if the head still names the m/", |_, w: &World<A>| !w.slots.iter().any(|s| s.actor.lost_unnamed())),
            Property::always("P10 no DynamoDB head holds a manifest over 8 KB inline", |_, w: &World<A>| w.rec.violations & crate::recorder::P10 == 0),
            Property::always("P11 no head names a missing m/", |_, w: &World<A>| {
                w.store.iter().all(|(k, o)| match &o.body {
                    crate::store::Body::SpillHead { spill, .. } => w.store.get(&crate::store::Key::spill(k.a, *spill)).is_some(),
                    _ => true,
                })
            }),
            Property::always("P12 an image-index entry never changes kind", |_, w: &World<A>| w.rec.violations & crate::recorder::P12 == 0),
            Property::always("P13 a base's trailer names the snapshot it was copied from", |_, w: &World<A>| w.rec.violations & crate::recorder::P13 == 0),
            Property::always("P14 a head of another fmt is never served, claimed or deleted", |_, w: &World<A>| w.rec.violations & crate::recorder::P14 == 0),
            Property::always("P15 a head's fence token never lowers", |_, w: &World<A>| w.rec.violations & crate::recorder::P15 == 0),
            Property::always("P16 a snapshot's index entry is deleted only after its tomb stands", |_, w: &World<A>| w.rec.violations & crate::recorder::P16 == 0),
        ];
        if self.bounds.only_p1 {
            // P1, and P6 (a decision about one actor that needs no other property's bookkeeping).
            p.retain(|q| q.name.starts_with("P1") || q.name.starts_with("P6") || q.name.starts_with("P7") || q.name.starts_with("P8") || q.name.starts_with("P9") || q.name.starts_with("P12") || q.name.starts_with("P13") || q.name.starts_with("P14"));
        }
        if self.bounds.liveness {
            p.push(Property::eventually("L1 a pack nothing names, holds or marks is deleted", |_, w: &World<A>| w.rec.no_garbage(&w.store, w.held())));
        }
        p
    }
}

/// The packs the store holds.
pub fn present(s: &Store) -> PackSet {
    (0..16u8).filter(|p| s.has_pack(*p)).fold(0, |acc, p| acc | 1 << p)
}
