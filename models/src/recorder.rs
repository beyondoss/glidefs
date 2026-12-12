//! The recorder: what a property reads. It sees the store's truth (every landed op, every state) and the acks actors report; an actor's
//! belief is never a fact here. Properties:
//!
//! * P1 no pack a manifest or snapshot names is missing from the store (`harness.rs`, a state predicate).
//! * P2 no acked write is lost: a pack a writer was acked for stays in the store until a later acked commit of that volume drops it, or
//!   the volume is purged.
//! * P3 at most one live writer per fence token.
//! * P4 dead-stability: once a stored pack is named by no root, held by no live actor or in-flight write, and marked by no marker, nothing
//!   ever names it again.
//! * P5 monotone counters: a key's etags only grow, and the versions the store has issued never fall.
//! * P6 a `Creating` head younger than the reap margin is never deleted by the reaper (`Note::Reaped`): a create in flight is not reaped.
//! * L1 (liveness hook, `Bounds::liveness`): along every run that ends, no stored pack is left that nothing names, holds or marks.
use crate::store::{Body, Op, PackSet, Reply, Store};
use std::collections::BTreeSet;

pub const P3: u8 = 1;
pub const P4: u8 = 2;
pub const P5: u8 = 4;
pub const P6: u8 = 8;

/// What an actor tells the recorder after an acknowledged step.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Note {
    /// A commit naming `packs` was acknowledged to the guest of volume `vol`.
    Acked { vol: u8, packs: PackSet },
    /// A commit of `vol` that stops naming `packs` was acknowledged: they are no longer owed to its guest.
    Dropped { vol: u8, packs: PackSet },
    /// `vol` was purged: nothing is owed to it.
    Purged { vol: u8 },
    /// The reaper deleted a `Creating` head whose age it judged to be `age_ms`.
    Reaped { age_ms: u64 },
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Recorder {
    pub violations: u8,
    acked: BTreeSet<(u8, u8)>,
    dead_seen: PackSet,
}

impl Recorder {
    /// A request landed.
    pub fn landed(&mut self, before: &Store, op: &Op, reply: &Reply, _after: &Store) {
        if let (Op::Put { key, .. }, Reply::PutOk { etag }) = (op, reply)
            && *etag <= before.last_etag(key)
        {
            self.violations |= P5;
        }
    }

    pub fn note(&mut self, n: Note) {
        match n {
            Note::Acked { vol, packs } => self.acked.extend((0..16u8).filter(|p| packs >> p & 1 == 1).map(|p| (vol, p))),
            Note::Dropped { vol, packs } => self.acked.retain(|(v, p)| !(*v == vol && packs >> p & 1 == 1)),
            Note::Purged { vol } => self.acked.retain(|(v, _)| *v != vol),
            Note::Reaped { age_ms } => {
                if age_ms < glidefs_kernels::gc_liveness::CREATING_REAP_MS {
                    self.violations |= P6;
                }
            }
        }
    }

    /// After every step.
    pub fn after_step(&mut self, before: &Store, after: &Store, held: PackSet, tokens: &[(u8, u8)]) {
        if after.versions() < before.versions() {
            self.violations |= P5;
        }
        let mut seen = BTreeSet::new();
        if tokens.iter().any(|t| !seen.insert(*t)) {
            self.violations |= P3;
        }
        let named = after.named();
        let dead = (0..16u8)
            .filter(|p| after.has_pack(*p) && named >> p & 1 == 0 && held >> p & 1 == 0 && !after.has_marker_for(*p))
            .fold(0, |acc: PackSet, p| acc | 1 << p);
        self.dead_seen |= dead;
        if (named | held) & self.dead_seen != 0 {
            self.violations |= P4;
        }
    }

    /// The packs a writer was acked for that the store no longer holds.
    pub fn acked_lost(&self, s: &Store) -> PackSet {
        self.acked.iter().filter(|(_, p)| !s.has_pack(*p)).fold(0, |acc, (_, p)| acc | 1 << p)
    }

    pub fn no_garbage(&self, s: &Store, held: PackSet) -> bool {
        let named = s.named();
        !(0..16u8).any(|p| s.has_pack(p) && named >> p & 1 == 0 && held >> p & 1 == 0 && !s.has_marker_for(p))
    }
}

/// Whether a body is a root.
pub fn is_root(b: &Body) -> bool {
    matches!(b, Body::Manifest { .. } | Body::Snapshot { .. })
}
