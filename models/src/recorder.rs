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
//! * P7 no two cuts of one volume name the same snapshot seq; P8 a cut's seq is above every earlier cut's of its volume, across relocations and
//!   crashed cuts (`Note::Cut`, the cut's seq is `head_kernel::cut_slot`).
//! * P9 a wake read is LineageLost for a spilled manifest only when the head read after the `m/` answered 404 still named it (a state predicate, `harness.rs`, over the reader); P10 no
//!   DynamoDB head holds a manifest over `ddb_meta::INLINE_MAX` inline (`Note::Inlined`). P11 (`harness.rs`, a state predicate): no head names a missing `m/`.
//! * P12 an image-index entry never changes kind: a base's entry is never a tag's, a tag's never a base's (`promote_plan::index_plan`, CT 3.5, CT 4.8).
//! * P13 a base's trailer names the snapshot it was copied from: its source incarnation is the source volume's (the model has one incarnation per
//!   volume), never `0` and never another's (`promote_plan::trailer_source`, CT 3.11).
//! * P14 a head of another fmt is inert: once the store holds one, nothing replaces or deletes it on the strength of a decode (`head_kernel::decode`
//!   refuses it, T0.2 b), so it is never served, claimed or purged.
//! * P15 a head's fence token never lowers: an attach decided on a read that is older than the head's current version lands only as a CAS on that
//!   version, so it is refused when the head moved (`head_kernel::step_fresh` Seize names the read's version, `HeadRegister::attach_on`).
//! * P16 a snapshot's index entry is deleted only after its tomb stands (`snapshot_delete`: a snapshot that is readable (no tomb) with no entry is a delete the listing
//!   forgot and a fork still serves). The recorder remembers every tomb it saw stand: the collector may remove an orphan tomb later, and the entry's retry is not a breach.
//! * L1 (liveness hook, `Bounds::liveness`): along every run that ends, no stored pack is left that nothing names, holds or marks.
use crate::store::{Body, Class, Key, Op, PackSet, Reply, Store};
use std::collections::{BTreeMap, BTreeSet};

pub const P3: u16 = 1;
pub const P4: u16 = 2;
pub const P5: u16 = 4;
pub const P6: u16 = 8;
pub const P7: u16 = 16;
pub const P8: u16 = 32;
pub const P12: u16 = 64;
pub const P10: u16 = 128;
pub const P13: u16 = 256;
pub const P14: u16 = 512;
pub const P15: u16 = 1024;
pub const P16: u16 = 2048;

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
    /// A cut of `vol` committed its W-cut and named its snapshot `seq` (`head_kernel::cut_slot`).
    Cut { vol: u8, seq: u8 },
    /// A commit naming `packs` was acknowledged for `vol` with its manifest of `len` bytes held inline in the head.
    AckedInline { vol: u8, packs: PackSet, len: u64 },
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Recorder {
    pub violations: u16,
    acked: BTreeSet<(u8, u8)>,
    dead_seen: PackSet,
    /// Every `(volume, seq)` a cut named, deleted snapshots included.
    cuts: BTreeSet<(u8, u8)>,
    /// The kind each image-index entry has been seen with (`true`: a base's).
    ix_kinds: BTreeMap<Key, bool>,
    /// The keys that have held a head of another fmt.
    legacy: BTreeSet<Key>,
    /// Every snapshot `(volume, seq)` whose tomb has stood in the store.
    tombed: BTreeSet<(u8, u8)>,
}

impl Recorder {
    /// A request landed.
    pub fn landed(&mut self, before: &Store, op: &Op, reply: &Reply, after: &Store) {
        match op {
            Op::Put { key, .. } if key.class == Class::Tomb && after.get(key).is_some() => {
                self.tombed.insert((key.a, key.b));
            }
            Op::Delete { key } if key.class == Class::SnapIx && !self.tombed.contains(&(key.a, key.b)) => self.violations |= P16,
            _ => {}
        }
        if let (Op::Put { key, .. }, Reply::PutOk { etag }) = (op, reply)
            && *etag <= before.last_etag(key)
        {
            self.violations |= P5;
        }
        if let (Op::Put { key, body: Body::Head { tok: new, .. }, .. }, Reply::PutOk { .. }) = (op, reply)
            && let Some(Body::Head { tok: old, .. }) = before.get(key).map(|o| &o.body)
            && new < old
        {
            self.violations |= P15;
        }
    }

    /// The store the world starts from: its entries and legacy heads are what P12 and P14 compare every later state to.
    pub fn seed(&mut self, s: &Store) {
        self.scan(s);
    }

    fn scan(&mut self, s: &Store) {
        for (k, o) in s.iter() {
            match (&k.class, &o.body) {
                (Class::Ix, Body::IxBase | Body::IxTag { .. }) => {
                    let base = matches!(o.body, Body::IxBase);
                    if *self.ix_kinds.entry(*k).or_insert(base) != base {
                        self.violations |= P12;
                    }
                }
                (Class::Base, Body::Base { vol, inc, .. }) if vol != inc => self.violations |= P13,
                (_, Body::LegacyHead) => {
                    self.legacy.insert(*k);
                }
                _ => {}
            }
        }
        // An entry that left the store changed kind too (nothing deletes one).
        if self.ix_kinds.keys().any(|k| s.get(k).is_none()) {
            self.violations |= P12;
        }
        if self.legacy.iter().any(|k| !matches!(s.get(k).map(|o| &o.body), Some(Body::LegacyHead))) {
            self.violations |= P14;
        }
    }

    pub fn note(&mut self, n: Note) {
        match n {
            Note::Acked { vol, packs } => self.acked.extend((0..16u8).filter(|p| packs >> p & 1 == 1).map(|p| (vol, p))),
            Note::Dropped { vol, packs } => self.acked.retain(|(v, p)| !(*v == vol && packs >> p & 1 == 1)),
            Note::Purged { vol } => self.acked.retain(|(v, _)| *v != vol),
            Note::Cut { vol, seq } => {
                if self.cuts.iter().any(|&(v, s)| v == vol && s == seq) {
                    self.violations |= P7;
                } else if self.cuts.iter().any(|&(v, s)| v == vol && s > seq) {
                    self.violations |= P8;
                }
                self.cuts.insert((vol, seq));
            }
            Note::AckedInline { vol, packs, len } => {
                self.acked.extend((0..16u8).filter(|p| packs >> p & 1 == 1).map(|p| (vol, p)));
                if len > glidefs_kernels::ddb_meta::INLINE_MAX {
                    self.violations |= P10;
                }
            }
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
        self.scan(after);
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
