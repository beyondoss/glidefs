//! The object store, as the documented S3 Standard contract (`glidefs/tests/store_contract/spec.rs`, clauses C1-C16) and nothing more.
//!
//! A process never holds a `Store`. It names an [`Op`]; the world applies it at the request's linearization point and the process later
//! sees a [`Reply`] or an ambiguous end. One op reads or writes ONE key, or returns ONE page of a listing. There is no call that reads a
//! class of objects at once, so a model cannot assume one by construction (the Theorem G of V4-REVIEW s2 did: it read each root class in
//! one atomic step).
//!
//! * C1/C2/C3 `Put` with [`Cond::Create`] / [`Cond::IfMatch`] is one atomic test-and-write per key.
//! * C4 `Get` answers the object at its linearization point.
//! * C5 an etag names one version: it is the key's version counter, kept across a delete, so no two versions of a key share one.
//! * C6/C7 `Delete` is idempotent; `DeleteIfMatch` removes only the named version.
//! * C8 `ListPage` is NOT atomic. A key present for the whole LIST (it was there at the first page and was never deleted or rewritten
//!   since) is in the pages; a key created, rewritten or deleted during the LIST may or may not be. Pages are in ascending key order and
//!   each page is its own step.
//! * C10 ambiguity is the world's, see `harness.rs`: a call may land with its reply lost, or land late after the caller gave up.
//! * C16 multipart: `MpuStart` creates nothing visible, `MpuComplete` is the separate step that makes the object appear (unconditional,
//!   as `object_store`'s multipart has no condition).
use std::collections::{BTreeMap, BTreeSet};

/// A set of packs, one bit per pack id.
pub type PackSet = u16;

/// The key classes, in byte order of their prefixes (a LIST of a class is in this order).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Class {
    /// `chunks/{pack}.pack`
    Chunk,
    /// `chunks/{pack}.pack.claim.{token}`
    Claim,
    /// `exports/{vol}/export.json`
    Def,
    /// `manifests/{vol}`
    Manifest,
    /// `chunks/{pack}.pack.{volume}@{fence}.{lease}.mk`
    Marker,
    /// `snapshots/{name}`
    Snapshot,
    // --- layout v5.1 (`v51.rs`) ---
    /// `h/{h}/{vol}`: a volume's head register.
    Head,
    /// `p/{h}/{vol}/{inc}/{tok}/{seq}.{cid}`
    Pack,
    /// `s/{h}/{vol}/{inc}/{seq}.tomb`
    Tomb,
    /// `s/{h}/{vol}/{inc}.purged`
    IncTomb,
    /// `gc.pass/{collector}/{boot}/{pass}`
    Rec,
    /// `copy.epoch`: the pool's copy epoch (`gc_hop`, Theorem H), one object.
    Epoch,
    /// The wall clock, one object a clock actor advances: an actor reads the time with a GET, so a read is a step like any other.
    Clock,
    /// `bases/{name}`: a promoted base object (the snapshot's manifest and its trailer).
    Base,
    /// `D/index/images/{name}`: an image-index entry, a base's or a tag's pointer.
    Ix,
}

/// A key: its class, then the fields its name carries, so byte order is `(class, a, b, c)`.
/// Chunk `(pack)`, Claim `(pack, token)`, Marker `(pack, volume, generation)`, Manifest/Def/Snapshot `(name)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Key {
    pub class: Class,
    pub a: u8,
    pub b: u8,
    pub c: u8,
}

impl Key {
    /// Byte order of the names: a pack, its claims and its markers sit together under `chunks/`, ordered by pack first.
    fn sort_key(&self) -> (u8, u8, Class, u8, u8) {
        match self.class {
            Class::Chunk | Class::Claim | Class::Marker => (0, self.a, self.class, self.b, self.c),
            c => (1 + c as u8, self.a, c, self.b, self.c),
        }
    }
}

impl Ord for Key {
    fn cmp(&self, o: &Key) -> std::cmp::Ordering {
        self.sort_key().cmp(&o.sort_key())
    }
}

impl PartialOrd for Key {
    fn partial_cmp(&self, o: &Key) -> Option<std::cmp::Ordering> {
        Some(self.cmp(o))
    }
}

impl Key {
    pub const fn chunk(pack: u8) -> Key {
        Key {
            class: Class::Chunk,
            a: pack,
            b: 0,
            c: 0,
        }
    }
    pub const fn claim(pack: u8, token: u8) -> Key {
        Key {
            class: Class::Claim,
            a: pack,
            b: token,
            c: 0,
        }
    }
    pub const fn marker(pack: u8, vol: u8, fence: u8) -> Key {
        Key {
            class: Class::Marker,
            a: pack,
            b: vol,
            c: fence,
        }
    }
    pub const fn manifest(vol: u8) -> Key {
        Key {
            class: Class::Manifest,
            a: vol,
            b: 0,
            c: 0,
        }
    }
    pub const fn snapshot(name: u8) -> Key {
        Key::snapshot_at(name, 0)
    }
    /// A snapshot of volume `name` at sequence `seq` (`s/{h}/{vol}/{inc}/{seq}`; v5.1 only, the older models name it by volume).
    pub const fn snapshot_at(name: u8, seq: u8) -> Key {
        Key {
            class: Class::Snapshot,
            a: name,
            b: seq,
            c: 0,
        }
    }
    pub const fn def(vol: u8) -> Key {
        Key {
            class: Class::Def,
            a: vol,
            b: 0,
            c: 0,
        }
    }
    pub const fn head(vol: u8) -> Key {
        Key {
            class: Class::Head,
            a: vol,
            b: 0,
            c: 0,
        }
    }
    pub const fn pack(pack: u8) -> Key {
        Key {
            class: Class::Pack,
            a: pack,
            b: 0,
            c: 0,
        }
    }
    pub const fn tomb(snap: u8) -> Key {
        Key::tomb_at(snap, 0)
    }
    /// The tomb of the snapshot `snapshot_at(vol, seq)`.
    pub const fn tomb_at(vol: u8, seq: u8) -> Key {
        Key {
            class: Class::Tomb,
            a: vol,
            b: seq,
            c: 0,
        }
    }
    pub const fn inc_tomb(vol: u8) -> Key {
        Key {
            class: Class::IncTomb,
            a: vol,
            b: 0,
            c: 0,
        }
    }
    /// A pass record: collector `a`, boot `b`, pass `c`.
    pub const fn rec(collector: u8, boot: u8, pass: u8) -> Key {
        Key {
            class: Class::Rec,
            a: collector,
            b: boot,
            c: pass,
        }
    }
    pub const fn clock() -> Key {
        Key {
            class: Class::Clock,
            a: 0,
            b: 0,
            c: 0,
        }
    }
    /// The base object of name `name`.
    pub const fn base(name: u8) -> Key {
        Key {
            class: Class::Base,
            a: name,
            b: 0,
            c: 0,
        }
    }
    /// The image-index entry of name `name`.
    pub const fn ix(name: u8) -> Key {
        Key {
            class: Class::Ix,
            a: name,
            b: 0,
            c: 0,
        }
    }
    pub const fn epoch() -> Key {
        Key {
            class: Class::Epoch,
            a: 0,
            b: 0,
            c: 0,
        }
    }
}

/// A LIST prefix: a class, and optionally the pack or name that follows it (`chunks/{pack}.pack.`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Prefix {
    pub class: Class,
    pub a: Option<u8>,
    /// The whole family: `chunks/` (packs, claims and markers) for `Chunk`, `s/` (snapshots, tombs and incarnation tombs) for `Snapshot`.
    pub wide: bool,
}

impl Prefix {
    pub const fn class(class: Class) -> Prefix {
        Prefix {
            class,
            a: None,
            wide: false,
        }
    }
    pub const fn of(class: Class, a: u8) -> Prefix {
        Prefix {
            class,
            a: Some(a),
            wide: false,
        }
    }
    /// `chunks/`: the packs and the objects named after them.
    pub const fn chunks() -> Prefix {
        Prefix {
            class: Class::Chunk,
            a: None,
            wide: true,
        }
    }
    /// `s/`: snapshots, their tombs and the incarnation tombs, one LIST.
    pub const fn snaps() -> Prefix {
        Prefix {
            class: Class::Snapshot,
            a: None,
            wide: true,
        }
    }
    fn covers(&self, k: &Key) -> bool {
        let in_class = if self.wide {
            match self.class {
                Class::Snapshot => {
                    matches!(k.class, Class::Snapshot | Class::Tomb | Class::IncTomb)
                }
                _ => matches!(k.class, Class::Chunk | Class::Claim | Class::Marker),
            }
        } else {
            k.class == self.class
        };
        in_class && self.a.is_none_or(|a| a == k.a)
    }
}

/// What an object holds. Only what a decision reads is modelled.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Body {
    Pack,
    Claim,
    Marker,
    Def,
    /// A volume manifest: the packs it names and the fence generation of its holder.
    Manifest {
        packs: PackSet,
        fence: u8,
    },
    Snapshot {
        packs: PackSet,
    },
    /// A v5.1 head: the packs it names, its incarnation, token (`PURGING` = the purge claim), published count and whether it is still Creating.
    Head {
        packs: PackSet,
        inc: u8,
        tok: u8,
        published: u8,
        creating: bool,
    },
    Tomb,
    IncTomb,
    Rec,
    /// The copy epoch: the token the last cut or live tag wrote (`gc_hop::epoch_token`).
    Epoch(u8),
    /// The time, as an index into the scenario's instants (`gc::instant`).
    Clock(u8),
    /// A bless's claim on its base name (`base_trailer::claim_bytes`): the scratch's token. Names no pack.
    BaseClaim(u8),
    /// A promoted base: the manifest of the snapshot `(vol, inc, seq)` the trailer names as its source. A base is no root in this model (its packs are
    /// the snapshot's: the model checks the trailer's source, not the base's liveness).
    Base {
        vol: u8,
        inc: u8,
        seq: u8,
    },
    /// An image-index entry of kind Base naming `bases/{name}`.
    IxBase,
    /// An image-index entry of kind Tag pointing at the snapshot `(vol, seq)` (`Snapshot{vol, inc, seq}`; the model's one incarnation per volume).
    IxTag {
        vol: u8,
        seq: u8,
    },
    /// A head an older release wrote: its fmt is not this release's (`head_kernel::decode` refuses it). Names no pack: it is never served.
    LegacyHead,
}

/// The token of a Purging head (`u128::MAX` in the layout).
pub const PURGING: u8 = u8::MAX;

impl Body {
    /// The packs a root names (`VolumeManifest::all_pack_ids`).
    pub fn names(&self) -> PackSet {
        match self {
            Body::Manifest { packs, .. } | Body::Snapshot { packs } | Body::Head { packs, .. } => {
                *packs
            }
            _ => 0,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Obj {
    /// One version, one etag (C5): the key's version counter.
    pub etag: u32,
    pub body: Body,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Cond {
    Overwrite,
    /// `If-None-Match: *`
    Create,
    /// `If-Match: etag`
    IfMatch(u32),
}

/// Where a LIST stands. `start` is the epoch its first page opened; `start_keys` the keys under the prefix then.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ListToken {
    pub start: u32,
    pub after: Key,
    pub start_keys: Vec<(Key, u32)>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Op {
    Put {
        key: Key,
        body: Body,
        cond: Cond,
    },
    Get {
        key: Key,
    },
    Delete {
        key: Key,
    },
    DeleteIfMatch {
        key: Key,
        etag: u32,
    },
    MpuStart {
        key: Key,
        body: Body,
    },
    MpuComplete {
        id: u8,
    },
    /// One page: the first (`token: None`) starts the LIST.
    ListPage {
        prefix: Prefix,
        token: Option<ListToken>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Reply {
    PutOk {
        etag: u32,
    },
    /// `AlreadyExists` or `Precondition`: nothing changed.
    Refused,
    NotFound,
    Got {
        etag: u32,
        body: Body,
    },
    Deleted,
    CondDeleted(bool),
    /// `etags[i]` is the version of `keys[i]` the listing shows (a LIST shows each key's metadata at some moment while it runs).
    Listed {
        keys: Vec<Key>,
        etags: Vec<u32>,
        next: Option<ListToken>,
    },
    Mpu(u8),
}

/// The store.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Default)]
pub struct Store {
    /// key -> (object, the epoch the key last came into being: set when it was absent, kept by an overwrite).
    objs: BTreeMap<Key, (Obj, u32)>,
    /// key -> the last etag issued for it, kept across a delete: one etag, one version, ever (C5, C15).
    vers: BTreeMap<Key, u32>,
    /// Counts LIST starts only: a key is "there before a LIST" iff its epoch is below the LIST's start. (A global write clock would make
    /// every interleaving of the same writes a different state.)
    epoch: u32,
    mpus: BTreeMap<u8, (Key, Body)>,
    next_mpu: u8,
}

impl Store {
    pub fn with(objs: impl IntoIterator<Item = (Key, Body)>) -> Store {
        let mut s = Store::default();
        for (k, b) in objs {
            s.write(k, b);
        }
        s
    }

    /// The last etag issued for `k` (0: never written).
    pub fn last_etag(&self, k: &Key) -> u32 {
        self.vers.get(k).copied().unwrap_or(0)
    }

    /// Total versions ever issued: only grows.
    pub fn versions(&self) -> u32 {
        self.vers.values().sum()
    }

    pub fn get(&self, k: &Key) -> Option<&Obj> {
        self.objs.get(k).map(|(o, _)| o)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&Key, &Obj)> {
        self.objs.iter().map(|(k, (o, _))| (k, o))
    }

    /// The packs every manifest and snapshot in the store names.
    pub fn named(&self) -> PackSet {
        self.iter().fold(0, |acc, (_, o)| acc | o.body.names())
    }

    pub fn has_pack(&self, p: u8) -> bool {
        self.objs.contains_key(&Key::chunk(p)) || self.objs.contains_key(&Key::pack(p))
    }

    pub fn has_marker_for(&self, p: u8) -> bool {
        self.objs
            .keys()
            .any(|k| k.class == Class::Marker && k.a == p)
    }

    fn write(&mut self, key: Key, body: Body) -> u32 {
        let etag = self.last_etag(&key) + 1;
        self.vers.insert(key, etag);
        // An overwrite keeps the key present: it never leaves a LIST that was running (only a delete does).
        let born = self.objs.get(&key).map_or(self.epoch, |(_, b)| *b);
        self.objs.insert(key, (Obj { etag, body }, born));
        etag
    }

    /// Every way `op` can end, each with the store after it. One for every op but a LIST page, whose answer may omit or include
    /// the keys the LIST overlapped.
    pub fn outcomes(&self, op: &Op, page: usize) -> Vec<(Store, Reply)> {
        let mut s = self.clone();
        let reply = match op {
            Op::Put { key, body, cond } => {
                let ok = match (cond, s.objs.get(key)) {
                    (Cond::Overwrite, _) => true,
                    (Cond::Create, cur) => cur.is_none(),
                    (Cond::IfMatch(e), cur) => cur.is_some_and(|(o, _)| o.etag == *e),
                };
                if ok {
                    Reply::PutOk {
                        etag: s.write(*key, body.clone()),
                    }
                } else {
                    Reply::Refused
                }
            }
            Op::Get { key } => match s.objs.get(key) {
                Some((o, _)) => Reply::Got {
                    etag: o.etag,
                    body: o.body.clone(),
                },
                None => Reply::NotFound,
            },
            Op::Delete { key } => {
                s.objs.remove(key);
                Reply::Deleted
            }
            Op::DeleteIfMatch { key, etag } => match s.objs.get(key) {
                None => Reply::CondDeleted(true),
                Some((o, _)) if o.etag == *etag => {
                    s.objs.remove(key);
                    Reply::CondDeleted(true)
                }
                Some(_) => Reply::CondDeleted(false),
            },
            Op::MpuStart { key, body } => {
                let id = s.next_mpu;
                s.next_mpu = s.next_mpu.wrapping_add(1);
                s.mpus.insert(id, (*key, body.clone()));
                Reply::Mpu(id)
            }
            Op::MpuComplete { id } => match s.mpus.remove(id) {
                Some((key, body)) => Reply::PutOk {
                    etag: s.write(key, body),
                },
                None => Reply::Refused,
            },
            Op::ListPage { prefix, token } => {
                return self.list_outcomes(*prefix, token.as_ref(), page);
            }
        };
        vec![(s, reply)]
    }

    /// A LIST call begins (its first page is issued): a new epoch, so every write so far is before it and every later one is not.
    pub fn open_list(&self, prefix: Prefix) -> (Store, Open) {
        let mut s = self.clone();
        s.epoch += 1;
        let open = Open {
            start: s.epoch,
            keys: self
                .objs
                .iter()
                .filter(|(k, _)| prefix.covers(k))
                .map(|(k, (o, _))| (*k, o.etag))
                .collect(),
        };
        (s, open)
    }

    /// C8: the pages a LIST step may return. A key under the prefix when the LIST began that is present now and was never absent since
    /// (overwrites do not count) MUST be returned; a key created since, deleted since (a ghost) or re-created since MAY be.
    pub fn pages(
        &self,
        prefix: Prefix,
        start: u32,
        after: Option<Key>,
        start_keys: &[(Key, u32)],
        page: usize,
    ) -> Vec<Reply> {
        let past = |k: &Key| after.is_none_or(|a| *k > a);
        let was = |k: &Key| start_keys.iter().find(|(s, _)| s == k).map(|(_, e)| *e);
        let mut must = BTreeSet::new();
        let mut may = BTreeSet::new();
        for (k, (_, born)) in self
            .objs
            .iter()
            .filter(|(k, _)| prefix.covers(k) && past(k))
        {
            if *born < start {
                must.insert(*k)
            } else {
                may.insert(*k)
            };
        }
        for (k, _) in start_keys
            .iter()
            .filter(|(k, _)| past(k) && !self.objs.contains_key(k))
        {
            may.insert(*k);
        }
        let may: Vec<Key> = may.into_iter().collect();
        assert!(
            may.len() <= 8,
            "a LIST overlapped too many writes for the model's bound"
        );
        // A key rewritten since the LIST began shows the version it had then or the one it has now (each key's metadata is read at some
        // moment while the LIST runs).
        let current = |k: &Key| self.objs.get(k).map(|(o, _)| o.etag);
        let mut rewritten: Vec<Key> = must
            .iter()
            .chain(may.iter())
            .filter(|k| was(k).is_some() && current(k).is_some_and(|c| Some(c) != was(k)))
            .copied()
            .collect();
        rewritten.sort();
        rewritten.dedup();
        assert!(
            rewritten.len() <= 4,
            "a LIST overlapped too many rewrites for the model's bound"
        );
        let mut out: Vec<Reply> = Vec::new();
        for mask in 0u32..(1 << may.len()) {
            let mut all = must.clone();
            all.extend(
                may.iter()
                    .enumerate()
                    .filter(|(i, _)| mask >> i & 1 == 1)
                    .map(|(_, k)| *k),
            );
            for old in 0u32..(1 << rewritten.len()) {
                let keys: Vec<Key> = all.iter().copied().take(page).collect();
                let etags: Vec<u32> = keys
                    .iter()
                    .map(|k| match rewritten.iter().position(|r| r == k) {
                        Some(i) if old >> i & 1 == 1 => was(k).unwrap_or(0),
                        _ => current(k).or_else(|| was(k)).unwrap_or(0),
                    })
                    .collect();
                let next = (all.len() > page).then(|| ListToken {
                    start,
                    after: *keys.last().expect("a page is not empty"),
                    start_keys: start_keys.to_vec(),
                });
                let reply = Reply::Listed { keys, etags, next };
                if !out.contains(&reply) {
                    out.push(reply);
                }
            }
        }
        out
    }

    /// A page of a LIST whose first page (if any) lands in the same step as it is asked: nothing overlaps its start.
    fn list_outcomes(
        &self,
        prefix: Prefix,
        token: Option<&ListToken>,
        page: usize,
    ) -> Vec<(Store, Reply)> {
        match token {
            Some(t) => self
                .pages(prefix, t.start, Some(t.after), &t.start_keys, page)
                .into_iter()
                .map(|r| (self.clone(), r))
                .collect(),
            None => {
                let (s, open) = self.open_list(prefix);
                s.pages(prefix, open.start, None, &open.keys, page)
                    .into_iter()
                    .map(|r| (s.clone(), r))
                    .collect()
            }
        }
    }
}

/// A LIST call between its first page's issue and its answer.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Open {
    pub start: u32,
    pub keys: Vec<(Key, u32)>,
}

impl Key {
    /// The key as a trace prints it.
    pub fn short(&self) -> String {
        let n = match self.class {
            Class::Chunk => "pack",
            Class::Claim => "claim",
            Class::Def => "def",
            Class::Manifest => "manifest",
            Class::Marker => "marker",
            Class::Snapshot => "snapshot",
            Class::Head => "head",
            Class::Pack => "p",
            Class::Tomb => "tomb",
            Class::IncTomb => "inc-tomb",
            Class::Rec => "pass-record",
            Class::Epoch => "copy.epoch",
            Class::Clock => "clock",
            Class::Base => "base",
            Class::Ix => "ix",
        };
        match self.class {
            Class::Epoch | Class::Clock => n.to_string(),
            Class::Chunk
            | Class::Manifest
            | Class::Snapshot
            | Class::Def
            | Class::Head
            | Class::Pack
            | Class::Tomb
            | Class::IncTomb
            | Class::Base
            | Class::Ix => format!("{n}/{}", self.a),
            Class::Rec => format!("{n}/c{}.b{}.#{}", self.a, self.b, self.c),
            Class::Claim => format!("{n}/p{}@t{}", self.a, self.b),
            Class::Marker => format!("{n}/p{}.v{}@g{}", self.a, self.b, self.c),
        }
    }
}

fn packs_short(p: PackSet) -> String {
    let v: Vec<String> = (0..16u8)
        .filter(|i| p >> i & 1 == 1)
        .map(|i| format!("P{i}"))
        .collect();
    format!("{{{}}}", v.join(","))
}

impl Body {
    pub fn short(&self) -> String {
        match self {
            Body::Pack => "pack".into(),
            Body::Claim => "claim".into(),
            Body::Marker => "marker".into(),
            Body::Def => "def".into(),
            Body::Manifest { packs, fence } => format!("manifest{}@g{fence}", packs_short(*packs)),
            Body::Snapshot { packs } => format!("snapshot{}", packs_short(*packs)),
            Body::Head {
                packs,
                inc,
                tok,
                published,
                creating,
            } => {
                format!(
                    "head{}@i{inc}.t{}.p{published}{}",
                    packs_short(*packs),
                    if *tok == PURGING {
                        "MAX".to_string()
                    } else {
                        tok.to_string()
                    },
                    if *creating { " creating" } else { "" }
                )
            }
            Body::Tomb => "tomb".into(),
            Body::IncTomb => "inc-tomb".into(),
            Body::Rec => "record".into(),
            Body::Epoch(t) => format!("epoch#{t}"),
            Body::BaseClaim(t) => format!("base-claim#{t}"),
            Body::Clock(t) => format!("clock@{t}"),
            Body::Base { vol, inc, seq } => format!("base(src v{vol}@i{inc}#{seq})"),
            Body::IxBase => "ix(base)".into(),
            Body::IxTag { vol, seq } => format!("ix(tag -> v{vol}#{seq})"),
            Body::LegacyHead => "legacy-head".into(),
        }
    }
}

impl Op {
    /// The call as a trace prints it.
    pub fn short(&self) -> String {
        match self {
            Op::Put { key, body, cond } => format!(
                "PUT {} {}{}",
                key.short(),
                body.short(),
                match cond {
                    Cond::Overwrite => String::new(),
                    Cond::Create => " (create-only)".into(),
                    Cond::IfMatch(e) => format!(" (if-match v{e})"),
                }
            ),
            Op::Get { key } => format!("GET {}", key.short()),
            Op::Delete { key } => format!("DELETE {}", key.short()),
            Op::DeleteIfMatch { key, etag } => format!("DELETE {} (if-match v{etag})", key.short()),
            Op::MpuStart { key, .. } => format!("MPU-START {}", key.short()),
            Op::MpuComplete { id } => format!("MPU-COMPLETE #{id}"),
            Op::ListPage { prefix, token } => {
                let p = if prefix.wide {
                    (if prefix.class == Class::Snapshot {
                        "s/"
                    } else {
                        "chunks/"
                    })
                    .to_string()
                } else {
                    Key {
                        class: prefix.class,
                        a: prefix.a.unwrap_or(0),
                        b: 0,
                        c: 0,
                    }
                    .short()
                };
                let p = if prefix.a.is_some() || prefix.wide {
                    p
                } else {
                    p.split('/').next().unwrap_or("").to_string() + "/"
                };
                format!(
                    "LIST {p}{}",
                    if token.is_some() { " (next page)" } else { "" }
                )
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn one(s: &Store, op: Op) -> (Store, Reply) {
        let mut o = s.outcomes(&op, 10);
        assert_eq!(o.len(), 1);
        o.pop().expect("one outcome")
    }
    fn put(key: Key, body: Body, cond: Cond) -> Op {
        Op::Put { key, body, cond }
    }

    #[test]
    fn create_only_and_if_match_are_one_atomic_test_and_write() {
        let s = Store::default();
        let (s, r) = one(&s, put(Key::chunk(0), Body::Pack, Cond::Create));
        let Reply::PutOk { etag } = r else {
            panic!("{r:?}")
        };
        let (s, r) = one(&s, put(Key::chunk(0), Body::Pack, Cond::Create));
        assert_eq!(r, Reply::Refused);
        let (s, r) = one(
            &s,
            put(Key::chunk(0), Body::Claim, Cond::IfMatch(etag + 99)),
        );
        assert_eq!(r, Reply::Refused);
        let (s, r) = one(&s, put(Key::chunk(0), Body::Claim, Cond::IfMatch(etag)));
        assert!(
            matches!(r, Reply::PutOk { etag: e } if e != etag),
            "a new version has a new etag"
        );
        assert_eq!(s.get(&Key::chunk(0)).map(|o| &o.body), Some(&Body::Claim));
        let (_, r) = one(
            &Store::default(),
            put(Key::chunk(1), Body::Pack, Cond::IfMatch(1)),
        );
        assert_eq!(r, Reply::Refused, "If-Match on an absent key is refused");
    }

    #[test]
    fn a_list_is_not_atomic_a_stable_key_is_in_it_a_key_written_during_it_may_be() {
        let s = Store::with([(Key::manifest(1), Body::Def), (Key::manifest(3), Body::Def)]);
        let first = s.outcomes(
            &Op::ListPage {
                prefix: Prefix::class(Class::Manifest),
                token: None,
            },
            1,
        );
        assert_eq!(first.len(), 1);
        let Reply::Listed {
            keys,
            next: Some(tok),
            ..
        } = &first[0].1
        else {
            panic!()
        };
        assert_eq!(keys, &vec![Key::manifest(1)]);
        let s = first[0].0.clone();
        // Between the pages: manifest 2 appears behind nothing (past the cursor) and manifest 3 is rewritten.
        let (s, _) = one(&s, put(Key::manifest(2), Body::Def, Cond::Create));
        let (s, _) = one(&s, put(Key::manifest(3), Body::Pack, Cond::Overwrite));
        let page = s.outcomes(
            &Op::ListPage {
                prefix: Prefix::class(Class::Manifest),
                token: Some(tok.clone()),
            },
            10,
        );
        let answers: Vec<_> = page.iter().map(|(_, r)| r.clone()).collect();
        for key_sets in [
            vec![Key::manifest(2), Key::manifest(3)],
            vec![Key::manifest(3)],
        ] {
            assert!(
                answers
                    .iter()
                    .any(|a| matches!(a, Reply::Listed { keys, .. } if *keys == key_sets)),
                "{key_sets:?} in {answers:?}"
            );
        }
        assert!(
            answers.iter().all(
                |a| matches!(a, Reply::Listed { keys, .. } if !keys.contains(&Key::manifest(1)))
            ),
            "behind the cursor"
        );
    }

    #[test]
    fn a_key_present_for_the_whole_list_is_in_every_answer_and_a_deleted_one_may_be() {
        let s = Store::with([
            (Key::manifest(1), Body::Def),
            (Key::manifest(2), Body::Def),
            (Key::manifest(5), Body::Def),
        ]);
        let first = s.outcomes(
            &Op::ListPage {
                prefix: Prefix::class(Class::Manifest),
                token: None,
            },
            1,
        );
        let Reply::Listed {
            next: Some(tok), ..
        } = &first[0].1
        else {
            panic!()
        };
        let s = first[0].0.clone();
        let (s, _) = one(
            &s,
            Op::Delete {
                key: Key::manifest(2),
            },
        );
        let page = s.outcomes(
            &Op::ListPage {
                prefix: Prefix::class(Class::Manifest),
                token: Some(tok.clone()),
            },
            10,
        );
        assert!(page.iter().all(
            |(_, r)| matches!(r, Reply::Listed { keys, .. } if keys.contains(&Key::manifest(5)))
        ));
        assert!(
            page.iter().any(
                |(_, r)| matches!(r, Reply::Listed { keys, .. } if keys.contains(&Key::manifest(2)))
            ),
            "a ghost may be listed"
        );
        assert!(page.iter().any(
            |(_, r)| matches!(r, Reply::Listed { keys, .. } if !keys.contains(&Key::manifest(2)))
        ));
    }

    #[test]
    fn an_overwritten_key_is_present_throughout_and_never_omitted() {
        let s = Store::with([(Key::manifest(1), Body::Def)]);
        let first = s.outcomes(
            &Op::ListPage {
                prefix: Prefix::class(Class::Manifest),
                token: None,
            },
            1,
        );
        let s = first[0].0.clone();
        let (open_store, open) = s.open_list(Prefix::class(Class::Manifest));
        let (s, _) = one(
            &open_store,
            put(Key::manifest(1), Body::Pack, Cond::Overwrite),
        );
        let pages = s.pages(
            Prefix::class(Class::Manifest),
            open.start,
            None,
            &open.keys,
            10,
        );
        assert!(pages.iter().all(|r| matches!(r, Reply::Listed { keys, next: None, .. } if *keys == vec![Key::manifest(1)])), "a rewrite keeps the key in the listing");
        assert_eq!(
            pages.len(),
            2,
            "it shows the version it had when the LIST began or the one it has now"
        );
        // Deleted and created again, it may be omitted.
        let (s, _) = one(
            &s,
            Op::Delete {
                key: Key::manifest(1),
            },
        );
        let (s, _) = one(&s, put(Key::manifest(1), Body::Def, Cond::Create));
        let pages = s.pages(
            Prefix::class(Class::Manifest),
            open.start,
            None,
            &open.keys,
            10,
        );
        assert_eq!(
            pages.len(),
            3,
            "omitted, listed at its new version, or listed at the version it had when the LIST began"
        );
    }

    #[test]
    fn a_multipart_object_appears_only_at_its_completion() {
        let s = Store::default();
        let (s, r) = one(
            &s,
            Op::MpuStart {
                key: Key::chunk(7),
                body: Body::Pack,
            },
        );
        let Reply::Mpu(id) = r else { panic!() };
        assert!(s.get(&Key::chunk(7)).is_none());
        let (s, r) = one(&s, Op::MpuComplete { id });
        assert!(matches!(r, Reply::PutOk { .. }));
        assert!(s.get(&Key::chunk(7)).is_some());
        let (_, r) = one(&s, Op::MpuComplete { id });
        assert_eq!(r, Reply::Refused);
    }
}
