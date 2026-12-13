//! The layout v5.1 world (`DESIGN-v5.1.txt` s1-s9): heads `h/`, packs `p/`, snapshots, tombs and incarnation tombs under `s/`, pass records, and the
//! processes that race the collector. The collector is `glidefs_kernels::gc_pass::Gc`: this file only turns a store reply into an `Obs` and a
//! `Next` into one store call; it holds no set and decides nothing. Fork and cut decide with `copy_verdict`.
//!
//! The model's keys are small integers; [`real`] and [`model`] map them to the layout's key text (`key_grammar::build` and `parse`), which is
//! what the kernel reads. Volume `v` is the byte `b'0' + v` with incarnation `v` (one incarnation per volume), snapshot `n/s` is the cut of volume `n` whose
//! W-cut published slot `s` (`head_kernel::cut_slot`), pack `p` is slot `p + 1` of volume 1's token 1.
//!
//! Abstractions (each over-approximates the production schedules, never under):
//! * a bulk DELETE of up to 1000 keys is one DELETE per key, in the kernel's order, each its own step (`Op::Delete`);
//! * a process reads and writes through single-key calls and one LIST page per step, as in `gc.rs`;
//! * a writer drops packs through a head CAS (`published + 1`); the Add path is the `Adder`: one pack at slot `published + 1`, a head CAS naming it,
//!   and after a refusal `manifest_publish::restage_plan` decides whether to upload it again (`may_name` itself is not modelled).
use crate::correspondence::Site;
use crate::harness::{Actor, Bounds, GcModel, Move, Reacted, World};
use crate::recorder::Note;
use crate::store::{Body, Cond, Key, ListToken, Op, PURGING, PackSet, Prefix, Reply, Store};
use glidefs_kernels::copy_verdict::{
    self as cv, CutCommit, CutHead, Head as CvHead, Phase, SObs, SourceRead, Verdict, Via,
};
use glidefs_kernels::cut_plan as cp;
use glidefs_kernels::gc_liveness::creating_head_reapable;
use glidefs_kernels::gc_pass::{self as gp, Dec, HeadRec, Listed, Next, Obs, PutEnd};
use glidefs_kernels::head_kernel as hk;
use glidefs_kernels::key_grammar::{Fam, KeyArgs, build, parse};
use glidefs_kernels::promote_plan::{self as pt, Kind};
use glidefs_kernels::purge_plan as pp;
use glidefs_kernels::snapshot_delete as sd;

pub const P: &[u8] = b"db/exports/pool";
pub const D: &[u8] = b"db";
const COLLECTOR: &[u8] = b"coll1";

fn vol_name(v: u8) -> [u8; 1] {
    [b'0' + v]
}

fn bit(p: u8) -> PackSet {
    1 << p
}

fn packs_of(p: PackSet) -> Vec<u8> {
    (0..16u8).filter(|i| p >> i & 1 == 1).collect()
}

/// The text of a model key.
pub fn real(k: &Key) -> Vec<u8> {
    use crate::store::Class::*;
    let vol_of = |v: u8| vol_name(v);
    let a = |fam, h: u8, vol: &[u8], inc: u128, tok: u128, seq: u64, cid: u64, x: &[u8]| {
        build(
            P,
            D,
            &KeyArgs {
                fam,
                h: u16::from(h),
                vol,
                inc,
                tok,
                seq,
                cid,
                x,
            },
        )
    };
    match k.class {
        Head => a(Fam::Head, k.a, &vol_of(k.a), 0, 0, 0, 0, b""),
        // Pack `p` is volume 1's, incarnation 1, token 1, slot p + 1.
        Pack => a(Fam::Pack, 1, &vol_of(1), 1, 1, u64::from(k.a) + 1, 0, b""),
        // A snapshot and its tomb are named by the cut's slot: `k.b` is the seq.
        Snapshot => a(
            Fam::Snap,
            k.a,
            &vol_of(k.a),
            u128::from(k.a),
            0,
            u64::from(k.b),
            0,
            b"",
        ),
        Tomb => a(
            Fam::Tomb,
            k.a,
            &vol_of(k.a),
            u128::from(k.a),
            0,
            u64::from(k.b),
            0,
            b"",
        ),
        IncTomb => a(
            Fam::IncTomb,
            k.a,
            &vol_of(k.a),
            u128::from(k.a),
            0,
            0,
            0,
            b"",
        ),
        Rec => a(
            Fam::GcPass,
            0,
            b"",
            u128::from(k.b),
            0,
            u64::from(k.c),
            0,
            COLLECTOR,
        ),
        // `P/store.pair`.
        Def => a(Fam::StorePair, 0, b"", 0, 0, 0, 0, b""),
        other => panic!("{other:?} is not a v5.1 key"),
    }
}

/// The model key of a text the kernel names.
pub fn model(text: &[u8]) -> Option<Key> {
    let r = parse(P, D, text);
    let vol = |r: &glidefs_kernels::key_grammar::Parsed| {
        text.get(r.vol.a..r.vol.b)
            .and_then(|v| v.first())
            .map(|b| b - b'0')
    };
    Some(match r.fam {
        Fam::Head => Key::head(vol(&r)?),
        Fam::Pack => Key::pack(u8::try_from(r.seq).ok()?.checked_sub(1)?),
        Fam::Snap => Key::snapshot_at(vol(&r)?, u8::try_from(r.seq).ok()?),
        Fam::Tomb => Key::tomb_at(vol(&r)?, u8::try_from(r.seq).ok()?),
        Fam::IncTomb => Key::inc_tomb(vol(&r)?),
        Fam::GcPass => Key::rec(1, u8::try_from(r.inc).ok()?, u8::try_from(r.seq).ok()?),
        Fam::StorePair => Key::def(0),
        _ => return None,
    })
}

fn prefix_of(text: &[u8]) -> Prefix {
    let mut p = P.to_vec();
    p.push(b'/');
    let rest = text
        .strip_prefix(p.as_slice())
        .expect("a prefix under the pool");
    match rest {
        b"p/" => Prefix::class(crate::store::Class::Pack),
        b"m/" => Prefix::class(crate::store::Class::Chunk),
        b"h/" => Prefix::class(crate::store::Class::Head),
        b"s/" => Prefix::snaps(),
        b"manifests/" => Prefix::class(crate::store::Class::Manifest),
        b"gc.pass/" => Prefix::class(crate::store::Class::Rec),
        b"gc.pass/coll1/" => Prefix::of(crate::store::Class::Rec, 1),
        other => panic!("the model has no prefix {}", String::from_utf8_lossy(other)),
    }
}

fn names_of(packs: PackSet) -> Vec<Vec<u8>> {
    packs_of(packs)
        .into_iter()
        .map(|p| real(&Key::pack(p)))
        .collect()
}

// ---------------------------------------------------------------------------------------------------------------------------------
// Collector: the kernel, driven
// ---------------------------------------------------------------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Collector {
    gc: gp::Gc,
    boot: u128,
    next: Option<Next>,
    /// The store's token of the LIST in flight (the kernel's continuation is an opaque marker).
    tok: Option<ListToken>,
    /// A bulk delete in progress: the keys not yet sent, the one in flight, the keys that failed.
    del: Option<(Vec<Vec<u8>>, usize, Vec<Vec<u8>>)>,
    pub verdict: Option<String>,
    pub deleted: Vec<Vec<u8>>,
    pool_drained: bool,
    /// Test-only: a second pass of the same process (restart keeps the record of the first).
    quarantine: Vec<Vec<u8>>,
}

impl Collector {
    pub fn new(boot: u8) -> Role {
        Role::Collector(Collector::fresh(u128::from(boot), vec![], false))
    }

    pub fn with(boot: u8, quarantine: Vec<Key>, pool_drained: bool) -> Role {
        Role::Collector(Collector::fresh(
            u128::from(boot),
            quarantine.iter().map(real).collect(),
            pool_drained,
        ))
    }

    fn fresh(boot: u128, quarantine: Vec<Vec<u8>>, pool_drained: bool) -> Collector {
        let mut gc = gp::Gc::new_one_pass(P, D, COLLECTOR, boot);
        let next = gp::step(
            &mut gc,
            Obs::Start {
                quarantine: quarantine.clone(),
                pool_drained,
                buckets: 4,
            },
        );
        Collector {
            gc,
            boot,
            next: Some(next),
            tok: None,
            del: None,
            verdict: None,
            deleted: vec![],
            pool_drained,
            quarantine,
        }
    }

    fn finish(&self, n: &Next) -> Option<String> {
        match n {
            Next::Done { report } => Some(format!("done {report:?}")),
            Next::NoVerdict { reason } => Some(format!("no verdict {reason:?}")),
            _ => None,
        }
    }

    fn feed(&self, obs: Obs) -> Collector {
        let mut c = self.clone();
        let n = gp::step(&mut c.gc, obs);
        c.verdict = self.finish(&n);
        c.next = if c.verdict.is_some() { None } else { Some(n) };
        c.tok = None;
        c
    }

    fn moves(&self) -> Vec<Move<Collector>> {
        if let Some((keys, i, _)) = &self.del {
            let k = model(&keys[*i]).expect("a delete names a model key");
            return vec![Move::call(
                Site::V51Delete,
                Op::Delete { key: k },
                self.clone(),
            )];
        }
        let Some(n) = &self.next else { return vec![] };
        match n {
            Next::PutCreate { key } => {
                let k = model(key).expect("a record key");
                vec![Move::call(
                    Site::V51RecordPut,
                    Op::Put {
                        key: k,
                        body: Body::Rec,
                        cond: Cond::Create,
                    },
                    self.clone(),
                )]
            }
            Next::List {
                prefix,
                continuation,
            } => {
                let token = if continuation.is_some() {
                    self.tok.clone()
                } else {
                    None
                };
                vec![Move::call(
                    Site::V51List,
                    Op::ListPage {
                        prefix: prefix_of(prefix),
                        token,
                    },
                    self.clone(),
                )]
            }
            Next::Get { key } | Next::Head { key } => {
                let k = model(key).expect("a key the model holds");
                vec![Move::call(Site::V51Get, Op::Get { key: k }, self.clone())]
            }
            Next::Delete { keys, .. } => {
                let mut c = self.clone();
                c.del = Some((keys.clone(), 0, vec![]));
                vec![Move::local(
                    Site::V51Delete,
                    format!("delete {} keys", keys.len()),
                    c,
                )]
            }
            Next::PairCheck => unreachable!("the model runs an S3 pool"),
            Next::Done { .. } | Next::NoVerdict { .. } => vec![],
        }
    }

    fn dec_of(key: &Key, body: &Body) -> Dec {
        match body {
            Body::Head {
                packs,
                inc,
                tok,
                published,
                ..
            } => Dec::Head {
                rec: HeadRec {
                    inc: u128::from(*inc),
                    tok: u128::from(*tok),
                    published: u64::from(*published),
                },
                names: names_of(*packs),
                spill: None,
            },
            Body::Snapshot { packs } => Dec::Snap {
                names: names_of(*packs),
            },
            Body::Rec => Dec::Record,
            Body::Manifest { packs, .. } => Dec::Base {
                names: names_of(*packs),
            },
            _ => {
                let _ = key;
                Dec::Undecodable
            }
        }
    }

    fn on_reply(&self, op: &Op, reply: &Reply) -> Collector {
        if let Some((keys, i, failed)) = &self.del {
            let mut c = self.clone();
            c.deleted.push(keys[*i].clone());
            return c.after_delete(keys.clone(), *i, failed.clone());
        }
        match (op, reply) {
            (Op::Put { key, .. }, Reply::PutOk { .. }) => self.feed(Obs::Put {
                key: real(key),
                end: PutEnd::Applied,
            }),
            (Op::Put { key, .. }, _) => self.feed(Obs::Put {
                key: real(key),
                end: PutEnd::Exists,
            }),
            (Op::Get { key }, Reply::Got { body, .. }) => self.feed(Obs::Got {
                key: real(key),
                dec: Collector::dec_of(key, body),
            }),
            (Op::Get { key }, Reply::NotFound) => self.feed(Obs::NotFound { key: real(key) }),
            (Op::ListPage { .. }, Reply::Listed { keys, next, .. }) => {
                let Some(Next::List { prefix, .. }) = &self.next else {
                    unreachable!("a LIST page answers a LIST")
                };
                let mut c = self.feed(Obs::Page {
                    prefix: prefix.clone(),
                    keys: keys.iter().map(|k| Listed { key: real(k) }).collect(),
                    next: next.as_ref().map(|_| vec![1u8]),
                });
                c.tok = next.clone();
                c
            }
            (op, reply) => panic!("a reply the collector does not expect: {op:?} {reply:?}"),
        }
    }

    fn after_delete(mut self, keys: Vec<Vec<u8>>, i: usize, failed: Vec<Vec<u8>>) -> Collector {
        if i + 1 < keys.len() {
            self.del = Some((keys, i + 1, failed));
            self
        } else {
            self.del = None;
            self.feed(Obs::Deleted { failed })
        }
    }

    fn on_ambiguous(&self, op: &Op) -> Collector {
        if let Some((keys, i, failed)) = &self.del {
            let mut failed = failed.clone();
            failed.push(keys[*i].clone());
            return self.clone().after_delete(keys.clone(), *i, failed);
        }
        match op {
            Op::Put { key, .. } => self.feed(Obs::Put {
                key: real(key),
                end: PutEnd::Ambiguous,
            }),
            Op::Get { key } => self.feed(Obs::GetErr { key: real(key) }),
            Op::ListPage { .. } => {
                let Some(Next::List { prefix, .. }) = &self.next else {
                    unreachable!("an ambiguous LIST")
                };
                self.feed(Obs::ListErr {
                    prefix: prefix.clone(),
                })
            }
            other => panic!("an ambiguous {other:?}"),
        }
    }

    fn restart(&self) -> Collector {
        Collector::fresh(self.boot + 1, self.quarantine.clone(), self.pool_drained)
    }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// Writer: a commit that drops packs
// ---------------------------------------------------------------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Wpc {
    Get,
    Put { etag: u32, body: Body },
    Done,
}

/// The guest overwrote the blocks of `drop` and flushed: a commit of `vol`'s head that no longer names them.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Writer {
    after: Option<usize>,
    vol: u8,
    drop: PackSet,
    pc: Wpc,
}

impl Writer {
    pub fn new(vol: u8, drop: PackSet) -> Role {
        Role::Writer(Writer {
            after: None,
            vol,
            drop,
            pc: Wpc::Get,
        })
    }
    fn moves(&self) -> Vec<Move<Writer>> {
        match &self.pc {
            Wpc::Get => vec![Move::call(
                Site::V51WriterGet,
                Op::Get {
                    key: Key::head(self.vol),
                },
                self.clone(),
            )],
            Wpc::Put { etag, body } => {
                vec![Move::call(
                    Site::V51WriterCommit,
                    Op::Put {
                        key: Key::head(self.vol),
                        body: body.clone(),
                        cond: Cond::IfMatch(*etag),
                    },
                    self.clone(),
                )]
            }
            Wpc::Done => vec![],
        }
    }
    fn on_reply(&self, reply: &Reply) -> Reacted<Writer> {
        let done = |note| Reacted {
            to: Writer {
                pc: Wpc::Done,
                ..self.clone()
            },
            note,
        };
        match (&self.pc, reply) {
            (
                Wpc::Get,
                Reply::Got {
                    etag,
                    body:
                        Body::Head {
                            packs,
                            inc,
                            tok,
                            published,
                            creating,
                        },
                },
            ) => {
                if *tok == PURGING || *creating {
                    return done(None);
                }
                let target = packs & !self.drop;
                if target == *packs {
                    return done(None);
                }
                let body = Body::Head {
                    packs: target,
                    inc: *inc,
                    tok: *tok,
                    published: published + 1,
                    creating: false,
                };
                Reacted::from(Writer {
                    pc: Wpc::Put { etag: *etag, body },
                    ..self.clone()
                })
            }
            (Wpc::Get, _) => done(None),
            (Wpc::Put { .. }, Reply::PutOk { .. }) => done(Some(Note::Dropped {
                vol: self.vol,
                packs: self.drop,
            })),
            // Refused: the head moved; read it again.
            (Wpc::Put { .. }, _) => Reacted::from(Writer {
                pc: Wpc::Get,
                ..self.clone()
            }),
            (Wpc::Done, _) => Reacted::from(self.clone()),
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// Adder: a commit that names a new pack, and the re-stage after a lost slot (`manifest_publish::restage_plan`)
// ---------------------------------------------------------------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Apc {
    Get,
    PackPut { etag: u32, pack: u8, body: Body },
    Commit { etag: u32, body: Body },
    Done,
}

/// The guest wrote a block and flushed: the writer uploads a pack at the slot after the head's `published` and commits a head naming it. When the
/// commit is refused (another commit moved the head) it reads the head again and asks the production kernel which of its blocks to upload again:
/// `restage_plan` over the packs the stored head names and its one block, whose key is the pack it uploaded. Named by the stored head: done. Not
/// named: upload again at the new slot. (The pack key digest is the model's pack index: injective, as `LocalBlock::key` requires.)
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Adder {
    after: Option<usize>,
    vol: u8,
    /// The pack the writer's block was last uploaded in, unnamed so far.
    staged: Option<u8>,
    pc: Apc,
}

impl Adder {
    pub fn new(vol: u8) -> Role {
        Role::Adder(Adder {
            after: None,
            vol,
            staged: None,
            pc: Apc::Get,
        })
    }
    fn moves(&self) -> Vec<Move<Adder>> {
        match &self.pc {
            Apc::Get => vec![Move::call(
                Site::V51AdderGet,
                Op::Get {
                    key: Key::head(self.vol),
                },
                self.clone(),
            )],
            Apc::PackPut { pack, .. } => vec![Move::call(
                Site::V51AdderPackPut,
                Op::Put {
                    key: Key::pack(*pack),
                    body: Body::Pack,
                    cond: Cond::Create,
                },
                self.clone(),
            )],
            Apc::Commit { etag, body } => {
                vec![Move::call(
                    Site::V51AdderCommit,
                    Op::Put {
                        key: Key::head(self.vol),
                        body: body.clone(),
                        cond: Cond::IfMatch(*etag),
                    },
                    self.clone(),
                )]
            }
            Apc::Done => vec![],
        }
    }
    fn on_reply(&self, reply: &Reply) -> Reacted<Adder> {
        use glidefs_kernels::manifest_publish::{BlockState, LocalBlock, restage_plan};
        let done = |note| Reacted {
            to: Adder {
                pc: Apc::Done,
                ..self.clone()
            },
            note,
        };
        match (&self.pc, reply) {
            (
                Apc::Get,
                Reply::Got {
                    etag,
                    body:
                        Body::Head {
                            packs,
                            inc,
                            tok,
                            published,
                            creating,
                        },
                },
            ) => {
                if *tok == PURGING || *creating || *published >= 15 {
                    return done(None);
                }
                if let Some(m) = self.staged {
                    let stored: Vec<u128> = packs_of(*packs).into_iter().map(u128::from).collect();
                    let local = [LocalBlock {
                        block: 0,
                        state: BlockState::Syncing,
                        key: Some(u128::from(m)),
                    }];
                    if restage_plan(&stored, &local).is_empty() {
                        return done(None);
                    }
                }
                // The slot after `published` is pack `published` (`real`: pack `p` is slot `p + 1`).
                let pack = *published;
                let body = Body::Head {
                    packs: packs | bit(pack),
                    inc: *inc,
                    tok: *tok,
                    published: published + 1,
                    creating: false,
                };
                Reacted::from(Adder {
                    staged: Some(pack),
                    pc: Apc::PackPut {
                        etag: *etag,
                        pack,
                        body,
                    },
                    ..self.clone()
                })
            }
            (Apc::Get, _) => done(None),
            // `Refused`: the key exists, one byte string (`pack_put::after_exists`): stored.
            (Apc::PackPut { etag, body, .. }, Reply::PutOk { .. } | Reply::Refused) => {
                Reacted::from(Adder {
                    pc: Apc::Commit {
                        etag: *etag,
                        body: body.clone(),
                    },
                    ..self.clone()
                })
            }
            (Apc::PackPut { .. }, _) => done(None),
            (Apc::Commit { body, .. }, Reply::PutOk { .. }) => {
                let packs = match body {
                    Body::Head { packs, .. } => *packs,
                    _ => 0,
                };
                done(Some(Note::Acked {
                    vol: self.vol,
                    packs: self.staged.map_or(0, bit) & packs,
                }))
            }
            // Refused: the head moved; read it again.
            (Apc::Commit { .. }, _) => Reacted::from(Adder {
                pc: Apc::Get,
                ..self.clone()
            }),
            (Apc::Done, _) => Reacted::from(self.clone()),
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// Cutter: W-cut, the snapshot PUT, the recheck (`copy_verdict::cut_recheck`)
// ---------------------------------------------------------------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Cpc {
    Get,
    Cut { etag: u32, body: Body },
    Put,
    Recheck,
    Tomb,
    Done,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Cutter {
    after: Option<usize>,
    vol: u8,
    pc: Cpc,
    /// What the cut commit published: `(inc, published, packs)`.
    commit: Option<(u8, u8, PackSet)>,
    /// `cut_plan`'s state: it decides the order of the cut's writes (the W-cut, then the snapshot PUT) and names the slot; the model issues what it asks for.
    plan: cp::Cut,
    /// The local WAL counter of the node that cuts (`wal_cutpoint`): it orders this node's writes and names nothing in the store. A relocated
    /// volume's counter restarts, so a cut on the new holder's node may read below every earlier slot.
    wal: u8,
    ok: bool,
}

impl Cutter {
    pub fn new(vol: u8) -> Role {
        Role::Cutter(Cutter::fresh(vol))
    }
    /// A cut whose node's WAL counter reads `wal`.
    pub fn on_wal(vol: u8, wal: u8) -> Role {
        Role::Cutter(Cutter {
            wal,
            ..Cutter::fresh(vol)
        })
    }
    fn fresh(vol: u8) -> Cutter {
        Cutter {
            after: None,
            vol,
            pc: Cpc::Get,
            commit: None,
            plan: cp::start(cp::Req { owned: false }).0,
            wal: 1,
            ok: false,
        }
    }
    /// The snapshot's seq: the slot `cut_plan` took from the W-cut's published (`head_kernel::cut_slot`) and the WAL counter.
    fn seq(&self) -> u8 {
        u8::try_from(self.plan.slot).expect("a model seq")
    }
    fn at(&self, pc: Cpc) -> Cutter {
        Cutter { pc, ..self.clone() }
    }
    fn moves(&self) -> Vec<Move<Cutter>> {
        match &self.pc {
            Cpc::Get | Cpc::Recheck => vec![Move::call(
                Site::V51CutHead,
                Op::Get {
                    key: Key::head(self.vol),
                },
                self.clone(),
            )],
            Cpc::Cut { etag, body } => vec![Move::call(
                Site::V51CutCommit,
                Op::Put {
                    key: Key::head(self.vol),
                    body: body.clone(),
                    cond: Cond::IfMatch(*etag),
                },
                self.clone(),
            )],
            Cpc::Put => {
                let packs = self.commit.map_or(0, |c| c.2);
                vec![Move::call(
                    Site::V51CutSnapshotPut,
                    Op::Put {
                        key: Key::snapshot_at(self.vol, self.seq()),
                        body: Body::Snapshot { packs },
                        cond: Cond::Create,
                    },
                    self.clone(),
                )]
            }
            Cpc::Tomb => vec![Move::call(
                Site::V51CutTomb,
                Op::Put {
                    key: Key::tomb_at(self.vol, self.seq()),
                    body: Body::Tomb,
                    cond: Cond::Create,
                },
                self.clone(),
            )],
            Cpc::Done => vec![],
        }
    }
    /// The flush lock is taken for the whole cut, from its read of the head to its recheck (`flush.rs`): two cuts of a volume never interleave.
    fn holds_lock(&self) -> Option<u8> {
        matches!(
            self.pc,
            Cpc::Cut { .. } | Cpc::Put | Cpc::Recheck | Cpc::Tomb
        )
        .then_some(self.vol)
    }
    fn wants_lock(&self) -> Option<u8> {
        matches!(self.pc, Cpc::Get).then_some(self.vol)
    }
    fn on_reply(&self, reply: &Reply) -> Reacted<Cutter> {
        // The W-cut landed: the cut now owns its slot, and so its seq.
        let to = self.step(reply);
        let note = matches!((&self.pc, reply), (Cpc::Cut { .. }, Reply::PutOk { .. })).then(|| {
            Note::Cut {
                vol: self.vol,
                seq: to.seq(),
            }
        });
        Reacted { to, note }
    }
    fn step(&self, reply: &Reply) -> Cutter {
        match (&self.pc, reply) {
            (
                Cpc::Get,
                Reply::Got {
                    etag,
                    body:
                        Body::Head {
                            packs,
                            inc,
                            tok,
                            published,
                            creating,
                        },
                },
            ) => {
                if *tok == PURGING || *creating {
                    return self.at(Cpc::Done);
                }
                // The flush ends clean (the model's writer commits every block it drops), so `cut_plan` asks for the W-cut: an empty commit when
                // nothing is dirty, so every cut has its own `published` (s7.1).
                let (plan, first) = cp::step(
                    self.plan,
                    cp::Obs::Flushed {
                        wal: u64::from(self.wal),
                    },
                    true,
                );
                assert_eq!(
                    first,
                    cp::Next::Commit,
                    "a cut commits before it puts any object"
                );
                let body = Body::Head {
                    packs: *packs,
                    inc: *inc,
                    tok: *tok,
                    published: published + 1,
                    creating: false,
                };
                Cutter {
                    plan,
                    commit: Some((*inc, published + 1, *packs)),
                    pc: Cpc::Cut { etag: *etag, body },
                    ..self.clone()
                }
            }
            (Cpc::Get, _) => self.at(Cpc::Done),
            (Cpc::Cut { .. }, Reply::PutOk { .. }) => {
                // The head applied the commit: `published` is its slot and the commit set `cut_hw` to it (`head_kernel::thm_every_cut_has_its_own_commit`).
                let (_, published, _) = self.commit.expect("a cut commit");
                let obs = cp::Obs::Committed {
                    published: u64::from(published),
                    cut_hw: u64::from(published),
                };
                let (plan, next) = cp::step(self.plan, obs, true);
                match next {
                    cp::Next::PutSnapshot { .. } => Cutter {
                        plan,
                        ..self.at(Cpc::Put)
                    },
                    _ => Cutter {
                        plan,
                        ..self.at(Cpc::Done)
                    },
                }
            }
            (Cpc::Cut { .. }, _) => Cutter {
                plan: cp::step(self.plan, cp::Obs::Err, true).0,
                ..self.at(Cpc::Done)
            },
            (Cpc::Put, Reply::PutOk { .. }) => {
                let (plan, next) = cp::step(self.plan, cp::Obs::Put, true);
                match next {
                    // The snapshot landed: `cut_plan` asks for the fresh head (`copy_verdict::cut_recheck` decides inside it).
                    cp::Next::Recheck => Cutter {
                        plan,
                        ..self.at(Cpc::Recheck)
                    },
                    _ => Cutter {
                        plan,
                        ..self.at(Cpc::Done)
                    },
                }
            }
            (Cpc::Put, _) => {
                // A refused create-only PUT: `cut_plan` sends it again until its bound, then reports the snapshot not persisted.
                let (plan, next) = cp::step(self.plan, cp::Obs::Err, true);
                match next {
                    cp::Next::PutSnapshot { .. } => Cutter {
                        plan,
                        ..self.at(Cpc::Put)
                    },
                    _ => Cutter {
                        plan,
                        ..self.at(Cpc::Done)
                    },
                }
            }
            (Cpc::Recheck, r) => {
                let (inc0, published0, packs0) = self.commit.expect("a cut commit");
                let head = match r {
                    Reply::Got {
                        body:
                            Body::Head {
                                packs,
                                inc,
                                tok,
                                published,
                                ..
                            },
                        ..
                    } => CutHead::Present {
                        inc: u128::from(*inc),
                        purging: *tok == PURGING,
                        published: u64::from(*published),
                        man: u128::from(*packs),
                        ver: 0,
                    },
                    _ => CutHead::Absent,
                };
                // `copy_verdict::cut_recheck` judges the fresh head against the cut's commit; `cut_plan` acts on it: the index entry (the cut
                // stands) or the tomb (the cut is refused).
                let commit = CutCommit {
                    inc: u128::from(inc0),
                    published: u64::from(published0),
                    man: u128::from(packs0),
                    ver: 0,
                };
                let (plan, next) = cp::step(
                    self.plan,
                    cp::Obs::Rechecked(cv::cut_recheck(commit, head)),
                    true,
                );
                match next {
                    cp::Next::PutIx { .. } => Cutter {
                        plan,
                        ok: true,
                        ..self.at(Cpc::Done)
                    },
                    cp::Next::PutTomb { .. } => Cutter {
                        plan,
                        ..self.at(Cpc::Tomb)
                    },
                    other => {
                        unreachable!("a recheck is answered by an index entry or a tomb: {other:?}")
                    }
                }
            }
            (Cpc::Tomb, _) => self.at(Cpc::Done),
            (Cpc::Done, _) => self.clone(),
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// Forker: a child from a snapshot (s6, `copy_verdict`)
// ---------------------------------------------------------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Rd {
    Snap,
    Tomb,
    Head,
    IncTomb,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Fpc {
    Read(Phase, Rd),
    Put,
    Live { etag: u32 },
    Rollback { etag: u32 },
    Done,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Forker {
    after: Option<usize>,
    /// The snapshot (and its volume) forked from, and the child volume.
    snap: u8,
    /// The snapshot's seq: the id its cut returned (`Role::sees`).
    seq: u8,
    child: u8,
    pc: Fpc,
    ok: bool,
    first_etag: Option<u32>,
    packs: PackSet,
    /// This read of the source, as the replies built it.
    s: SObs,
    tomb: bool,
    put_etag: Option<u32>,
}

impl Forker {
    pub fn new(snap: u8, child: u8) -> Role {
        Role::Forker(Forker {
            after: None,
            snap,
            seq: 0,
            child,
            pc: Fpc::Read(Phase::First, Rd::Snap),
            ok: false,
            first_etag: None,
            packs: 0,
            s: SObs::Absent,
            tomb: false,
            put_etag: None,
        })
    }
    fn at(&self, pc: Fpc) -> Forker {
        Forker { pc, ..self.clone() }
    }
    fn child_head(&self, creating: bool) -> Body {
        Body::Head {
            packs: self.packs,
            inc: self.child,
            tok: 1,
            published: 1,
            creating,
        }
    }
    fn moves(&self) -> Vec<Move<Forker>> {
        let s = self.clone();
        match &self.pc {
            Fpc::Read(_, Rd::Snap) => vec![Move::call(
                Site::V51ForkSnapshotGet,
                Op::Get {
                    key: Key::snapshot_at(self.snap, self.seq),
                },
                s,
            )],
            Fpc::Read(_, Rd::Tomb) => vec![Move::call(
                Site::V51ForkTombGet,
                Op::Get {
                    key: Key::tomb_at(self.snap, self.seq),
                },
                s,
            )],
            Fpc::Read(_, Rd::Head) => vec![Move::call(
                Site::V51ForkHeadGet,
                Op::Get {
                    key: Key::head(self.snap),
                },
                s,
            )],
            Fpc::Read(_, Rd::IncTomb) => vec![Move::call(
                Site::V51ForkHeadGet,
                Op::Get {
                    key: Key::inc_tomb(self.snap),
                },
                s,
            )],
            Fpc::Put => vec![Move::call(
                Site::V51ForkChildPut,
                Op::Put {
                    key: Key::head(self.child),
                    body: self.child_head(true),
                    cond: Cond::Create,
                },
                s,
            )],
            Fpc::Live { etag } => vec![Move::call(
                Site::V51ForkLive,
                Op::Put {
                    key: Key::head(self.child),
                    body: self.child_head(false),
                    cond: Cond::IfMatch(*etag),
                },
                s,
            )],
            Fpc::Rollback { etag } => vec![Move::call(
                Site::V51ForkRollback,
                Op::DeleteIfMatch {
                    key: Key::head(self.child),
                    etag: *etag,
                },
                s,
            )],
            Fpc::Done => vec![],
        }
    }
    fn verdict(&self, phase: Phase, head: CvHead) -> Verdict {
        cv::copy_verdict(
            Via::Snapshot,
            phase,
            SourceRead {
                s_inc: u128::from(self.snap),
                s: self.s,
                tomb: self.tomb,
                head,
            },
        )
    }
    fn on_reply(&self, reply: &Reply) -> Forker {
        match &self.pc {
            Fpc::Read(ph, Rd::Snap) => {
                let (s, packs, etag) = match reply {
                    Reply::Got { etag, body } => {
                        let sameness = if *ph == Phase::Recheck {
                            cv::sameness(
                                self.first_etag
                                    .map(|e| e.to_le_bytes())
                                    .as_ref()
                                    .map(|b| b.as_slice()),
                                Some(&etag.to_le_bytes()),
                            )
                        } else {
                            cv::Sameness::Same
                        };
                        (SObs::Present { sameness }, body.names(), Some(*etag))
                    }
                    _ => (SObs::Absent, 0, None),
                };
                let first_etag = if *ph == Phase::First {
                    etag
                } else {
                    self.first_etag
                };
                Forker {
                    s,
                    first_etag,
                    packs: if *ph == Phase::First {
                        packs
                    } else {
                        self.packs
                    },
                    pc: Fpc::Read(*ph, Rd::Tomb),
                    ..self.clone()
                }
            }
            Fpc::Read(ph, Rd::Tomb) => Forker {
                tomb: matches!(reply, Reply::Got { .. }),
                pc: Fpc::Read(*ph, Rd::Head),
                ..self.clone()
            },
            Fpc::Read(ph, Rd::Head) => match reply {
                Reply::Got {
                    body: Body::Head { inc, tok, .. },
                    ..
                } => {
                    let head = CvHead::Present {
                        inc: u128::from(*inc),
                        purging: *tok == PURGING,
                    };
                    self.decide(*ph, head)
                }
                // No head: the incarnation tomb says whether the volume was purged (D24).
                _ => Forker {
                    pc: Fpc::Read(*ph, Rd::IncTomb),
                    ..self.clone()
                },
            },
            Fpc::Read(ph, Rd::IncTomb) => self.decide(
                *ph,
                CvHead::Absent {
                    inc_tomb: matches!(reply, Reply::Got { .. }),
                },
            ),
            Fpc::Put => match reply {
                Reply::PutOk { etag } => Forker {
                    pc: Fpc::Read(Phase::Recheck, Rd::Snap),
                    put_etag: Some(*etag),
                    ..self.clone()
                },
                _ => self.at(Fpc::Done),
            },
            Fpc::Live { .. } => Forker {
                ok: matches!(reply, Reply::PutOk { .. }),
                ..self.at(Fpc::Done)
            },
            Fpc::Rollback { .. } => self.at(Fpc::Done),
            Fpc::Done => self.clone(),
        }
    }
    fn decide(&self, ph: Phase, head: CvHead) -> Forker {
        match (ph, self.verdict(ph, head)) {
            (Phase::First, Verdict::Commit) => self.at(Fpc::Put),
            (Phase::First, Verdict::Refuse(_)) => self.at(Fpc::Done),
            (Phase::Recheck, Verdict::Commit) => self.at(Fpc::Live {
                etag: self.put_etag.expect("a child head"),
            }),
            (Phase::Recheck, Verdict::Refuse(_)) => self.at(Fpc::Rollback {
                etag: self.put_etag.expect("a child head"),
            }),
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// Purger: the slow purge (s8): claim, incarnation tomb, then the head
// ---------------------------------------------------------------------------------------------------------------------------------

/// The slow purge (s8), driven by `purge_plan::step`: the model performs the request the plan names against the store and feeds the reply
/// back. The model's head has no `cut_hw` or `indexed`, so every head reads as cut (the slow path); the model's store has no `ix/` or `so/`
/// objects, so those requests answer `Ok` at once.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Purger {
    after: Option<usize>,
    vol: u8,
    plan: pp::Plan,
    next: pp::Next,
    /// The etag of the head the plan last saw, and the claim body to PUT.
    etag: u32,
    claim: Option<Body>,
    done: bool,
}

impl Purger {
    pub fn new(vol: u8) -> Role {
        let (plan, next) = pp::start(Self::req(vol));
        Role::Purger(Purger {
            after: None,
            vol,
            plan,
            next,
            etag: 0,
            claim: None,
            done: false,
        })
    }
    /// A crash or a timeout: the plan is lost and restarts at admission, which resumes from the head.
    fn restarted(&self) -> Purger {
        let (plan, next) = pp::start(Self::req(self.vol));
        Purger {
            plan,
            next,
            etag: 0,
            claim: None,
            done: false,
            ..self.clone()
        }
    }
    fn req(vol: u8) -> pp::Req {
        // The purge's token is above every holder's: it is admitted.
        let _ = vol;
        pp::Req {
            inc: 0,
            token: u128::MAX - 1,
        }
    }
    fn moves(&self) -> Vec<Move<Purger>> {
        let s = self.clone();
        match self.next {
            pp::Next::ReadHead => vec![Move::call(
                Site::V51PurgeGet,
                Op::Get {
                    key: Key::head(self.vol),
                },
                s,
            )],
            pp::Next::Claim { .. } => match &self.claim {
                Some(body) => vec![Move::call(
                    Site::V51PurgeClaim,
                    Op::Put {
                        key: Key::head(self.vol),
                        body: body.clone(),
                        cond: Cond::IfMatch(self.etag),
                    },
                    s,
                )],
                None => vec![],
            },
            pp::Next::PutIncTomb { .. } => vec![Move::call(
                Site::V51PurgeIncTomb,
                Op::Put {
                    key: Key::inc_tomb(self.vol),
                    body: Body::IncTomb,
                    cond: Cond::Create,
                },
                s,
            )],
            pp::Next::DeleteHead { .. } => vec![Move::call(
                Site::V51PurgeHead,
                Op::DeleteIfMatch {
                    key: Key::head(self.vol),
                    etag: self.etag,
                },
                s,
            )],
            _ => vec![],
        }
    }
    /// Feed `o` to the plan, then answer `ix/`, `so/` and image requests (the model's store has none) until the plan names a store request.
    fn advance(&self, mut o: pp::Obs, etag: u32, claim: Option<Body>) -> Purger {
        self.advance_from(None, o, etag, claim)
    }
    /// [`Self::advance`], admitting `first` (the head the purge read: `purge_plan::admit_from`) instead of stepping on `o` when it is given.
    fn advance_from(
        &self,
        first: Option<pp::Source>,
        mut o: pp::Obs,
        etag: u32,
        claim: Option<Body>,
    ) -> Purger {
        let (mut plan, mut next) = match first {
            Some(src) => pp::admit_from(self.plan.req, src),
            None => pp::step(self.plan, o),
        };
        loop {
            o = match next {
                pp::Next::DeleteIx { inc } | pp::Next::DeleteIxRange { inc, .. } => {
                    // The incarnation's index entries and owner markers are keys a purge may delete (`key_grammar::purge_allowed_inc`).
                    let a = |fam| KeyArgs {
                        fam,
                        h: 0,
                        vol: b"v",
                        inc,
                        tok: 0,
                        seq: 1,
                        cid: 0,
                        x: b"o",
                    };
                    for fam in [Fam::Ix, Fam::Owner] {
                        let k = build(b"db/exports/p", b"db", &a(fam));
                        assert!(
                            glidefs_kernels::key_grammar::purge_allowed_inc(
                                b"db/exports/p",
                                b"db",
                                &k
                            ),
                            "a purge of an incarnation deletes {fam:?}"
                        );
                    }
                    pp::Obs::Ok
                }
                pp::Next::DeleteSo { .. } => pp::Obs::Ok,
                pp::Next::ReadImage => pp::Obs::Image(None),
                pp::Next::DeleteImageIf { .. } => pp::Obs::Ok,
                _ => break,
            };
            (plan, next) = pp::step(plan, o);
        }
        let done = matches!(
            next,
            pp::Next::Done | pp::Next::AlreadyGone | pp::Next::Stale | pp::Next::Failed
        );
        Purger {
            plan,
            next,
            etag,
            claim,
            done,
            ..self.clone()
        }
    }
    /// The purge read a head it decoded: its plan names the incarnation the head names, and claims the head.
    fn read_head(&self, etag: u32, packs: PackSet, inc: u8, tok: u8, published: u8) -> Purger {
        use pp::Obs;
        // The plan's purge names the incarnation it destroys: the model's purger names the one it reads (the request's `inc` is the head's).
        let mut p = self.clone();
        p.plan.req.inc = u128::from(inc);
        let h = pp::HeadRead {
            inc: u128::from(inc),
            tok: u128::from(tok),
            ver: u64::from(etag),
            cut_hw: u64::from(published).max(1),
            indexed: false,
        };
        let claim = Body::Head {
            packs,
            inc,
            tok: PURGING,
            published,
            creating: false,
        };
        p.advance_from(
            Some(pp::Source::Read(Some(h))),
            Obs::Head(Some(h)),
            etag,
            Some(claim),
        )
    }
    fn on_reply(&self, reply: &Reply) -> Reacted<Purger> {
        use pp::Obs;
        let to = match (self.next, reply) {
            (
                pp::Next::ReadHead,
                Reply::Got {
                    etag,
                    body:
                        Body::Head {
                            packs,
                            inc,
                            tok,
                            published,
                            ..
                        },
                },
            ) => self.read_head(*etag, *packs, *inc, *tok, *published),
            // A head an older release wrote decodes as production decodes it (`head::decode`): the kernel refuses its fmt and the purge ends there (T0.2 b: the
            // head is neither claimed nor deleted). A decoder that accepted it would purge it as any head.
            (
                pp::Next::ReadHead,
                Reply::Got {
                    etag,
                    body: Body::LegacyHead,
                },
            ) => {
                let w = hk::Wire {
                    fmt: hk::FMT - 1,
                    vol: 1,
                    inc: 1,
                    ver: u64::from(*etag),
                    tok: 1,
                    life_tag: 1,
                    def: 0,
                    published: 1,
                    cut_hw: 0,
                    indexed_tag: 0,
                    man_tag: 0,
                    man: 0,
                    holder: 0,
                    class_tag: 0,
                };
                match hk::decode(&w, hk::WIRE_LEN, true) {
                    None => Purger {
                        next: pp::Next::Failed,
                        done: true,
                        ..self.clone()
                    },
                    Some(_) => self.read_head(*etag, 0, 1, 1, 1),
                }
            }
            (pp::Next::ReadHead, _) => self.advance(Obs::Head(None), self.etag, None),
            (pp::Next::Claim { .. }, Reply::PutOk { etag }) => {
                self.advance(Obs::Applied(u64::from(*etag)), *etag, None)
            }
            (pp::Next::Claim { .. }, _) => self.advance(Obs::Moved, self.etag, None),
            (pp::Next::PutIncTomb { .. }, _) => self.advance(Obs::Ok, self.etag, None),
            (pp::Next::DeleteHead { .. }, Reply::CondDeleted(true) | Reply::Deleted) => {
                self.advance(Obs::Ok, self.etag, None)
            }
            (pp::Next::DeleteHead { .. }, _) => self.advance(Obs::Moved, self.etag, None),
            _ => self.clone(),
        };
        let purged =
            matches!(self.next, pp::Next::DeleteHead { .. }) && matches!(to.next, pp::Next::Done);
        Reacted {
            to,
            note: purged.then_some(Note::Purged { vol: self.vol }),
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// Reaper: the collector's delete of a stale `Creating` head (`reap_stale_creating_heads_at`)
// ---------------------------------------------------------------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Rpc {
    Get,
    Delete { etag: u32 },
    Done,
}

/// `reap_stale_creating_heads_at` for one head. The head's age is the scenario's input (`age_ms`): the model has no clock, so a scenario names
/// the age the reaper sees, and the kernel (`creating_head_reapable`) decides. `age_ms >= CREATING_REAP_MS` while the fork is still running is
/// the violated margin ("a fork slower than a lease plus the clock allowance"); a younger age is the honest case.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Reaper {
    after: Option<usize>,
    vol: u8,
    age_ms: u64,
    pc: Rpc,
    /// The delete landed: this reaper removed a head.
    reaped: bool,
}

impl Reaper {
    pub fn new(vol: u8, age_ms: u64) -> Role {
        Role::Reaper(Reaper {
            after: None,
            vol,
            age_ms,
            pc: Rpc::Get,
            reaped: false,
        })
    }
    fn moves(&self) -> Vec<Move<Reaper>> {
        let s = self.clone();
        match &self.pc {
            Rpc::Get => vec![Move::call(
                Site::V51ReapGet,
                Op::Get {
                    key: Key::head(self.vol),
                },
                s,
            )],
            Rpc::Delete { etag } => vec![Move::call(
                Site::V51ReapDelete,
                Op::DeleteIfMatch {
                    key: Key::head(self.vol),
                    etag: *etag,
                },
                s,
            )],
            Rpc::Done => vec![],
        }
    }
    fn on_reply(&self, reply: &Reply) -> Reacted<Reaper> {
        let at = |pc| Reaper { pc, ..self.clone() };
        match (&self.pc, reply) {
            (
                Rpc::Get,
                Reply::Got {
                    etag,
                    body: Body::Head { creating, .. },
                },
            ) if creating_head_reapable(*creating, self.age_ms) => {
                Reacted::from(at(Rpc::Delete { etag: *etag }))
            }
            (Rpc::Get, _) => Reacted::from(at(Rpc::Done)),
            (Rpc::Delete { .. }, Reply::CondDeleted(true)) => Reacted {
                to: Reaper {
                    reaped: true,
                    ..at(Rpc::Done)
                },
                note: Some(Note::Reaped {
                    age_ms: self.age_ms,
                }),
            },
            (Rpc::Delete { .. }, _) => Reacted::from(at(Rpc::Done)),
            (Rpc::Done, _) => Reacted::from(self.clone()),
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// Deleter: a snapshot delete by tomb (`snapshot_delete`, `ExportRouter::delete_export_snapshot`)
// ---------------------------------------------------------------------------------------------------------------------------------

/// A delete of the snapshot a cut returned. `snapshot_delete::step` decides every request: the tomb PUT is the one the store model holds (the index
/// entry and the owner markers are keys outside it, so the model answers their deletes itself); no request deletes the snapshot object.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Deleter {
    after: Option<usize>,
    snap: u8,
    seq: u8,
    del: sd::Del,
    next: sd::Next,
}

impl Deleter {
    pub fn new(snap: u8) -> Role {
        let (del, next) = sd::start();
        Role::Deleter(Deleter {
            after: None,
            snap,
            seq: 0,
            del,
            next,
        })
    }
    fn moves(&self) -> Vec<Move<Deleter>> {
        match self.next {
            sd::Next::PutTomb => vec![Move::call(
                Site::V51DeleteTomb,
                Op::Put {
                    key: Key::tomb_at(self.snap, self.seq),
                    body: Body::Tomb,
                    cond: Cond::Create,
                },
                self.clone(),
            )],
            _ => vec![],
        }
    }
    /// Any answer to the tomb PUT is `Ok`: a tomb already there (a refused cut's, or an earlier delete's) is success.
    fn on_reply(&self, _reply: &Reply) -> Deleter {
        let (mut del, mut next) = sd::step(self.del, sd::Obs::Ok);
        // The entry and the markers are not in the store model: their deletes answer `Ok`.
        while matches!(next, sd::Next::DeleteEntry | sd::Next::DeleteMarkers) {
            (del, next) = sd::step(del, sd::Obs::Ok);
        }
        Deleter {
            del,
            next,
            ..self.clone()
        }
    }
    fn deleted(&self) -> bool {
        matches!(self.next, sd::Next::Done)
    }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// Tagger: a tag is a pointer to a snapshot (`promote_plan::index_plan`, CT 3.5 and CT 4.8)
// ---------------------------------------------------------------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Tpc {
    Get,
    Put { cond: Cond },
    Done,
}

/// A tag of the snapshot a cut returned: the image-index entry `name` pointing at `(snap, seq)`, written as production writes it
/// (`registry::index_image_entry`): read the entry, ask `index_plan` what the write is, and make it (create-only, a conditional replace of a tag, or nothing).
/// No manifest is copied and no head is read: the tag adds no root, the snapshot it names is the root.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Tagger {
    after: Option<usize>,
    snap: u8,
    seq: u8,
    name: u8,
    pc: Tpc,
}

impl Tagger {
    pub fn new(snap: u8, name: u8) -> Role {
        Role::Tagger(Tagger {
            after: None,
            snap,
            seq: 0,
            name,
            pc: Tpc::Get,
        })
    }
    fn moves(&self) -> Vec<Move<Tagger>> {
        match &self.pc {
            Tpc::Get => vec![Move::call(
                Site::V51TagGet,
                Op::Get {
                    key: Key::ix(self.name),
                },
                self.clone(),
            )],
            Tpc::Put { cond } => {
                vec![Move::call(
                    Site::V51TagPut,
                    Op::Put {
                        key: Key::ix(self.name),
                        body: Body::IxTag {
                            vol: self.snap,
                            seq: self.seq,
                        },
                        cond: *cond,
                    },
                    self.clone(),
                )]
            }
            Tpc::Done => vec![],
        }
    }
    fn on_reply(&self, reply: &Reply) -> Tagger {
        let at = |pc| Tagger { pc, ..self.clone() };
        match (&self.pc, reply) {
            (Tpc::Get, reply) => {
                let (existing, same, etag) = match reply {
                    Reply::Got {
                        etag,
                        body: Body::IxBase,
                    } => (Some(Kind::Base), false, *etag),
                    Reply::Got {
                        etag,
                        body: Body::IxTag { vol, seq },
                    } => (
                        Some(Kind::Tag),
                        *vol == self.snap && *seq == self.seq,
                        *etag,
                    ),
                    _ => (None, false, 0),
                };
                match pt::index_plan(Kind::Tag, same, existing) {
                    pt::IxPlan::Create => at(Tpc::Put { cond: Cond::Create }),
                    pt::IxPlan::Replace => at(Tpc::Put {
                        cond: Cond::IfMatch(etag),
                    }),
                    pt::IxPlan::Same | pt::IxPlan::Refuse => at(Tpc::Done),
                }
            }
            (Tpc::Put { .. }, Reply::PutOk { .. }) => at(Tpc::Done),
            // Refused: the entry moved; read it again.
            (Tpc::Put { .. }, _) => at(Tpc::Get),
            (Tpc::Done, _) => self.clone(),
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// Promoter: a snapshot promoted to a base (`promote_plan::step`, `trailer_source`)
// ---------------------------------------------------------------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Ppc {
    /// The source read, first (`Phase::First`) or recheck: the snapshot, its tomb, the head, the incarnation tomb.
    Read(Phase, Rd),
    /// The request the plan's action names: PUT the base, or delete the one this attempt wrote.
    Do,
    /// The base at the name, then the entry of that name: `base` is `(same manifest, etag)` of what the first GET found.
    BaseGet,
    BaseIx {
        base: (bool, u32),
    },
    /// The entry, for the index write (`Plan`) or read after an ambiguous write (`Read`).
    IxGet {
        plan: bool,
    },
    IxPut,
    Done,
}

/// One attempt to promote the snapshot `(snap, seq)` to the base `name`, driven by `promote_plan::step` as production drives it
/// (`ExportRouter::promote_snapshot_to_base`): the model performs the request the action names and feeds the reply back. The base it PUTs carries a
/// trailer whose source is `promote_plan::trailer_source` of the snapshot read; the index write goes through `index_plan`. The model's one nonce is
/// this attempt's (a base found is `Nonce::Ours`: one promoter per name).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Promoter {
    after: Option<usize>,
    snap: u8,
    seq: u8,
    name: u8,
    pc: Ppc,
    ph: pt::Ph,
    act: pt::Act,
    s: SObs,
    tomb: bool,
    first_etag: Option<u32>,
    /// The incarnation the head read named (the snapshot's own when no head is there): `trailer_source`'s `now_inc`.
    now_inc: u8,
    /// The version of the base this attempt wrote: the only one its rollback deletes.
    base_etag: Option<u32>,
    outcome: Option<pt::Outcome>,
}

impl Promoter {
    pub fn new(snap: u8, name: u8) -> Role {
        Role::Promoter(Promoter {
            after: None,
            snap,
            seq: 0,
            name,
            pc: Ppc::Read(Phase::First, Rd::Snap),
            ph: pt::start(),
            act: pt::Act::Stay,
            s: SObs::Absent,
            tomb: false,
            first_etag: None,
            now_inc: snap,
            base_etag: None,
            outcome: None,
        })
    }
    fn at(&self, pc: Ppc) -> Promoter {
        Promoter { pc, ..self.clone() }
    }
    fn moves(&self) -> Vec<Move<Promoter>> {
        let s = self.clone();
        match &self.pc {
            Ppc::Read(_, Rd::Snap) => vec![Move::call(
                Site::V51PromoteRead,
                Op::Get {
                    key: Key::snapshot_at(self.snap, self.seq),
                },
                s,
            )],
            Ppc::Read(_, Rd::Tomb) => vec![Move::call(
                Site::V51PromoteRead,
                Op::Get {
                    key: Key::tomb_at(self.snap, self.seq),
                },
                s,
            )],
            Ppc::Read(_, Rd::Head) => vec![Move::call(
                Site::V51PromoteRead,
                Op::Get {
                    key: Key::head(self.snap),
                },
                s,
            )],
            Ppc::Read(_, Rd::IncTomb) => vec![Move::call(
                Site::V51PromoteRead,
                Op::Get {
                    key: Key::inc_tomb(self.snap),
                },
                s,
            )],
            Ppc::Do => match self.act {
                pt::Act::PutBase => match self.base_body() {
                    Some(body) => vec![Move::call(
                        Site::V51PromoteBasePut,
                        Op::Put {
                            key: Key::base(self.name),
                            body,
                            cond: Cond::Create,
                        },
                        s,
                    )],
                    None => vec![],
                },
                pt::Act::Delete(..) => match self.base_etag {
                    Some(etag) => vec![Move::call(
                        Site::V51PromoteBaseDelete,
                        Op::DeleteIfMatch {
                            key: Key::base(self.name),
                            etag,
                        },
                        s,
                    )],
                    None => vec![],
                },
                _ => vec![],
            },
            Ppc::BaseGet => vec![Move::call(
                Site::V51PromoteBaseGet,
                Op::Get {
                    key: Key::base(self.name),
                },
                s,
            )],
            Ppc::BaseIx { .. } | Ppc::IxGet { .. } => vec![Move::call(
                Site::V51PromoteIxGet,
                Op::Get {
                    key: Key::ix(self.name),
                },
                s,
            )],
            Ppc::IxPut => vec![Move::call(
                Site::V51PromoteIxPut,
                Op::Put {
                    key: Key::ix(self.name),
                    body: Body::IxBase,
                    cond: Cond::Create,
                },
                s,
            )],
            Ppc::Done => vec![],
        }
    }
    /// The base this attempt writes: the snapshot's manifest and a trailer naming its source (`trailer_source`). `None`: the volume's incarnation
    /// moved since the read, and the attempt fails visibly with nothing written.
    fn base_body(&self) -> Option<Body> {
        let read = pt::SnapId {
            inc: u128::from(self.snap),
            seq: u64::from(self.seq),
        };
        let src = pt::trailer_source(read, u128::from(self.now_inc))?;
        Some(Body::Base {
            vol: self.snap,
            inc: u8::try_from(src.inc).ok()?,
            seq: u8::try_from(src.seq).ok()?,
        })
    }
    /// The attempt after the plan answered `(ph, act)`: where the action sends it.
    fn acting(&self, (ph, act): (pt::Ph, pt::Act)) -> Promoter {
        let to = Promoter {
            ph,
            act,
            ..self.clone()
        };
        match act {
            pt::Act::PutBase | pt::Act::Delete(..) => to.at(Ppc::Do),
            pt::Act::ReadBase => to.at(Ppc::BaseGet),
            pt::Act::ReadSource => to.at(Ppc::Read(Phase::Recheck, Rd::Snap)),
            pt::Act::IndexCas => to.at(Ppc::IxGet { plan: true }),
            pt::Act::ReadIndex => to.at(Ppc::IxGet { plan: false }),
            pt::Act::Done(o) => Promoter {
                outcome: Some(o),
                ..to.at(Ppc::Done)
            },
            pt::Act::Stay => to.at(Ppc::Done),
        }
    }
    fn source_read(&self, head: CvHead) -> pt::Ev {
        let r = SourceRead {
            s_inc: u128::from(self.snap),
            s: self.s,
            tomb: self.tomb,
            head,
        };
        match self.pc {
            Ppc::Read(Phase::First, _) => pt::Ev::Source(r),
            _ => pt::Ev::Recheck(r),
        }
    }
    fn on_reply(&self, reply: &Reply) -> Promoter {
        match &self.pc {
            Ppc::Read(ph, Rd::Snap) => {
                let (s, etag) = match reply {
                    Reply::Got { etag, .. } => {
                        let sameness = if *ph == Phase::Recheck {
                            cv::sameness(
                                self.first_etag
                                    .map(|e| e.to_le_bytes())
                                    .as_ref()
                                    .map(|b| b.as_slice()),
                                Some(&etag.to_le_bytes()),
                            )
                        } else {
                            cv::Sameness::Same
                        };
                        (SObs::Present { sameness }, Some(*etag))
                    }
                    _ => (SObs::Absent, None),
                };
                let first_etag = if *ph == Phase::First {
                    etag
                } else {
                    self.first_etag
                };
                Promoter {
                    s,
                    first_etag,
                    ..self.at(Ppc::Read(*ph, Rd::Tomb))
                }
            }
            Ppc::Read(ph, Rd::Tomb) => Promoter {
                tomb: matches!(reply, Reply::Got { .. }),
                ..self.at(Ppc::Read(*ph, Rd::Head))
            },
            Ppc::Read(ph, Rd::Head) => match reply {
                Reply::Got {
                    body: Body::Head { inc, tok, .. },
                    ..
                } => {
                    let me = Promoter {
                        now_inc: *inc,
                        ..self.clone()
                    };
                    me.acting(pt::step(
                        me.ph,
                        me.source_read(CvHead::Present {
                            inc: u128::from(*inc),
                            purging: *tok == PURGING,
                        }),
                    ))
                }
                // No head: the incarnation tomb says whether the volume was purged.
                _ => self.at(Ppc::Read(*ph, Rd::IncTomb)),
            },
            Ppc::Read(_, Rd::IncTomb) => self.acting(pt::step(
                self.ph,
                self.source_read(CvHead::Absent {
                    inc_tomb: matches!(reply, Reply::Got { .. }),
                }),
            )),
            Ppc::Do => match (self.act, reply) {
                (pt::Act::PutBase, Reply::PutOk { etag }) => Promoter {
                    base_etag: Some(*etag),
                    ..self.clone()
                }
                .acting(pt::step(self.ph, pt::Ev::Put(pt::PutOut::Landed))),
                (pt::Act::PutBase, _) => {
                    self.acting(pt::step(self.ph, pt::Ev::Put(pt::PutOut::Refused)))
                }
                // The delete-if answered (deleted, or the base moved): the attempt reports its outcome either way.
                (pt::Act::Delete(o, _), _) => Promoter {
                    outcome: Some(o),
                    ..self.at(Ppc::Done)
                },
                _ => self.at(Ppc::Done),
            },
            Ppc::BaseGet => match reply {
                Reply::Got {
                    etag,
                    body: Body::Base { vol, seq, .. },
                } => self.at(Ppc::BaseIx {
                    base: (*vol == self.snap && *seq == self.seq, *etag),
                }),
                _ => self.acting(pt::step(self.ph, pt::Ev::Read(None))),
            },
            Ppc::BaseIx {
                base: (same_manifest, etag),
            } => {
                let idx = match reply {
                    Reply::Got {
                        body: Body::IxBase, ..
                    } => pt::Idx::Base,
                    Reply::Got { .. } => pt::Idx::Other,
                    _ => pt::Idx::Absent,
                };
                let me = Promoter {
                    base_etag: Some(*etag),
                    ..self.clone()
                };
                me.acting(pt::step(
                    me.ph,
                    pt::Ev::Read(Some(pt::Found {
                        same_manifest: *same_manifest,
                        nonce: pt::Nonce::Ours,
                        idx,
                    })),
                ))
            }
            Ppc::IxGet { plan: true } => {
                let (existing, same) = match reply {
                    Reply::Got {
                        body: Body::IxBase, ..
                    } => (Some(Kind::Base), true),
                    Reply::Got {
                        body: Body::IxTag { .. },
                        ..
                    } => (Some(Kind::Tag), false),
                    _ => (None, false),
                };
                match pt::index_plan(Kind::Base, same, existing) {
                    pt::IxPlan::Create => self.at(Ppc::IxPut),
                    pt::IxPlan::Same => self.acting(pt::step(
                        self.ph,
                        pt::Ev::Ix(pt::IxOut::Held(pt::Idx::Base)),
                    )),
                    pt::IxPlan::Replace | pt::IxPlan::Refuse => self.acting(pt::step(
                        self.ph,
                        pt::Ev::Ix(pt::IxOut::Held(pt::Idx::Other)),
                    )),
                }
            }
            Ppc::IxGet { plan: false } => {
                let idx = match reply {
                    Reply::Got {
                        body: Body::IxBase, ..
                    } => pt::Idx::Base,
                    Reply::Got { .. } => pt::Idx::Other,
                    _ => pt::Idx::Absent,
                };
                self.acting(pt::step(self.ph, pt::Ev::IxRead(idx)))
            }
            Ppc::IxPut => match reply {
                Reply::PutOk { .. } => {
                    self.acting(pt::step(self.ph, pt::Ev::Ix(pt::IxOut::Created)))
                }
                _ => self.acting(pt::step(self.ph, pt::Ev::Ix(pt::IxOut::Ambiguous))),
            },
            Ppc::Done => self.clone(),
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// The actor type of the v5.1 world
// ---------------------------------------------------------------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Role {
    Collector(Collector),
    Writer(Writer),
    Adder(Adder),
    Cutter(Cutter),
    Forker(Forker),
    Purger(Purger),
    Reaper(Reaper),
    Deleter(Deleter),
    Tagger(Tagger),
    Promoter(Promoter),
}

fn lift<A, B>(ms: Vec<Move<A>>, f: impl Fn(A) -> B) -> Vec<Move<B>> {
    ms.into_iter()
        .map(|m| match m {
            Move::Local { to, site, text } => Move::Local {
                to: f(to),
                site,
                text,
            },
            Move::Call { op, to, site } => Move::Call {
                op,
                to: f(to),
                site,
            },
        })
        .collect()
}

impl Role {
    /// A reaper that deleted a head.
    pub fn reaped(&self) -> bool {
        matches!(self, Role::Reaper(a) if a.reaped)
    }

    /// A fork that finished and did not commit (it failed, visibly: the API returns its error), or any actor with no move left.
    pub fn finished(&self) -> bool {
        self.moves().is_empty()
    }

    /// This actor starts only once the actor in `slot` has committed.
    pub fn after(mut self, slot: usize) -> Role {
        match &mut self {
            Role::Writer(a) => a.after = Some(slot),
            Role::Adder(a) => a.after = Some(slot),
            Role::Cutter(a) => a.after = Some(slot),
            Role::Forker(a) => a.after = Some(slot),
            Role::Purger(a) => a.after = Some(slot),
            Role::Reaper(a) => a.after = Some(slot),
            Role::Deleter(a) => a.after = Some(slot),
            Role::Tagger(a) => a.after = Some(slot),
            Role::Promoter(a) => a.after = Some(slot),
            Role::Collector(_) => {}
        }
        self
    }
}

impl Actor for Role {
    fn moves(&self) -> Vec<Move<Role>> {
        match self {
            Role::Collector(a) => lift(a.moves(), Role::Collector),
            Role::Writer(a) => lift(a.moves(), Role::Writer),
            Role::Adder(a) => lift(a.moves(), Role::Adder),
            Role::Cutter(a) => lift(a.moves(), Role::Cutter),
            Role::Forker(a) => lift(a.moves(), Role::Forker),
            Role::Purger(a) => lift(a.moves(), Role::Purger),
            Role::Reaper(a) => lift(a.moves(), Role::Reaper),
            Role::Deleter(a) => lift(a.moves(), Role::Deleter),
            Role::Tagger(a) => lift(a.moves(), Role::Tagger),
            Role::Promoter(a) => lift(a.moves(), Role::Promoter),
        }
    }

    fn on_reply(&self, op: &Op, reply: &Reply) -> Reacted<Role> {
        match self {
            Role::Collector(a) => Role::Collector(a.on_reply(op, reply)).into(),
            Role::Writer(a) => {
                let r = a.on_reply(reply);
                Reacted {
                    to: Role::Writer(r.to),
                    note: r.note,
                }
            }
            Role::Adder(a) => {
                let r = a.on_reply(reply);
                Reacted {
                    to: Role::Adder(r.to),
                    note: r.note,
                }
            }
            Role::Cutter(a) => {
                let r = a.on_reply(reply);
                Reacted {
                    to: Role::Cutter(r.to),
                    note: r.note,
                }
            }
            Role::Forker(a) => Role::Forker(a.on_reply(reply)).into(),
            Role::Purger(a) => {
                let r = a.on_reply(reply);
                Reacted {
                    to: Role::Purger(r.to),
                    note: r.note,
                }
            }
            Role::Reaper(a) => {
                let r = a.on_reply(reply);
                Reacted {
                    to: Role::Reaper(r.to),
                    note: r.note,
                }
            }
            Role::Deleter(a) => Role::Deleter(a.on_reply(reply)).into(),
            Role::Tagger(a) => Role::Tagger(a.on_reply(reply)).into(),
            Role::Promoter(a) => Role::Promoter(a.on_reply(reply)).into(),
        }
    }

    fn on_ambiguous(&self, op: &Op) -> Role {
        match self {
            Role::Collector(a) => Role::Collector(a.on_ambiguous(op)),
            // A writer, cutter or purger that loses an answer reads the head again or gives up; a fork leaves what it did (it is not
            // committed, so nothing is owed to it).
            Role::Writer(a) => Role::Writer(Writer {
                pc: Wpc::Get,
                ..a.clone()
            }),
            Role::Adder(a) => Role::Adder(Adder {
                pc: Apc::Get,
                ..a.clone()
            }),
            Role::Cutter(a) => Role::Cutter(Cutter {
                pc: Cpc::Done,
                ..a.clone()
            }),
            Role::Forker(a) => Role::Forker(Forker {
                pc: Fpc::Done,
                ..a.clone()
            }),
            Role::Purger(a) => Role::Purger(a.restarted()),
            // An unanswered delete is read again next pass: the reaper reads the head afresh.
            Role::Reaper(a) => Role::Reaper(Reaper {
                pc: Rpc::Get,
                ..a.clone()
            }),
            // A tomb PUT that may or may not have landed: the delete is retried whole, and an existing tomb is success.
            Role::Deleter(a) => Role::Deleter(a.clone()),
            // A lost answer: the tagger reads the entry again; the promoter gives up visibly (its base, if any, is the retry's to find).
            Role::Tagger(a) => Role::Tagger(Tagger {
                pc: Tpc::Get,
                ..a.clone()
            }),
            Role::Promoter(a) => Role::Promoter(Promoter {
                pc: Ppc::Done,
                ..a.clone()
            }),
        }
    }

    fn restart(&self, _n: u8) -> Role {
        match self {
            Role::Collector(a) => Role::Collector(a.restart()),
            Role::Writer(a) => Role::Writer(Writer {
                pc: Wpc::Get,
                ..a.clone()
            }),
            // A restarted process remembers no staged pack.
            Role::Adder(a) => Role::Adder(Adder {
                pc: Apc::Get,
                staged: None,
                ..a.clone()
            }),
            Role::Cutter(a) => Role::Cutter(Cutter {
                pc: Cpc::Done,
                ..a.clone()
            }),
            Role::Forker(a) => Role::Forker(Forker {
                pc: Fpc::Done,
                ..a.clone()
            }),
            Role::Purger(a) => Role::Purger(a.restarted()),
            Role::Reaper(a) => Role::Reaper(Reaper {
                pc: Rpc::Get,
                ..a.clone()
            }),
            // A tomb PUT that may or may not have landed: the delete is retried whole, and an existing tomb is success.
            Role::Deleter(a) => Role::Deleter(a.clone()),
            Role::Tagger(a) => Role::Tagger(Tagger {
                pc: Tpc::Get,
                ..a.clone()
            }),
            Role::Promoter(a) => Role::Promoter(Promoter {
                pc: Ppc::Done,
                ..a.clone()
            }),
        }
    }

    fn name(&self) -> String {
        match self {
            Role::Collector(_) => "collector".to_string(),
            Role::Writer(a) => format!("writer(v{})", a.vol),
            Role::Adder(a) => format!("adder(v{})", a.vol),
            Role::Cutter(a) => format!("cut(v{})", a.vol),
            Role::Forker(a) => format!("fork(s{} -> v{})", a.snap, a.child),
            Role::Purger(a) => format!("purge(v{})", a.vol),
            Role::Reaper(a) => format!("reap(v{}, age {} ms)", a.vol, a.age_ms),
            Role::Deleter(a) => format!("delete(s{})", a.snap),
            Role::Tagger(a) => format!("tag(s{} as {})", a.snap, a.name),
            Role::Promoter(a) => format!("promote(s{} to base {})", a.snap, a.name),
        }
    }

    fn holds(&self) -> PackSet {
        match self {
            Role::Forker(a) => a.packs,
            // The pack an uploaded-but-uncommitted flush holds is pending (`pack_window::pending`: its slot is not yet passed) until the commit or the next pass.
            Role::Adder(a) if !matches!(a.pc, Apc::Done) => a.staged.map_or(0, bit),
            _ => 0,
        }
    }

    fn needs(&self) -> Option<usize> {
        match self {
            Role::Writer(a) => a.after,
            Role::Adder(a) => a.after,
            Role::Cutter(a) => a.after,
            Role::Forker(a) => a.after,
            Role::Purger(a) => a.after,
            Role::Reaper(a) => a.after,
            Role::Deleter(a) => a.after,
            Role::Tagger(a) => a.after,
            Role::Promoter(a) => a.after,
            Role::Collector(_) => None,
        }
    }

    fn committed(&self) -> bool {
        matches!(self, Role::Cutter(a) if a.ok) || matches!(self, Role::Forker(a) if a.ok)
    }

    fn provisional(&self) -> Option<u8> {
        match self {
            Role::Forker(a) if !a.ok => Some(a.child),
            _ => None,
        }
    }

    fn cuts_snapshots(&self) -> bool {
        matches!(self, Role::Cutter(_))
    }

    fn holds_lock(&self) -> Option<u8> {
        match self {
            Role::Cutter(a) => a.holds_lock(),
            _ => None,
        }
    }

    fn wants_lock(&self) -> Option<u8> {
        match self {
            Role::Cutter(a) => a.wants_lock(),
            _ => None,
        }
    }

    fn sees(&self, src: &Role) -> Role {
        match (self, src) {
            // The fork names the snapshot id its cut returned.
            (Role::Forker(f), Role::Cutter(c)) if f.snap == c.vol && c.ok => Role::Forker(Forker {
                seq: c.seq(),
                ..f.clone()
            }),
            (Role::Deleter(d), Role::Cutter(c)) if d.snap == c.vol && c.ok => {
                Role::Deleter(Deleter {
                    seq: c.seq(),
                    ..d.clone()
                })
            }
            (Role::Tagger(t), Role::Cutter(c)) if t.snap == c.vol && c.ok => Role::Tagger(Tagger {
                seq: c.seq(),
                ..t.clone()
            }),
            (Role::Promoter(p), Role::Cutter(c)) if p.snap == c.vol && c.ok => {
                Role::Promoter(Promoter {
                    seq: c.seq(),
                    ..p.clone()
                })
            }
            _ => self.clone(),
        }
    }

    fn committed_snapshot(&self) -> Option<(u8, u8)> {
        match self {
            Role::Cutter(a) if a.ok => Some((a.vol, a.seq())),
            _ => None,
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// Scenarios
// ---------------------------------------------------------------------------------------------------------------------------------

pub type V51 = GcModel<Role>;

/// A live volume `vol` (incarnation `vol`, token 1, published 1) whose head names `packs`, and the packs (volume 1's).
pub fn volume(vol: u8, packs: PackSet) -> Vec<(Key, Body)> {
    let mut v = vec![(
        Key::head(vol),
        Body::Head {
            packs,
            inc: vol,
            tok: 1,
            published: 1,
            creating: false,
        },
    )];
    v.extend(
        packs_of(packs)
            .into_iter()
            .map(|p| (Key::pack(p), Body::Pack)),
    );
    v
}

pub fn scenario(store: Store, actors: Vec<Role>, bounds: Bounds) -> V51 {
    GcModel {
        init: World::new(store, actors, bounds),
        bounds,
    }
}

fn bounds(only_p1: bool) -> Bounds {
    Bounds {
        kills: 0,
        timeouts: 0,
        page: 2,
        liveness: false,
        only_p1,
    }
}

/// V4-REVIEW s2's hop chain on the v5.1 layout: pack P0 is named by volume 1's head only; a snapshot of volume 1 is forked into volume 2, and
/// both guests drop P0; then a snapshot of volume 2 is forked into volume 3 and volume 2's guest drops P0 again. No head is ever copied (head to
/// head is forbidden: a fork reads a snapshot), so each hop is a snapshot to head hop, closed by deferred removal and the recheck.
pub fn hop_chain(only_p1: bool) -> V51 {
    let store = Store::with(volume(1, bit(0)));
    let actors = vec![
        Collector::new(1),
        Cutter::new(1),                  // 1: cut V1 -> S1
        Forker::new(1, 2).after(1),      // 2: fork S1 -> V2
        Writer::new(1, bit(0)),          // 3: V1's guest drops P0
        Cutter::new(2).after(2),         // 4: cut V2 -> S2
        Forker::new(2, 3).after(4),      // 5: fork S2 -> V3
        Writer::new(2, bit(0)).after(2), // 6: V2's guest drops P0
    ];
    scenario(store, actors, bounds(only_p1))
}

/// The same disk evacuated through a snapshot (instd's path), twice: cut S from V, fork S into C, purge V; then the same from C into D.
pub fn evacuation_chain(only_p1: bool) -> V51 {
    let store = Store::with(volume(1, bit(0)));
    let actors = vec![
        Collector::new(1),
        Cutter::new(1),             // 1: cut V -> S1
        Forker::new(1, 2).after(1), // 2: fork S1 -> C
        Purger::new(1).after(2),    // 3: purge V (head Purging, incarnation tomb, head gone)
        Cutter::new(2).after(2),    // 4: cut C -> S2
        Forker::new(2, 3).after(4), // 5: fork S2 -> D
        Purger::new(2).after(5),    // 6: purge C
    ];
    scenario(store, actors, bounds(only_p1))
}

/// A snapshot deleted (tombed: `snapshot_delete`) while a fork of it runs and the volume's guest drops the pack, with the collector passing: the fork
/// reads the tomb on its first read or its recheck, a child that committed holds its packs, and the tombed snapshot is no root (P1 holds in every order).
pub fn delete_races_a_fork(only_p1: bool) -> V51 {
    let store = Store::with(volume(1, bit(0)));
    let actors = vec![
        Collector::new(1),
        Cutter::new(1),             // 1: cut V1 -> S1
        Forker::new(1, 2).after(1), // 2: fork S1 -> V2
        Deleter::new(1).after(1),   // 3: delete S1 (tomb)
        Writer::new(1, bit(0)),     // 4: V1's guest drops P0
    ];
    scenario(store, actors, bounds(only_p1))
}

/// One evacuation.
pub fn evacuation(only_p1: bool) -> V51 {
    let store = Store::with(volume(1, bit(0)));
    let actors = vec![
        Collector::new(1),
        Cutter::new(1),
        Forker::new(1, 2).after(1),
        Purger::new(1).after(2),
    ];
    scenario(store, actors, bounds(only_p1))
}

/// A cut whose PUT is still in flight when the volume's guest drops the pack (V4-REVIEW CE-C): the recheck refuses it and the cutter tombs it.
pub fn cut_in_flight(only_p1: bool) -> V51 {
    let store = Store::with(volume(1, bit(0)));
    let actors = vec![Collector::new(1), Cutter::new(1), Writer::new(1, bit(0))];
    scenario(store, actors, bounds(only_p1))
}

/// A writer that drops the pack and a fork of a snapshot cut before: no chain.
pub fn control_no_chain() -> V51 {
    let store = Store::with(volume(1, bit(0)));
    let actors = vec![
        Collector::new(1),
        Writer::new(1, bit(0)),
        Cutter::new(1),
        Forker::new(1, 2).after(2),
    ];
    scenario(store, actors, bounds(true))
}

/// A fork whose child head the reaper deletes while the fork is still running: the reaper sees the head at an age past the margin
/// (`CREATING_REAP_MS`, the violated assumption), with no ordering against the fork. A fork-from-snapshot of volume 1's cut, a writer that drops
/// the pack, a pass of the collector.
pub fn slow_fork_reaped() -> V51 {
    let store = Store::with(volume(1, bit(0)));
    let actors = vec![
        Collector::new(1),
        Cutter::new(1),             // 1: cut V1 -> S1
        Forker::new(1, 2).after(1), // 2: fork S1 -> V2
        Writer::new(1, bit(0)),     // 3: V1's guest drops P0
        Reaper::new(2, glidefs_kernels::gc_liveness::CREATING_REAP_MS), // 4: a pass reaps V2's head, whatever the fork is doing
    ];
    scenario(store, actors, bounds(true))
}

/// The same with the reaper seeing the head one millisecond inside the margin: the head is never reaped (P6; red under `mut_creating_reaped_early`).
pub fn young_fork_not_reaped() -> V51 {
    let store = Store::with(volume(1, bit(0)));
    let actors = vec![
        Collector::new(1),
        Cutter::new(1),
        Forker::new(1, 2).after(1),
        Writer::new(1, bit(0)),
        Reaper::new(2, glidefs_kernels::gc_liveness::CREATING_REAP_MS - 1),
    ];
    scenario(store, actors, bounds(true))
}

/// A flush that names a new pack while another commit moves the head under it (a lost slot): the adder uploads at the slot it read, the commit is
/// refused or lands, and after a refusal `restage_plan` decides whether the block is uploaded again at the new slot. A cut of the same volume is the other commit (an empty commit with its own `published`, which names no pack the
/// adder's stale body drops); the collector runs. No pack a head names is ever missing (P1) and no acked pack is lost (P2).
pub fn slot_lost(only_p1: bool) -> V51 {
    let store = Store::with(volume(1, bit(0)));
    let actors = vec![Collector::new(1), Adder::new(1), Cutter::new(1)];
    scenario(store, actors, bounds(only_p1))
}

/// A volume cut on one node and then by the node a relocation moved it to: the new holder's WAL counter restarts at 1, below the first cut's. Each
/// snapshot is named by its W-cut's published (`head_kernel::cut_slot`): no two cuts share a seq (P7) and each is above the last (P8); red under
/// `mut_cut_names_by_wal_counter`. The attach itself is not a step here: its only effect on a cut is the fresh counter, which `Cutter::on_wal` sets.
/// No writer runs: an unlocked writer racing a cut is `cut_in_flight`'s scenario.
pub fn relocated_cut() -> V51 {
    let store = Store::with(volume(1, bit(0)));
    let actors = vec![
        Cutter::on_wal(1, 5), // 0: the old holder's cut
        Cutter::on_wal(1, 1), // 1: the new holder's cut, its counter restarted
    ];
    scenario(
        store,
        actors,
        Bounds {
            kills: 0,
            timeouts: 0,
            page: 2,
            liveness: false,
            only_p1: false,
        },
    )
}

/// A cut that crashes after its W-cut (its slot is taken, its snapshot may never be written) and is cut again: the re-cut takes a new slot above
/// the crashed one's. One kill, anywhere; the volume's flush lock dies with the crashed cut.
pub fn crashed_cut_is_cut_again() -> V51 {
    let store = Store::with(volume(1, bit(0)));
    let actors = vec![Cutter::on_wal(1, 1), Cutter::on_wal(1, 1)];
    scenario(
        store,
        actors,
        Bounds {
            kills: 1,
            timeouts: 0,
            page: 2,
            liveness: false,
            only_p1: false,
        },
    )
}

/// A tag of a cut's snapshot racing a promote of the same snapshot to a base of the SAME NAME, and a tag over a base entry that was there from the
/// start: whichever lands first, the entry never changes kind (P9; `index_plan`), the base's trailer names the snapshot it was read from (P10;
/// `trailer_source`), and no pack a root names is missing (P1: a tag is a pointer, it adds no root and holds no pack).
pub fn tag_races_a_promote(only_p1: bool) -> V51 {
    let mut objs = volume(1, bit(0));
    // Name 1 is a base already indexed: a tag of that name is refused. Name 0 is free: the tag and the promote race for it.
    objs.push((Key::ix(1), Body::IxBase));
    let store = Store::with(objs);
    let actors = vec![
        Collector::new(1),
        Cutter::new(1),               // 1: cut V1 -> S1
        Tagger::new(1, 0).after(1),   // 2: tag S1 as 0
        Promoter::new(1, 0).after(1), // 3: promote S1 to base 0
        Tagger::new(1, 1).after(1),   // 4: tag S1 as 1 (a base's name)
        Writer::new(1, bit(0)),       // 5: V1's guest drops P0
    ];
    scenario(store, actors, bounds(only_p1))
}

/// A promote that is retried: the base's entry is created once; a tag moves between two cuts' snapshots (a retag is a replace of a tag entry).
pub fn promote_then_retag(only_p1: bool) -> V51 {
    let store = Store::with(volume(1, bit(0)));
    let actors = vec![
        Cutter::new(1),               // 0: cut V1 -> S1
        Promoter::new(1, 0).after(0), // 1: promote S1 to base 0
        Promoter::new(1, 0).after(0), // 2: the same promote, retried
        Tagger::new(1, 2).after(0),   // 3: tag S1 as 2
        Tagger::new(1, 2).after(0),   // 4: the same tag again (the same target)
    ];
    scenario(store, actors, bounds(only_p1))
}

/// A head an older release wrote sits where a volume's head belongs, and a purge reads it: `head_kernel::decode` refuses its fmt, so the purge ends
/// without claiming or deleting it (P11).
pub fn legacy_head_is_not_purged() -> V51 {
    let store = Store::with([(Key::head(1), Body::LegacyHead)]);
    scenario(store, vec![Purger::new(1)], bounds(false))
}
