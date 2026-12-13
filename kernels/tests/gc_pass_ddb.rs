//! `gc_pass::Gc` on a DynamoDB pool (s9.6, s10): the pair check is `ddb_meta::pair_verdict`'s, and a head that names an `m/` spill reads it in the same
//! phase. A 404 re-reads the head (`ddb_meta::after_404`): the spill is lost only if the CURRENT head still names it. Red under
//! `mut_m404_is_lineage_lost`, `mut_pair_ignores_table_identity` and `mut_pair_ignores_backend` (through the verdict the harness feeds back).
use glidefs_kernels::ddb_meta::{Backend, Live, Pair, PairVerdict, Rec, pair_verdict};
use glidefs_kernels::gc_pass::{Dec, Gc, HeadRec, Listed, Next, Obs, PutEnd, Reason};
use glidefs_kernels::key_grammar::{Fam, KeyArgs, build};
use std::collections::{BTreeMap, VecDeque};

const P: &[u8] = b"db/exports/pool";
const D: &[u8] = b"db";

fn key(fam: Fam, vol: &[u8], tok: u128, seq: u64, cid: u64) -> Vec<u8> {
    build(
        P,
        D,
        &KeyArgs {
            fam,
            h: 1,
            vol,
            inc: 1,
            tok,
            seq,
            cid,
            x: b"",
        },
    )
}
fn pack(seq: u64) -> Vec<u8> {
    key(Fam::Pack, b"1", 1, seq, 0)
}
fn spill(seq: u64) -> Vec<u8> {
    key(Fam::Spill, b"1", 1, seq, 0)
}
fn head() -> Vec<u8> {
    key(Fam::Head, b"1", 0, 0, 0)
}

enum Obj {
    Head {
        published: u64,
        names: Vec<Vec<u8>>,
        spill: Option<Vec<u8>>,
    },
    Spill {
        names: Vec<Vec<u8>>,
    },
    Plain,
}

struct Store {
    m: BTreeMap<Vec<u8>, Obj>,
    /// Each GET that answers 404 for an `m/` moves the head to the next entry (a commit landed between the head read and the `m/` read).
    moves: VecDeque<Option<Vec<u8>>>,
    /// What the pair check sees.
    pair: (Rec, Rec, Live),
    deleted: Vec<Vec<u8>>,
}

fn paired() -> (Rec, Rec, Live) {
    let p = Pair {
        e: 1,
        table_id: 9,
        backend: Backend::Ddb,
    };
    (Rec::Is(p), Rec::Is(p), Live::Id(9))
}

fn pass(gc: &mut Gc, st: &mut Store) -> Next {
    let mut n = gc.step(Obs::StartDdb {
        quarantine: vec![],
        pool_drained: false,
        buckets: 4,
    });
    for _ in 0..10_000 {
        let obs = match &n {
            Next::PairCheck => Obs::PairVerdict {
                v: pair_verdict(st.pair.0, st.pair.1, st.pair.2),
            },
            Next::PutCreate { key } => {
                st.m.insert(key.clone(), Obj::Plain);
                Obs::Put {
                    key: key.clone(),
                    end: PutEnd::Applied,
                }
            }
            Next::List { prefix, .. } => Obs::Page {
                prefix: prefix.clone(),
                keys: st
                    .m
                    .keys()
                    .filter(|k| k.starts_with(prefix))
                    .map(|k| Listed { key: k.clone() })
                    .collect(),
                next: None,
            },
            Next::Get { key } | Next::Head { key } => {
                let is_rec = key.starts_with(&[P, b"/gc.pass/"].concat());
                if !st.m.contains_key(key) && key.starts_with(&[P, b"/m/"].concat()) {
                    if let Some(next) = st.moves.pop_front() {
                        if let Some(Obj::Head { spill, .. }) = st.m.get_mut(&head()) {
                            *spill = next;
                        }
                    }
                }
                match st.m.get(key) {
                    None => Obs::NotFound { key: key.clone() },
                    Some(Obj::Head {
                        published,
                        names,
                        spill,
                    }) => Obs::Got {
                        key: key.clone(),
                        dec: Dec::Head {
                            rec: HeadRec {
                                inc: 1,
                                tok: 1,
                                published: *published,
                            },
                            names: names.clone(),
                            spill: spill.clone(),
                        },
                    },
                    Some(Obj::Spill { names }) => Obs::Got {
                        key: key.clone(),
                        dec: Dec::Spill {
                            names: names.clone(),
                        },
                    },
                    Some(Obj::Plain) => Obs::Got {
                        key: key.clone(),
                        dec: if is_rec {
                            Dec::Record
                        } else {
                            Dec::Undecodable
                        },
                    },
                }
            }
            Next::Delete { keys, .. } => {
                for k in keys {
                    st.m.remove(k);
                    st.deleted.push(k.clone());
                }
                Obs::Deleted { failed: vec![] }
            }
            Next::Done { .. } | Next::NoVerdict { .. } => return n,
        };
        n = gc.step(obs);
    }
    panic!("a pass that does not end");
}

fn store(spill_key: Option<Vec<u8>>) -> Store {
    let mut m = BTreeMap::new();
    m.insert(
        head(),
        Obj::Head {
            published: 5,
            names: vec![],
            spill: spill_key,
        },
    );
    Store {
        m,
        moves: VecDeque::new(),
        pair: paired(),
        deleted: vec![],
    }
}

fn fresh() -> Gc {
    Gc::new_one_pass(P, D, b"coll1", 1)
}

/// A head's spill is a root and so are the packs it names; a pack nothing names goes.
#[test]
fn a_spill_and_the_packs_it_names_are_roots() {
    let mut st = store(Some(spill(2)));
    st.m.insert(
        spill(2),
        Obj::Spill {
            names: vec![pack(2)],
        },
    );
    st.m.insert(spill(1), Obj::Plain); // an older spill nothing names
    st.m.insert(pack(1), Obj::Plain);
    st.m.insert(pack(2), Obj::Plain);
    let n = pass(&mut fresh(), &mut st);
    assert!(matches!(n, Next::Done { .. }), "{n:?}");
    assert!(
        st.m.contains_key(&spill(2)) && st.m.contains_key(&pack(2)),
        "the named spill and its pack stay"
    );
    assert!(!st.m.contains_key(&pack(1)), "the unnamed pack goes");
}

/// s9.6 / CE-J: an `m/` that 404s while the head has MOVED to another is followed, not declared lost.
#[test]
fn a_moving_head_is_followed_not_declared_lost() {
    let mut st = store(Some(spill(1)));
    // spill(1) is gone (a commit replaced it); the head now names spill(2), which holds pack 2
    st.m.insert(
        spill(2),
        Obj::Spill {
            names: vec![pack(2)],
        },
    );
    st.m.insert(pack(2), Obj::Plain);
    st.moves.push_back(Some(spill(2)));
    let n = pass(&mut fresh(), &mut st);
    assert!(matches!(n, Next::Done { .. }), "{n:?}");
    assert!(
        st.m.contains_key(&pack(2)),
        "the pack the moved head names stays"
    );
}

/// A head that now holds its manifest inline after the 404 is followed too.
#[test]
fn a_head_that_went_inline_is_followed() {
    let mut st = store(Some(spill(1)));
    st.moves.push_back(None);
    let n = pass(&mut fresh(), &mut st);
    assert!(matches!(n, Next::Done { .. }), "{n:?}");
}

/// The head STILL names the missing `m/`: the pass decides nothing and deletes no data (red under `mut_m404_is_lineage_lost` only for the exhausted case).
#[test]
fn a_spill_the_current_head_still_names_is_lost_and_nothing_is_deleted() {
    let mut st = store(Some(spill(1)));
    st.m.insert(pack(1), Obj::Plain);
    let n = pass(&mut fresh(), &mut st);
    assert_eq!(
        n,
        Next::NoVerdict {
            reason: Reason::SpillLost
        }
    );
    assert!(st.m.contains_key(&pack(1)), "no delete without a verdict");
    assert!(
        st.deleted
            .iter()
            .all(|k| k.starts_with(&[P, b"/gc.pass/"].concat())),
        "only the own record is deleted: {:?}",
        st.deleted
    );
}

/// The head keeps moving past the bound of re-reads: no verdict (unavailable), never a loss.
#[test]
fn a_head_that_keeps_moving_is_no_verdict_not_lost() {
    let mut st = store(Some(spill(1)));
    // every spill the head names is gone by the time it is read
    for i in 2..12 {
        st.moves.push_back(Some(spill(i)));
    }
    let n = pass(&mut fresh(), &mut st);
    assert_eq!(
        n,
        Next::NoVerdict {
            reason: Reason::SpillRetry
        }
    );
}

/// The pair check's verdict is the kernel's: a restored table (a new TableId), an S3 sentinel, an absent sentinel and an unreadable one all decide nothing.
#[test]
fn an_unpaired_pool_decides_nothing() {
    let d = Pair {
        e: 1,
        table_id: 9,
        backend: Backend::Ddb,
    };
    for (pair, reason) in [
        ((Rec::Is(d), Rec::Is(d), Live::Id(10)), Reason::Pair),
        (
            (
                Rec::Is(Pair {
                    backend: Backend::S3,
                    ..d
                }),
                Rec::Is(d),
                Live::Id(9),
            ),
            Reason::Pair,
        ),
        ((Rec::Absent, Rec::Absent, Live::Id(9)), Reason::Pair),
        (
            (Rec::Unreadable, Rec::Is(d), Live::Id(9)),
            Reason::PairUnknown,
        ),
        ((Rec::Is(d), Rec::Is(d), Live::Err), Reason::PairUnknown),
    ] {
        let mut st = store(None);
        st.pair = pair;
        st.m.insert(pack(1), Obj::Plain);
        assert_eq!(
            pass(&mut fresh(), &mut st),
            Next::NoVerdict { reason },
            "{pair:?}"
        );
        assert!(st.m.contains_key(&pack(1)));
    }
    assert_eq!(
        pair_verdict(Rec::Is(d), Rec::Is(d), Live::Id(9)),
        PairVerdict::Paired
    );
}

/// An S3 pass never carries a spill: the head's `m/` is a protocol error there.
#[test]
fn an_s3_pass_refuses_a_spill() {
    let mut gc = fresh();
    let mut n = gc.step(Obs::Start {
        quarantine: vec![],
        pool_drained: false,
        buckets: 4,
    });
    let h = head();
    for _ in 0..50 {
        let obs = match &n {
            Next::Head { key } => Obs::NotFound { key: key.clone() },
            Next::PutCreate { key } => Obs::Put {
                key: key.clone(),
                end: PutEnd::Applied,
            },
            Next::List { prefix, .. } if prefix.starts_with(&[P, b"/h/"].concat()) => Obs::Page {
                prefix: prefix.clone(),
                keys: vec![Listed { key: h.clone() }],
                next: None,
            },
            Next::List { prefix, .. } => Obs::Page {
                prefix: prefix.clone(),
                keys: vec![],
                next: None,
            },
            Next::Get { key } if *key == h => Obs::Got {
                key: key.clone(),
                dec: Dec::Head {
                    rec: HeadRec {
                        inc: 1,
                        tok: 1,
                        published: 1,
                    },
                    names: vec![],
                    spill: Some(spill(1)),
                },
            },
            Next::Get { key } => Obs::NotFound { key: key.clone() },
            Next::Delete { .. } => Obs::Deleted { failed: vec![] },
            _ => break,
        };
        n = gc.step(obs);
    }
    assert_eq!(
        n,
        Next::NoVerdict {
            reason: Reason::Protocol
        }
    );
}
