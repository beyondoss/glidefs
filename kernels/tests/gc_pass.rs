//! `glidefs_kernels::gc_pass::Gc` driven against a tiny in-memory store (S3 Standard semantics: single-key ops, the full LIST in one page).
//! Each test is red under the mutant it names (`scripts/gates/mutants.tsv`).

use glidefs_kernels::gc_pass::{Dec, DelKind, Gc, HeadRec, Listed, Next, Obs, PutEnd, Reason};
use glidefs_kernels::key_grammar::{Fam, KeyArgs, build};
use std::collections::{BTreeMap, BTreeSet};

const P: &[u8] = b"db/exports/pool";
const D: &[u8] = b"db";

fn key(fam: Fam, h: u16, vol: &[u8], inc: u128, tok: u128, seq: u64, x: &[u8]) -> Vec<u8> {
    build(
        P,
        D,
        &KeyArgs {
            fam,
            h,
            vol,
            inc,
            tok,
            seq,
            cid: 0,
            x,
        },
    )
}
fn pack(vol: &[u8], seq: u64) -> Vec<u8> {
    key(Fam::Pack, 1, vol, 1, 1, seq, b"")
}
fn head(vol: &[u8]) -> Vec<u8> {
    key(Fam::Head, 1, vol, 0, 0, 0, b"")
}
fn snap(vol: &[u8]) -> Vec<u8> {
    key(Fam::Snap, 1, vol, 1, 0, 1, b"")
}
fn tomb(vol: &[u8]) -> Vec<u8> {
    key(Fam::Tomb, 1, vol, 1, 0, 1, b"")
}
fn inc_tomb(vol: &[u8]) -> Vec<u8> {
    key(Fam::IncTomb, 1, vol, 1, 0, 0, b"")
}
/// Another collector's open pass record.
fn other_rec() -> Vec<u8> {
    key(Fam::GcPass, 0, b"", 9, 0, 3, b"coll2")
}

#[derive(Clone, Debug)]
enum Obj {
    Head { published: u64, names: Vec<Vec<u8>> },
    Snap { names: Vec<Vec<u8>> },
    Plain,
}

#[derive(Default)]
struct Store {
    m: BTreeMap<Vec<u8>, Obj>,
    /// A LIST of this prefix fails.
    list_err: Option<Vec<u8>>,
    /// A GET of this key fails.
    get_err: BTreeSet<Vec<u8>>,
    /// The own record is deleted behind the pass's back before its phase-4 GET.
    lose_own: bool,
    deleted: Vec<Vec<u8>>,
}

impl Store {
    fn with_head(vol: &[u8], published: u64, names: &[Vec<u8>]) -> Store {
        let mut s = Store::default();
        s.m.insert(
            head(vol),
            Obj::Head {
                published,
                names: names.to_vec(),
            },
        );
        s
    }
    fn gone(&self, k: &[u8]) -> bool {
        !self.m.contains_key(k)
    }
    fn records(&self) -> usize {
        let pre = [P, b"/gc.pass/"].concat();
        self.m
            .keys()
            .filter(|k| k.starts_with(&pre) && **k != other_rec())
            .count()
    }
}

/// One whole pass: every request answered from the store. Returns the terminal request.
fn pass(gc: &mut Gc, st: &mut Store, quarantine: Vec<Vec<u8>>, pool_drained: bool) -> Next {
    let mut n = gc.step(Obs::Start {
        quarantine,
        pool_drained,
        buckets: 4,
    });
    for _ in 0..10_000 {
        let obs = match &n {
            Next::PutCreate { key } => {
                st.m.insert(key.clone(), Obj::Plain);
                Obs::Put {
                    key: key.clone(),
                    end: PutEnd::Applied,
                }
            }
            Next::List { prefix, .. } => {
                if st.list_err.as_deref() == Some(prefix.as_slice()) {
                    Obs::ListErr {
                        prefix: prefix.clone(),
                    }
                } else {
                    let keys =
                        st.m.keys()
                            .filter(|k| k.starts_with(prefix))
                            .map(|k| Listed { key: k.clone() })
                            .collect();
                    Obs::Page {
                        prefix: prefix.clone(),
                        keys,
                        next: None,
                    }
                }
            }
            Next::Get { key } | Next::Head { key } => {
                let is_rec = key.starts_with(&[P, b"/gc.pass/"].concat());
                if is_rec && st.lose_own {
                    st.m.remove(key);
                }
                if st.get_err.contains(key) {
                    Obs::GetErr { key: key.clone() }
                } else {
                    match st.m.get(key) {
                        None => Obs::NotFound { key: key.clone() },
                        Some(Obj::Head { published, names }) => Obs::Got {
                            key: key.clone(),
                            dec: Dec::Head {
                                rec: HeadRec {
                                    inc: 1,
                                    tok: 1,
                                    published: *published,
                                },
                                names: names.clone(),
                                spill: None,
                            },
                        },
                        Some(Obj::Snap { names }) => Obs::Got {
                            key: key.clone(),
                            dec: Dec::Snap {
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
            }
            Next::Delete { keys, .. } => {
                for k in keys {
                    st.m.remove(k);
                    st.deleted.push(k.clone());
                }
                Obs::Deleted { failed: vec![] }
            }
            Next::PairCheck => unreachable!("an S3 pass"),
            Next::Done { .. } | Next::NoVerdict { .. } => return n,
        };
        n = gc.step(obs);
    }
    panic!("a pass that does not end");
}

fn fresh() -> Gc {
    Gc::new_one_pass(P, D, b"coll1", 1)
}

/// `mut_dead_ignores_named`: a pack a head names stays; one nothing names (and no head holds pending) goes.
#[test]
fn a_named_pack_stays_and_an_unnamed_dead_pack_goes() {
    let mut st = Store::with_head(b"1", 5, &[pack(b"1", 2)]);
    st.m.insert(pack(b"1", 1), Obj::Plain);
    st.m.insert(pack(b"1", 2), Obj::Plain);
    let n = pass(&mut fresh(), &mut st, vec![], false);
    assert!(matches!(n, Next::Done { .. }), "{n:?}");
    assert!(st.gone(&pack(b"1", 1)), "the unnamed pack is deleted");
    assert!(!st.gone(&pack(b"1", 2)), "the named pack stays");
    assert_eq!(st.records(), 0, "the pass's own record is gone");
}

/// `mut_pass_ignores_snapshots`: a pack only a snapshot names (the volume dropped it) stays.
#[test]
fn a_pack_only_a_snapshot_names_stays() {
    let mut st = Store::with_head(b"1", 5, &[]);
    st.m.insert(pack(b"1", 1), Obj::Plain);
    st.m.insert(
        snap(b"1"),
        Obj::Snap {
            names: vec![pack(b"1", 1)],
        },
    );
    let n = pass(&mut fresh(), &mut st, vec![], false);
    assert!(matches!(n, Next::Done { .. }), "{n:?}");
    assert!(!st.gone(&pack(b"1", 1)), "a snapshot names it");
}

/// Total-wipe guard: no head yet packs: no verdict, nothing deleted; the operator's `pool_drained` lifts it.
#[test]
fn a_pool_with_packs_and_no_head_has_no_verdict_unless_drained() {
    let mut st = Store::default();
    st.m.insert(pack(b"1", 1), Obj::Plain);
    let n = pass(&mut fresh(), &mut st, vec![], false);
    assert_eq!(
        n,
        Next::NoVerdict {
            reason: Reason::TotalWipe
        }
    );
    assert!(
        st.deleted
            .iter()
            .all(|k| !k.starts_with(&[P, b"/p/"].concat())),
        "no data deleted"
    );
    assert_eq!(
        st.records(),
        0,
        "a pass with no verdict deletes its own record"
    );
    let n = pass(&mut fresh(), &mut st, vec![], true);
    assert!(matches!(n, Next::Done { .. }), "{n:?}");
    assert!(st.gone(&pack(b"1", 1)));
}

/// A LIST that fails decides nothing, and the own record goes.
#[test]
fn a_list_error_has_no_verdict_and_deletes_nothing() {
    let mut st = Store::with_head(b"1", 5, &[]);
    st.m.insert(pack(b"1", 1), Obj::Plain);
    st.list_err = Some([P, b"/h/"].concat());
    let n = pass(&mut fresh(), &mut st, vec![], false);
    assert_eq!(
        n,
        Next::NoVerdict {
            reason: Reason::ListErr
        }
    );
    assert!(!st.gone(&pack(b"1", 1)));
    assert_eq!(st.records(), 0);
}

/// `mut_pass_decides_without_own_record`: a pass whose own record is gone at the recheck deletes nothing.
#[test]
fn a_lost_own_record_deletes_nothing() {
    let mut st = Store::with_head(b"1", 5, &[]);
    st.m.insert(pack(b"1", 1), Obj::Plain);
    st.lose_own = true;
    let n = pass(&mut fresh(), &mut st, vec![], false);
    assert_eq!(
        n,
        Next::NoVerdict {
            reason: Reason::OwnRecordLost
        }
    );
    assert!(!st.gone(&pack(b"1", 1)), "no delete without the own record");
    let rec = [P, b"/gc.pass/"].concat();
    assert!(
        st.deleted.iter().all(|k| k.starts_with(&rec)),
        "only the own record is deleted: {:?}",
        st.deleted
    );
}

/// An answer that does not belong to the phase is a protocol error, not a guess.
#[test]
fn an_answer_out_of_phase_is_a_protocol_error() {
    let mut gc = fresh();
    let n = gc.step(Obs::Start {
        quarantine: vec![],
        pool_drained: false,
        buckets: 4,
    });
    assert!(matches!(n, Next::Head { .. } | Next::Get { .. }), "{n:?}");
    assert_eq!(
        gc.step(Obs::Deleted { failed: vec![] }),
        Next::NoVerdict {
            reason: Reason::Protocol
        }
    );
    // A step with no Start is a protocol error too.
    assert_eq!(
        fresh().step(Obs::Deleted { failed: vec![] }),
        Next::NoVerdict {
            reason: Reason::Protocol
        }
    );
}

/// An unreadable root decides nothing; quarantined by the operator, it holds its volume's packs and the rest of the pool is collected.
#[test]
fn a_quarantined_unreadable_root_holds_its_volumes_packs() {
    let mut st = Store::with_head(b"1", 5, &[]);
    st.m.insert(
        head(b"2"),
        Obj::Head {
            published: 5,
            names: vec![],
        },
    );
    st.m.insert(pack(b"1", 1), Obj::Plain);
    st.m.insert(pack(b"2", 1), Obj::Plain);
    st.get_err.insert(head(b"1"));
    let n = pass(&mut fresh(), &mut st, vec![], false);
    assert_eq!(
        n,
        Next::NoVerdict {
            reason: Reason::GetErr
        }
    );
    assert!(!st.gone(&pack(b"1", 1)) && !st.gone(&pack(b"2", 1)));
    let n = pass(&mut fresh(), &mut st, vec![head(b"1")], false);
    assert!(matches!(n, Next::Done { .. }), "{n:?}");
    assert!(
        !st.gone(&pack(b"1", 1)),
        "the quarantined volume's pack is held"
    );
    assert!(st.gone(&pack(b"2", 1)), "the rest of the pool is collected");
}

/// A snapshot whose tomb is persistent is removed only in a later pass in which no record open when it was first seen so is open
/// (`mut_snapshot_removed_while_record_open`); its tomb stays while the object is listed (`mut_tomb_before_object`) and goes after it.
#[test]
fn a_tombed_snapshot_goes_only_after_every_record_open_at_first_sight_has_ended() {
    let mut st = Store::with_head(b"1", 5, &[]);
    st.m.insert(snap(b"1"), Obj::Snap { names: vec![] });
    st.m.insert(tomb(b"1"), Obj::Plain);
    st.m.insert(other_rec(), Obj::Plain);
    // Volume 2's snapshot has no tomb and no incarnation tomb: its objects are live, in every pass, whatever the records (`mut_snapshot_removed_untombed`).
    st.m.insert(
        head(b"2"),
        Obj::Head {
            published: 5,
            names: vec![],
        },
    );
    st.m.insert(snap(b"2"), Obj::Snap { names: vec![] });
    let mut gc = fresh();
    for i in 0..3 {
        let n = pass(&mut gc, &mut st, vec![], false);
        assert!(matches!(n, Next::Done { .. }), "{n:?}");
        assert!(
            !st.gone(&snap(b"2")),
            "pass {i}: no tomb exists: the snapshot is live"
        );
        assert!(
            !st.gone(&snap(b"1")),
            "pass {i}: the other collector's record is open: the snapshot stays"
        );
        assert!(
            !st.gone(&tomb(b"1")),
            "pass {i}: the tomb stays while the object is listed"
        );
    }
    st.m.remove(&other_rec());
    let n = pass(&mut gc, &mut st, vec![], false);
    assert!(matches!(n, Next::Done { .. }), "{n:?}");
    assert!(
        st.gone(&snap(b"1")),
        "no record of first sight is open: removed"
    );
    assert!(
        !st.gone(&snap(b"2")),
        "the untombed snapshot is still live after the tombed one went"
    );
    assert!(
        st.gone(&tomb(b"1")),
        "the tomb follows the object in the same pass"
    );
    let order: Vec<_> = st
        .deleted
        .iter()
        .filter(|k| **k == snap(b"1") || **k == tomb(b"1"))
        .cloned()
        .collect();
    assert_eq!(
        order,
        vec![snap(b"1"), tomb(b"1")],
        "object first, then tomb"
    );
}

/// A tomb whose snapshot object is not listed is an orphan and goes.
#[test]
fn an_orphan_tomb_goes() {
    let mut st = Store::with_head(b"1", 5, &[]);
    st.m.insert(tomb(b"1"), Obj::Plain);
    let n = pass(&mut fresh(), &mut st, vec![], false);
    assert!(matches!(n, Next::Done { .. }), "{n:?}");
    assert!(st.gone(&tomb(b"1")));
}

/// `mut_inc_tomb_with_snapshots_left`: an incarnation tomb goes only in a pass whose `s/` LIST shows no key under that incarnation.
#[test]
fn an_inc_tomb_goes_only_when_no_key_of_its_incarnation_is_listed() {
    let mut st = Store::with_head(b"1", 5, &[]);
    st.m.insert(snap(b"1"), Obj::Snap { names: vec![] });
    st.m.insert(inc_tomb(b"1"), Obj::Plain);
    let n = pass(&mut fresh(), &mut st, vec![], false);
    assert!(matches!(n, Next::Done { .. }), "{n:?}");
    assert!(
        !st.gone(&inc_tomb(b"1")),
        "a snapshot of the incarnation is still listed"
    );
    st.m.remove(&snap(b"1"));
    let n = pass(&mut fresh(), &mut st, vec![], false);
    assert!(matches!(n, Next::Done { .. }), "{n:?}");
    assert!(
        st.gone(&inc_tomb(b"1")),
        "nothing of the incarnation is left"
    );
}

/// The kinds a pass reports for each delete match what it deletes.
#[test]
fn deletes_carry_their_kind() {
    let mut st = Store::with_head(b"1", 5, &[]);
    st.m.insert(pack(b"1", 1), Obj::Plain);
    let mut gc = fresh();
    let mut n = gc.step(Obs::Start {
        quarantine: vec![],
        pool_drained: false,
        buckets: 4,
    });
    let mut kinds = vec![];
    // Replay `pass` with a kind recorder.
    for _ in 0..1000 {
        match &n {
            Next::Delete { kind, .. } => kinds.push(*kind),
            Next::Done { .. } | Next::NoVerdict { .. } => break,
            _ => {}
        }
        let mut one = Store::default();
        std::mem::swap(&mut one, &mut st);
        // Drive one request through the shared answerer by running a one-step pass.
        let (obs, back) = answer(&n, one);
        st = back;
        n = gc.step(obs);
    }
    assert_eq!(kinds, vec![DelKind::Pack, DelKind::Record]);
}

fn answer(n: &Next, mut st: Store) -> (Obs, Store) {
    let obs = match n {
        Next::PutCreate { key } => {
            st.m.insert(key.clone(), Obj::Plain);
            Obs::Put {
                key: key.clone(),
                end: PutEnd::Applied,
            }
        }
        Next::List { prefix, .. } => {
            let keys =
                st.m.keys()
                    .filter(|k| k.starts_with(prefix))
                    .map(|k| Listed { key: k.clone() })
                    .collect();
            Obs::Page {
                prefix: prefix.clone(),
                keys,
                next: None,
            }
        }
        Next::Get { key } | Next::Head { key } => match st.m.get(key) {
            None => Obs::NotFound { key: key.clone() },
            Some(Obj::Head { published, names }) => Obs::Got {
                key: key.clone(),
                dec: Dec::Head {
                    rec: HeadRec {
                        inc: 1,
                        tok: 1,
                        published: *published,
                    },
                    names: names.clone(),
                    spill: None,
                },
            },
            Some(Obj::Snap { names }) => Obs::Got {
                key: key.clone(),
                dec: Dec::Snap {
                    names: names.clone(),
                },
            },
            Some(Obj::Plain) => Obs::Got {
                key: key.clone(),
                dec: Dec::Record,
            },
        },
        Next::Delete { keys, .. } => {
            for k in keys {
                st.m.remove(k);
            }
            Obs::Deleted { failed: vec![] }
        }
        _ => unreachable!(),
    };
    (obs, st)
}

fn margin_gc() -> Gc {
    Gc::new(P, D, b"coll1", 1)
}

/// `mut_pass_margin_ignored`: with the margin on (s5.2, two consecutive complete passes), a pack found dead for the first time stays, and goes in
/// the pass that finds it dead again.
#[test]
fn with_the_margin_a_pack_goes_only_in_the_second_complete_pass() {
    let mut st = Store::with_head(b"1", 5, &[]);
    st.m.insert(pack(b"1", 1), Obj::Plain);
    let mut gc = margin_gc();
    let n = pass(&mut gc, &mut st, vec![], false);
    assert!(matches!(n, Next::Done { .. }), "{n:?}");
    assert!(!st.gone(&pack(b"1", 1)), "dead once is not enough");
    let n = pass(&mut gc, &mut st, vec![], false);
    assert!(matches!(n, Next::Done { .. }), "{n:?}");
    assert!(
        st.gone(&pack(b"1", 1)),
        "dead in two consecutive passes goes"
    );
}

/// A pass that decides nothing is not a complete pass: the margin starts again after it.
#[test]
fn a_pass_with_no_verdict_between_two_resets_the_margin() {
    let mut st = Store::with_head(b"1", 5, &[]);
    st.m.insert(pack(b"1", 1), Obj::Plain);
    let mut gc = margin_gc();
    assert!(matches!(
        pass(&mut gc, &mut st, vec![], false),
        Next::Done { .. }
    ));
    st.list_err = Some([P, b"/h/"].concat());
    assert_eq!(
        pass(&mut gc, &mut st, vec![], false),
        Next::NoVerdict {
            reason: Reason::ListErr
        }
    );
    st.list_err = None;
    assert!(matches!(
        pass(&mut gc, &mut st, vec![], false),
        Next::Done { .. }
    ));
    assert!(
        !st.gone(&pack(b"1", 1)),
        "the pass after a failed one is a first pass again"
    );
    assert!(matches!(
        pass(&mut gc, &mut st, vec![], false),
        Next::Done { .. }
    ));
    assert!(st.gone(&pack(b"1", 1)));
}

/// A pack named again between the two passes stays (the margin never licenses what the current pass does not).
#[test]
fn a_pack_named_in_the_second_pass_stays_though_it_was_dead_in_the_first() {
    let mut st = Store::with_head(b"1", 5, &[]);
    st.m.insert(pack(b"1", 1), Obj::Plain);
    let mut gc = margin_gc();
    assert!(matches!(
        pass(&mut gc, &mut st, vec![], false),
        Next::Done { .. }
    ));
    st.m.insert(
        head(b"1"),
        Obj::Head {
            published: 5,
            names: vec![pack(b"1", 1)],
        },
    );
    assert!(matches!(
        pass(&mut gc, &mut st, vec![], false),
        Next::Done { .. }
    ));
    assert!(!st.gone(&pack(b"1", 1)));
}
