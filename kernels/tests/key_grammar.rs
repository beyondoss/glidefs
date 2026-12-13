//! `glidefs_kernels::key_grammar`: the builders and the parser agree, and the purge gate refuses what only GC removes. Each mutant of
//! `key_grammar` goes red here (`cargo test -p glidefs-kernels --features <m> --test key_grammar`).

use glidefs_kernels::key_grammar::{Fam, KeyArgs, build, parse};
use glidefs_kernels::purge_gate::{purge_gate, purge_gate_in};

const P: &[u8] = b"db/exports/pool";
const D: &[u8] = b"db";

const INC: u128 = 0x0123_4567_89ab_cdef_0123_4567_89ab_cdef;
const TOK: u128 = 0x5;

fn args<'a>(fam: Fam, vol: &'a [u8], x: &'a [u8]) -> KeyArgs<'a> {
    KeyArgs {
        fam,
        h: 0x00ab,
        vol,
        inc: 0,
        tok: 0,
        seq: 0,
        cid: 0,
        x,
    }
}

fn text(a: &KeyArgs) -> String {
    String::from_utf8(build(P, D, a)).unwrap()
}

/// Every family: the text is the one the layout names, and `parse` reads it back to the same fields.
#[test]
fn every_family_builds_and_parses_back() {
    let h = "00ab";
    let inc = "0123456789abcdef0123456789abcdef";
    let tok = "00000000000000000000000000000005";
    let seq = "00000000000000000007";
    let cases: Vec<(KeyArgs, String)> = vec![
        (
            args(Fam::Head, b"vol", b""),
            format!("db/exports/pool/h/{h}/vol"),
        ),
        (
            KeyArgs {
                inc: INC,
                tok: TOK,
                seq: 7,
                cid: 0xab,
                ..args(Fam::Pack, b"vol", b"")
            },
            format!("db/exports/pool/p/{h}/vol/{inc}/{tok}/{seq}.00000000000000ab"),
        ),
        (
            KeyArgs {
                inc: INC,
                tok: TOK,
                seq: 7,
                cid: 0xab,
                ..args(Fam::Spill, b"vol", b"")
            },
            format!("db/exports/pool/m/{h}/vol/{inc}/{tok}/{seq}.00000000000000ab"),
        ),
        (
            KeyArgs {
                inc: INC,
                seq: 7,
                ..args(Fam::Snap, b"vol", b"")
            },
            format!("db/exports/pool/s/{h}/vol/{inc}/{seq}"),
        ),
        (
            KeyArgs {
                inc: INC,
                seq: 7,
                ..args(Fam::Tomb, b"vol", b"")
            },
            format!("db/exports/pool/s/{h}/vol/{inc}/{seq}.tomb"),
        ),
        (
            KeyArgs {
                inc: INC,
                ..args(Fam::IncTomb, b"vol", b"")
            },
            format!("db/exports/pool/s/{h}/vol/{inc}.purged"),
        ),
        (
            KeyArgs {
                inc: INC,
                seq: 7,
                ..args(Fam::Owner, b"vol", b"cap-a")
            },
            format!("db/exports/pool/so/{h}/vol/{inc}/cap-a/{seq}"),
        ),
        (
            KeyArgs {
                inc: INC,
                ..args(Fam::OwnerClosed, b"vol", b"cap-a")
            },
            format!("db/exports/pool/so/{h}/vol/{inc}/cap-a/closed"),
        ),
        (
            KeyArgs {
                h: 0,
                ..args(Fam::Manifest, b"", b"bases/ubuntu")
            },
            "db/exports/pool/manifests/bases/ubuntu".to_string(),
        ),
        (
            KeyArgs {
                h: 0,
                ..args(Fam::Chunk, b"", b"0001/00000000000000ab.pack")
            },
            "db/exports/pool/chunks/0001/00000000000000ab.pack".to_string(),
        ),
        (
            KeyArgs {
                h: 0,
                inc: INC,
                seq: 3,
                ..args(Fam::GcPass, b"", b"coll-1")
            },
            format!("db/exports/pool/gc.pass/coll-1/{inc}/00000000000000000003"),
        ),
        (
            KeyArgs {
                h: 0,
                ..args(Fam::GcLease, b"", b"")
            },
            "db/exports/pool/gc.lease".to_string(),
        ),
        (
            KeyArgs {
                h: 0,
                ..args(Fam::StorePair, b"", b"")
            },
            "db/exports/pool/store.pair".to_string(),
        ),
        (
            KeyArgs {
                h: 0,
                inc: INC,
                seq: 7,
                ..args(Fam::Ix, b"vol", b"")
            },
            format!("db/ix/vol/{inc}/{seq}"),
        ),
        (
            KeyArgs {
                h: 0,
                ..args(Fam::Image, b"", b"ubuntu")
            },
            "db/index/images/ubuntu.json".to_string(),
        ),
    ];
    for (a, want) in &cases {
        let got = text(a);
        assert_eq!(&got, want, "{:?}", a.fam);
        let r = parse(P, D, got.as_bytes());
        assert_eq!(r.fam, a.fam, "{got}");
        assert_eq!(
            (r.h, r.inc, r.tok, r.seq, r.cid),
            (a.h, a.inc, a.tok, a.seq, a.cid),
            "{got}"
        );
        assert_eq!(r.vol_of(got.as_bytes()), a.vol, "{got}");
        assert_eq!(r.x_of(got.as_bytes()), a.x, "{got}");
    }
    // No two keys share a text.
    let texts: std::collections::HashSet<_> = cases.iter().map(|(a, _)| text(a)).collect();
    assert_eq!(texts.len(), cases.len());
}

/// A snapshot, its tomb and the incarnation tomb are three families, never one (`mut_classify_ignores_suffix`,
/// `mut_inc_tomb_parses_as_snapshot`).
#[test]
fn a_tomb_is_not_a_snapshot_and_the_incarnation_tomb_is_neither() {
    let snap = text(&KeyArgs {
        inc: INC,
        seq: 7,
        ..args(Fam::Snap, b"vol", b"")
    });
    let tomb = text(&KeyArgs {
        inc: INC,
        seq: 7,
        ..args(Fam::Tomb, b"vol", b"")
    });
    let inc_tomb = text(&KeyArgs {
        inc: INC,
        ..args(Fam::IncTomb, b"vol", b"")
    });
    assert_eq!(parse(P, D, snap.as_bytes()).fam, Fam::Snap);
    assert_eq!(parse(P, D, tomb.as_bytes()).fam, Fam::Tomb);
    assert_eq!(parse(P, D, inc_tomb.as_bytes()).fam, Fam::IncTomb);
}

/// Two incarnations of one volume have different pack keys, and the parser tells them apart (`mut_nonce_dropped_from_key`).
#[test]
fn the_incarnation_is_part_of_a_pack_key() {
    let a = KeyArgs {
        inc: 1,
        tok: TOK,
        seq: 7,
        cid: 9,
        ..args(Fam::Pack, b"vol", b"")
    };
    let b = KeyArgs {
        inc: 2,
        ..KeyArgs {
            inc: 1,
            tok: TOK,
            seq: 7,
            cid: 9,
            ..args(Fam::Pack, b"vol", b"")
        }
    };
    let (ta, tb) = (text(&a), text(&b));
    assert_ne!(ta, tb);
    assert_eq!(parse(P, D, ta.as_bytes()).inc, 1);
    assert_eq!(parse(P, D, tb.as_bytes()).inc, 2);
    let s = KeyArgs {
        inc: 5,
        tok: 6,
        seq: 7,
        cid: 9,
        ..args(Fam::Spill, b"vol", b"")
    };
    assert_eq!(parse(P, D, text(&s).as_bytes()).inc, 5);
}

/// What is not exactly a key of the layout is `Foreign`: a wrong width, an upper-case digit, a `seq` past `u64`, too many or too few segments,
/// another prefix.
#[test]
fn what_is_not_a_key_is_foreign() {
    let inc = "0123456789abcdef0123456789abcdef";
    let tok = "00000000000000000000000000000005";
    let good =
        format!("db/exports/pool/p/00ab/vol/{inc}/{tok}/00000000000000000007.00000000000000ab");
    assert_eq!(parse(P, D, good.as_bytes()).fam, Fam::Pack);
    for bad in [
        format!("db/exports/pool/p/00AB/vol/{inc}/{tok}/00000000000000000007.00000000000000ab"),
        format!("db/exports/pool/p/00ab/vol/{inc}/{tok}/00000000000000000007.00000000000000AB"),
        format!("db/exports/pool/p/00ab/vol/{inc}/{tok}/0000000000000000007.00000000000000ab"),
        format!("db/exports/pool/p/00ab/vol/{inc}/{tok}/99999999999999999999.00000000000000ab"),
        format!("db/exports/pool/p/00ab/vol/{inc}/{tok}/00000000000000000007-00000000000000ab"),
        format!("db/exports/pool/p/0ab/vol/{inc}/{tok}/00000000000000000007.00000000000000ab"),
        format!("db/exports/pool/p/00ab//{inc}/{tok}/00000000000000000007.00000000000000ab"),
        format!(
            "db/exports/pool/p/00ab/vol/{inc}/{tok}/00000000000000000007.00000000000000ab/extra"
        ),
        format!("db/exports/pool/p/00ab/vol/{inc}/00000000000000000007.00000000000000ab"),
        format!("db/exports/pool/x/00ab/vol/{inc}/{tok}/00000000000000000007.00000000000000ab"),
        format!("other/exports/pool/p/00ab/vol/{inc}/{tok}/00000000000000000007.00000000000000ab"),
        format!("db/exports/other/p/00ab/vol/{inc}/{tok}/00000000000000000007.00000000000000ab"),
        "db/exports/pool/manifests/".to_string(),
        "db/exports/pool/gc.lease/x".to_string(),
        "db/exports/pool".to_string(),
        String::new(),
    ] {
        assert_eq!(parse(P, D, bad.as_bytes()).fam, Fam::Foreign, "{bad}");
    }
    // `seq` at the top of `u64` is a key; one past it is not.
    let top =
        format!("db/exports/pool/p/00ab/vol/{inc}/{tok}/18446744073709551615.00000000000000ab");
    assert_eq!(parse(P, D, top.as_bytes()).seq, u64::MAX);
    let over =
        format!("db/exports/pool/p/00ab/vol/{inc}/{tok}/18446744073709551616.00000000000000ab");
    assert_eq!(parse(P, D, over.as_bytes()).fam, Fam::Foreign);
}

/// The numbers survive at their extremes.
#[test]
fn the_extremes_round_trip() {
    let a = KeyArgs {
        h: u16::MAX,
        inc: u128::MAX,
        tok: u128::MAX,
        seq: u64::MAX,
        cid: u64::MAX,
        ..args(Fam::Pack, b"v", b"")
    };
    let t = text(&a);
    let r = parse(P, D, t.as_bytes());
    assert_eq!(
        (r.fam, r.h, r.inc, r.tok, r.seq, r.cid),
        (
            Fam::Pack,
            u16::MAX,
            u128::MAX,
            u128::MAX,
            u64::MAX,
            u64::MAX
        )
    );
    let z = KeyArgs {
        h: 0,
        ..args(Fam::Pack, b"v", b"")
    };
    let r = parse(P, D, text(&z).as_bytes());
    assert_eq!(
        (r.fam, r.h, r.inc, r.tok, r.seq, r.cid),
        (Fam::Pack, 0, 0, 0, 0, 0)
    );
}

/// A purge refuses a pack, a spill, a chunk and a snapshot object (the object, its tomb, the incarnation tomb) of any pool, and deletes the
/// other families' keys and every key it deleted before the new layout (`mut_purge_gate_admits_packs`, `mut_purge_deletes_snapshot_object`, `mut_purge_refuses_manifest`, `mut_purge_shape_omits_owners`, `mut_shape_drops_manifest_bases`).
#[test]
fn the_purge_gate_refuses_what_only_gc_removes() {
    let key = |fam: Fam, p: &[u8], d: &[u8]| {
        String::from_utf8(build(
            p,
            d,
            &KeyArgs {
                inc: INC,
                tok: TOK,
                seq: 7,
                cid: 9,
                ..args(fam, b"vol", b"owner")
            },
        ))
        .unwrap()
    };
    for pool in ["pool", "other-pool", "chunks"] {
        let p = format!("db/exports/{pool}");
        for fam in [Fam::Pack, Fam::Spill, Fam::Snap, Fam::Tomb, Fam::IncTomb] {
            let k = key(fam, p.as_bytes(), D);
            assert!(purge_gate("db", &k).is_none(), "{fam:?} {k}");
        }
        let chunk = format!("{p}/chunks/0001/00000000000000ab.pack");
        assert!(purge_gate("db", &chunk).is_none(), "{chunk}");
        for fam in [Fam::Image, Fam::Manifest] {
            let k = key(fam, p.as_bytes(), D);
            assert!(purge_gate("db", &k).is_some(), "{fam:?} {k}");
        }
        // The new layout's head, owner markers and index entries are not deleted by today's purge: refused until the wiring narrows the gate.
        for fam in [Fam::Head, Fam::Owner, Fam::OwnerClosed, Fam::Ix] {
            let k = key(fam, p.as_bytes(), D);
            assert!(purge_gate("db", &k).is_none(), "{fam:?} {k}");
        }
    }
    // Before the new layout.
    for k in [
        "db/exports/pool/manifests/vol",
        "db/exports/pool/manifests/bases/vol",
        "db/exports/pool/snapshots/vol/00000000000000000007",
        "db/exports/pool/snapshot-owners/vol/cap-a/00000000000000000007",
        "db/exports/vol/export.json",
        "db/exports/chunks/export.json",
        "db/index/snapshots/vol@1",
        "db/index/images/vol.json",
    ] {
        assert!(purge_gate("db", k).is_some(), "{k}");
    }
}

/// A purge deletes only the shapes today's deleters name: a key the grammar does not know, outside `{db}/`, or of a near shape is refused
/// (`mut_purge_admits_foreign`).
#[test]
fn the_purge_gate_refuses_a_key_it_does_not_know() {
    for k in [
        "db/zzz/unknown",
        "db/unknown",
        "other/exports/pool/manifests/vol",
        "dbx/exports/pool/manifests/vol",
        "db",
        "db/",
        "",
        "db/exports/pool/unknown/vol",
        "db/exports/pool/gc.lease",
        "db/exports/pool/store.pair",
        "db/exports/pool/gc.pass/coll/00000000000000000000000000000001/00000000000000000001",
        "db/exports/pool/manifests/",
        "db/exports//manifests/vol",
        "db/exports/pool/snapshots/vol",
        "db/exports/pool/snapshots/vol//7",
        "db/exports/pool/snapshots/vol/a/b/c",
        "db/exports/pool/vol/export.json/x",
        "db/index/images/.json",
        "db/index/images/vol",
        "db/index/images/a/vol.json",
        "db/index/other/vol",
        "db/index/snapshots/",
        "db/ix/vol/0123456789abcdef0123456789abcdef/00000000000000000007",
    ] {
        assert!(purge_gate("db", k).is_none(), "{k}");
    }
}

/// A purge of one incarnation lists and deletes its owner markers and index entries, and nothing else under the pool: never a snapshot object,
/// its tomb, the incarnation tomb, a pack, a spill, a head or a manifest (`mut_purge_deletes_snapshot_object`; the liveness partner: the owner
/// markers and index entries ARE admitted, so a purge can finish).
#[test]
fn an_incarnation_purge_deletes_owner_markers_and_index_entries_and_no_snapshot_object() {
    let key = |fam: Fam| {
        String::from_utf8(build(
            P,
            D,
            &KeyArgs {
                inc: INC,
                tok: TOK,
                seq: 7,
                cid: 9,
                ..args(fam, b"vol", b"owner")
            },
        ))
        .unwrap()
    };
    for fam in [Fam::Owner, Fam::OwnerClosed, Fam::Ix] {
        let k = key(fam);
        assert!(
            purge_gate_in("db", "db/exports/pool", &k).is_some(),
            "{fam:?} {k}"
        );
    }
    for fam in [
        Fam::Snap,
        Fam::Tomb,
        Fam::IncTomb,
        Fam::Pack,
        Fam::Spill,
        Fam::Head,
        Fam::Manifest,
    ] {
        let k = key(fam);
        assert!(
            purge_gate_in("db", "db/exports/pool", &k).is_none(),
            "{fam:?} {k}"
        );
    }
    // Another pool's owner marker is not this store's: the pool prefix is the store's own.
    let other = String::from_utf8(build(
        b"db/exports/other",
        D,
        &KeyArgs {
            inc: INC,
            seq: 7,
            ..args(Fam::Owner, b"vol", b"owner")
        },
    ))
    .unwrap();
    assert!(
        purge_gate_in("db", "db/exports/pool", &other).is_none(),
        "{other}"
    );
}
