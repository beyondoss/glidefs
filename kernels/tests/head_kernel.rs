//! `glidefs_kernels::head_kernel` (DESIGN-v5 s2): the head register's one `step`, `create`, `delete`, the conflict verdicts, the pending rule and
//! the codec, called as production calls them. Each test states a theorem of the module; each mutant (`kernels/Cargo.toml`) turns at least one red.

use glidefs_kernels::head_kernel::{
    Checked, Conflict, FMT, Head, HeadEvent, Life, Manifest, OwnView, PackKey, Refusal, Reread, TOK_MAX, WIRE_LEN, Writer, create, decode, delete, encode,
    fence_token, is_pending, on_conflict, reread, step,
};

const VOL: u128 = 1;
const INC: u128 = 7;

fn head() -> Head {
    Head {
        fmt: FMT,
        vol: VOL,
        inc: INC,
        ver: 5,
        tok: 10,
        life: Life::Live,
        def: 100,
        published: 3,
        cut_hw: 0,
        indexed: false,
        manifest: Manifest::Inline(1),
    }
}

fn w(h: &Head) -> Writer {
    Writer { own_ver: h.ver }
}

fn key(h: &Head, tok: u128, seq: u64) -> PackKey {
    PackKey { vol: h.vol, inc: h.inc, tok, seq }
}

fn commit(h: &Head, held: u128, keys: Vec<PackKey>) -> HeadEvent {
    HeadEvent::Commit { inc: h.inc, held, manifest: Manifest::Inline(2), content_stored: true, cut_hw: 0, keys }
}

fn ok(r: Result<Checked, Refusal>) -> Checked {
    r.unwrap_or_else(|e| panic!("refused {e:?}"))
}

#[test]
fn a_commit_names_the_next_slot_and_bumps_everything_once() {
    let h = head();
    let c = ok(step(w(&h), &h, &commit(&h, 10, vec![key(&h, 10, 4)])));
    assert_eq!(c.cond, 5);
    assert_eq!(c.head.ver, 6);
    assert_eq!(c.head.published, 4);
    assert_eq!(c.head.inc, INC);
    assert_eq!(c.head.tok, 10);
    assert_eq!(c.head.manifest, Manifest::Inline(2));
}

#[test]
fn a_commit_naming_a_passed_other_token_or_foreign_slot_is_refused() {
    let h = head();
    let bad = [key(&h, 10, 3), key(&h, 10, 5), key(&h, 11, 4), key(&h, 9, 4), PackKey { inc: 8, ..key(&h, 10, 4) }, PackKey { vol: 2, ..key(&h, 10, 4) }];
    for k in bad {
        assert_eq!(step(w(&h), &h, &commit(&h, 10, vec![k])), Err(Refusal::OutsideSlot), "{k:?}");
    }
}

#[test]
fn a_superseded_holder_is_fenced_on_every_holder_write() {
    let h = head();
    let evs = [
        commit(&h, 9, vec![]),
        HeadEvent::Claim { inc: INC, held: 9 },
        HeadEvent::Resize { inc: INC, held: 9, def: 5 },
        HeadEvent::Promote { inc: INC, held: 9 },
    ];
    for e in evs {
        assert_eq!(step(w(&h), &h, &e), Err(Refusal::Fenced), "{e:?}");
    }
}

#[test]
fn a_write_conditioned_on_a_head_the_writer_did_not_write_or_adopt_is_stale() {
    let h = head();
    let behind = Writer { own_ver: 4 };
    assert_eq!(step(behind, &h, &commit(&h, 10, vec![])), Err(Refusal::Stale));
    assert_eq!(step(behind, &h, &HeadEvent::Seize { inc: INC, tok: 11 }), Err(Refusal::Stale));
    assert_eq!(delete(behind, &h, INC), Err(Refusal::Stale));
}

#[test]
fn a_seize_needs_a_strictly_higher_token_and_keeps_the_incarnation() {
    let h = head();
    for t in [0u128, 9, 10] {
        assert_eq!(step(w(&h), &h, &HeadEvent::Seize { inc: INC, tok: t }), Err(Refusal::NotHigher));
    }
    let c = ok(step(w(&h), &h, &HeadEvent::Seize { inc: INC, tok: 11 }));
    assert_eq!((c.head.tok, c.head.inc, c.head.ver, c.head.published), (11, INC, 6, 3));
    assert_eq!(step(w(&h), &h, &HeadEvent::Seize { inc: INC, tok: TOK_MAX }), Err(Refusal::BadToken));
}

#[test]
fn a_foreign_incarnation_is_refused_for_every_event_and_reread_says_lineage_lost() {
    let h = head();
    let evs = [
        HeadEvent::Commit { inc: 8, held: 10, manifest: Manifest::Inline(2), content_stored: true, cut_hw: 0, keys: vec![] },
        HeadEvent::Seize { inc: 8, tok: 11 },
        HeadEvent::Claim { inc: 8, held: 10 },
        HeadEvent::Resize { inc: 8, held: 10, def: 1 },
        HeadEvent::Promote { inc: 8, held: 10 },
        HeadEvent::Live { inc: 8 },
    ];
    for e in evs {
        assert_eq!(step(w(&h), &h, &e), Err(Refusal::WrongIncarnation), "{e:?}");
    }
    assert_eq!(reread(&Some(h), 8), Reread::LineageLost);
    assert_eq!(reread(&Some(h), INC), Reread::Proceed);
    assert_eq!(reread(&None, 8), Reread::NotFound);
}

#[test]
fn purging_is_terminal_and_live_only_follows_creating() {
    let h = head();
    let p = ok(step(w(&h), &h, &HeadEvent::Claim { inc: INC, held: 10 })).head;
    assert_eq!((p.life, p.tok), (Life::Purging, TOK_MAX));
    let wp = w(&p);
    for e in [
        commit(&p, 10, vec![]),
        HeadEvent::Seize { inc: INC, tok: 11 },
        HeadEvent::Claim { inc: INC, held: TOK_MAX },
        HeadEvent::Resize { inc: INC, held: 10, def: 1 },
        HeadEvent::Promote { inc: INC, held: 10 },
        HeadEvent::Live { inc: INC },
    ] {
        assert_eq!(step(wp, &p, &e), Err(Refusal::Purging), "{e:?}");
    }
    assert_eq!(step(w(&h), &h, &HeadEvent::Live { inc: INC }), Err(Refusal::BadLife));
    let c = Head { life: Life::Creating, ..h };
    assert_eq!(ok(step(w(&c), &c, &HeadEvent::Live { inc: INC })).head.life, Life::Live);
}

#[test]
fn a_writer_changes_only_the_fields_it_owns() {
    let h = Head { indexed: true, cut_hw: 9, ..head() };
    let r = ok(step(w(&h), &h, &HeadEvent::Resize { inc: INC, held: 10, def: 5 })).head;
    assert_eq!(r, Head { ver: 6, def: 5, ..h });
    let p = ok(step(w(&h), &h, &HeadEvent::Promote { inc: INC, held: 10 })).head;
    assert_eq!(p, Head { ver: 6, ..h });
    let s = ok(step(w(&h), &h, &HeadEvent::Seize { inc: INC, tok: 12 })).head;
    assert_eq!(s, Head { ver: 6, tok: 12, ..h });
}

#[test]
fn the_cut_high_water_merges_by_max() {
    let h = Head { cut_hw: 5, ..head() };
    for (ev_hw, want) in [(3u64, 5u64), (5, 5), (8, 8)] {
        let e = HeadEvent::Commit { inc: INC, held: 10, manifest: Manifest::Inline(2), content_stored: true, cut_hw: ev_hw, keys: vec![] };
        assert_eq!(ok(step(w(&h), &h, &e)).head.cut_hw, want);
    }
}

#[test]
fn a_commit_names_a_spill_only_after_its_content_is_stored() {
    let h = head();
    let mk = |stored| HeadEvent::Commit { inc: INC, held: 10, manifest: Manifest::Spill(9), content_stored: stored, cut_hw: 0, keys: vec![] };
    assert_eq!(step(w(&h), &h, &mk(false)), Err(Refusal::NotStored));
    assert_eq!(ok(step(w(&h), &h, &mk(true))).head.manifest, Manifest::Spill(9));
}

#[test]
fn the_create_mints_its_own_incarnation() {
    let h = create(VOL, 9, 4, 10, Life::Creating, 100, Manifest::Inline(1)).unwrap();
    assert_eq!((h.inc, h.ver, h.published, h.cut_hw, h.indexed), (9, 1, 0, 0, false));
    assert_eq!(create(VOL, 9, 4, TOK_MAX, Life::Live, 1, Manifest::Inline(1)), Err(Refusal::BadToken));
    assert_eq!(create(VOL, 9, 4, 1, Life::Purging, 1, Manifest::Inline(1)), Err(Refusal::BadLife));
}

#[test]
fn a_purge_deletes_only_its_incarnation_at_its_version_and_only_a_clean_head() {
    let h = head();
    assert_eq!(delete(w(&h), &h, INC + 1), Err(Refusal::WrongIncarnation));
    let dirty = Head { indexed: true, ..h };
    assert_eq!(delete(w(&dirty), &dirty, INC), Err(Refusal::NotClean));
    let cut = Head { cut_hw: 2, ..h };
    assert_eq!(delete(w(&cut), &cut, INC), Err(Refusal::NotClean));
    assert_eq!(delete(w(&h), &h, INC), Ok(5));
    let p = Head { life: Life::Purging, tok: TOK_MAX, indexed: true, cut_hw: 2, ..h };
    assert_eq!(delete(w(&p), &p, INC), Ok(5));
}

#[test]
fn a_key_is_pending_by_incarnation_and_token_order() {
    let h = head();
    assert!(is_pending(&h, &key(&h, 10, 3)));
    assert!(is_pending(&h, &key(&h, 10, 9)));
    assert!(!is_pending(&h, &key(&h, 10, 2)));
    assert!(is_pending(&h, &key(&h, 11, 0)), "a higher token is a seize not yet read: pending");
    assert!(!is_pending(&h, &key(&h, 9, 99)), "a lower token is a superseded holder's late PUT");
    assert!(!is_pending(&h, &PackKey { inc: 8, ..key(&h, 10, 9) }));
    assert!(!is_pending(&h, &PackKey { vol: 2, ..key(&h, 10, 9) }));
}

#[test]
fn the_codec_roundtrips_and_refuses_trailing_bytes_bad_crc_and_incoherent_heads() {
    for h in [head(), Head { life: Life::Creating, manifest: Manifest::Spill(3), indexed: true, ..head() }, Head { life: Life::Purging, tok: TOK_MAX, ..head() }] {
        assert_eq!(decode(&encode(&h), WIRE_LEN, true), Some(h));
        assert_eq!(decode(&encode(&h), WIRE_LEN + 1, true), None, "trailing bytes");
        assert_eq!(decode(&encode(&h), WIRE_LEN - 1, true), None);
        assert_eq!(decode(&encode(&h), WIRE_LEN, false), None);
    }
    let mut e = encode(&head());
    e.life_tag = 2; // Purging with a token that is not MAX
    assert_eq!(decode(&e, WIRE_LEN, true), None);
    let mut e = encode(&head());
    e.fmt = FMT + 1;
    assert_eq!(decode(&e, WIRE_LEN, true), None);
    let mut e = encode(&head());
    e.man_tag = 2;
    assert_eq!(decode(&e, WIRE_LEN, true), None);
}

fn own(h: &Head) -> OwnView {
    OwnView { published: h.published, manifest: h.manifest }
}

#[test]
fn a_conflict_is_classified_by_what_moved() {
    let mine = head();
    let s = |h: Head, eq, held, used| on_conflict(&Some(h), eq, INC, held, &own(&mine), used);
    assert_eq!(on_conflict(&None, false, INC, 10, &own(&mine), false), Conflict::Gone);
    assert_eq!(s(mine, true, 10, false), Conflict::Adopt);
    assert_eq!(s(Head { inc: 8, ..mine }, false, 10, false), Conflict::Gone);
    assert_eq!(s(Head { tok: 11, ..mine }, false, 10, false), Conflict::Fenced);
    assert_eq!(s(Head { tok: 11, ..mine }, false, 0, false), Conflict::HaltConflict, "held 0 below a stored token halts");
    // Only def / indexed / cut_hw moved: rebase.
    assert_eq!(s(Head { def: 9, cut_hw: 4, ver: 6, ..mine }, false, 10, false), Conflict::Rebase);
    // The manifest moved at the same published: another writer committed.
    assert_eq!(s(Head { manifest: Manifest::Inline(2), ..mine }, false, 10, false), Conflict::SlotLost);
    // A foreign commit: published moved.
    assert_eq!(s(Head { published: 4, ..mine }, false, 10, false), Conflict::SlotLost);
    // Held 0 at stored token 0 (the 0/0 caller) loses its slot like any other: it does not halt.
    let z = Head { tok: 0, ..mine };
    assert_eq!(on_conflict(&Some(Head { published: 4, ..z }), false, INC, 0, &own(&z), false), Conflict::SlotLost);
    assert_eq!(on_conflict(&Some(Head { def: 9, ..z }), false, INC, 0, &own(&z), false), Conflict::Rebase);
}

#[test]
fn a_second_slot_lost_in_one_attach_halts() {
    let mine = head();
    let moved = Head { published: 4, ..mine };
    assert_eq!(on_conflict(&Some(moved), false, INC, 10, &own(&mine), false), Conflict::SlotLost);
    assert_eq!(on_conflict(&Some(moved), false, INC, 10, &own(&mine), true), Conflict::HaltSecondSlotLost);
}

#[test]
fn the_fence_token_is_the_composite_of_generation_and_lease() {
    assert!(fence_token(1, 2) > fence_token(1, 1), "a same-generation re-fork outranks its predecessor");
    assert!(fence_token(2, 0) > fence_token(1, 9));
    assert_ne!(fence_token(1, 2), fence_token(2, 1));
}

/// Every event over a small domain of heads: the invariants of the module hold for each admitted write.
#[test]
fn every_admitted_write_keeps_the_invariants() {
    let lives = [Life::Creating, Life::Live, Life::Purging];
    let mut n = 0;
    for life in lives {
        for tok in [0u128, 5, 10, TOK_MAX] {
            if (life == Life::Purging) != (tok == TOK_MAX) {
                continue;
            }
            for published in [0u64, 3] {
                for cut_hw in [0u64, 4] {
                    for indexed in [false, true] {
                        let h = Head { life, tok, published, cut_hw, indexed, ..head() };
                        for held in [0u128, 4, 5, 10, 11] {
                            let evs = [
                                commit(&h, held, vec![key(&h, held, published + 1)]),
                                HeadEvent::Commit { inc: INC, held, manifest: Manifest::Spill(3), content_stored: false, cut_hw: 2, keys: vec![] },
                                HeadEvent::Seize { inc: INC, tok: held },
                                HeadEvent::Claim { inc: INC, held },
                                HeadEvent::Resize { inc: INC, held, def: 1 },
                                HeadEvent::Promote { inc: INC, held },
                                HeadEvent::Live { inc: INC },
                            ];
                            for e in evs {
                                for own_ver in [h.ver, h.ver + 1] {
                                    let r = step(Writer { own_ver }, &h, &e);
                                    if own_ver != h.ver {
                                        assert_eq!(r, Err(Refusal::Stale), "{h:?} {e:?}");
                                        continue;
                                    }
                                    let Ok(c) = r else { continue };
                                    let g = c.head;
                                    n += 1;
                                    assert_eq!(c.cond, h.ver);
                                    assert_eq!((g.fmt, g.vol, g.inc, g.ver), (FMT, h.vol, h.inc, h.ver + 1), "{h:?} {e:?}");
                                    assert!(g.tok >= h.tok && g.published >= h.published && g.cut_hw >= h.cut_hw, "{h:?} {e:?}");
                                    assert_ne!(h.life, Life::Purging, "purging is terminal");
                                    assert_eq!(g.life == Life::Purging, g.tok == TOK_MAX, "valid head {g:?}");
                                    if !matches!(e, HeadEvent::Commit { .. }) {
                                        assert_eq!((g.published, g.manifest, g.cut_hw), (h.published, h.manifest, h.cut_hw));
                                    }
                                    if !matches!(e, HeadEvent::Resize { .. }) {
                                        assert_eq!(g.def, h.def);
                                    }
                                    if !matches!(e, HeadEvent::Promote { .. }) {
                                        assert_eq!(g.indexed, h.indexed);
                                    }
                                    if let HeadEvent::Commit { keys, .. } = &e {
                                        for k in keys {
                                            assert!(is_pending(&h, k), "{h:?} {k:?}");
                                            assert_eq!((k.seq, k.tok), (g.published, g.tok));
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    assert!(n > 100, "{n}");
}
