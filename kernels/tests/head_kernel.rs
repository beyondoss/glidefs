//! `glidefs_kernels::head_kernel` (DESIGN-v5.1 s2): the head register's `step_owned`, `step_fresh`, `create`, `delete_*`, the conflict verdicts, the
//! pending rule and the codec, called as production calls them. Each test states a theorem of the module; each mutant (`kernels/Cargo.toml`) turns at
//! least one red.
//!
//! A test cannot forge a predecessor any more than production can: a `Fresh` is made by `decode`, an `Owned` by `Owned::from_attach` (the attach path),
//! `Owned::applied` (a CAS this test applied) or an `on_conflict` adoption.

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use glidefs_kernels::head_kernel::{
    owes_restamp, Cas, Checked, Class, Conflict, FMT, Fresh, FreshEvent, Head, HeadStore, Life, Manifest, Owned, OwnedEvent, PackKey, Refusal, Reread, TOK_MAX, WIRE_LEN, Written,
    attach as adopt_read, commit_needed, create, cut_slot, decode, delete_fresh, delete_owned, encode, fence_token, is_pending, on_conflict, reread, step_fresh, step_owned, was_sent, write,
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
        holder: 0,
        class: Class::Instance,
        mark: 0,
        mark_since: 0,
        rollbacks: 0,
    }
}

/// Any read of the store: the decoder is the only way to one.
fn fresh(h: &Head) -> Fresh {
    decode(&encode(h), WIRE_LEN, true).expect("a valid head decodes")
}

fn block_on<F: Future>(f: F) -> F::Output {
    let mut f = pin!(f);
    let mut cx = Context::from_waker(Waker::noop());
    loop {
        if let Poll::Ready(v) = f.as_mut().poll(&mut cx) {
            return v;
        }
    }
}

/// A one-key head store.
struct Mock {
    head: RefCell<Option<Head>>,
    /// The next CAS answers `Ambiguous`.
    ambiguous: Cell<bool>,
    /// ... and it did not land.
    lost: Cell<bool>,
}

impl Mock {
    fn new(h: Option<Head>) -> Mock {
        Mock { head: RefCell::new(h), ambiguous: Cell::new(false), lost: Cell::new(false) }
    }
}

impl HeadStore for Mock {
    type Error = ();
    async fn read(&self) -> Result<Option<Fresh>, ()> {
        Ok(self.head.borrow().as_ref().map(fresh))
    }
    async fn cas(&self, c: &Checked) -> Result<Cas, ()> {
        let cur = *self.head.borrow();
        let ok = match cur {
            None => c.cond() == 0,
            Some(h) => h.ver == c.cond(),
        };
        if self.ambiguous.get() && self.lost.get() {
            return Ok(Cas::Ambiguous);
        }
        if ok {
            *self.head.borrow_mut() = Some(*c.head());
        }
        Ok(if !ok {
            Cas::Refused
        } else if self.ambiguous.get() {
            Cas::Ambiguous
        } else {
            Cas::Applied
        })
    }
}

/// The attach path: a read of the store this writer adopts as its own (the only way to an `Owned` but a CAS it applied or a conflict it adopted).
fn attach(h: &Head) -> Owned {
    block_on(adopt_read(&Mock::new(Some(*h)))).unwrap().expect("a head is stored")
}

/// This writer's CAS of `c` over a store holding `pred` applied: its own version.
fn landed(pred: &Head, c: &Checked) -> Owned {
    match block_on(write(&Mock::new(Some(*pred)), c)).unwrap() {
        Written::Landed(o) => o,
        Written::Refused(r) => panic!("refused, stored {r:?}"),
    }
}

fn key(h: &Head, tok: u128, seq: u64) -> PackKey {
    PackKey { vol: h.vol, inc: h.inc, tok, seq }
}

fn commit(h: &Head, held: u128, keys: Vec<PackKey>) -> OwnedEvent {
    OwnedEvent::Commit { inc: h.inc, held, manifest: Manifest::Inline(2), content_stored: true, cut: false, keys, ahead_of_disk: false }
}

fn ok(r: Result<Checked, Refusal>) -> Checked {
    r.unwrap_or_else(|e| panic!("refused {e:?}"))
}

#[test]
fn a_commit_names_the_next_slot_and_bumps_everything_once() {
    let h = head();
    let c = ok(step_owned(&attach(&h), &commit(&h, 10, vec![key(&h, 10, 4)])));
    assert_eq!(c.cond(), 5);
    let g = c.head();
    assert_eq!((g.ver, g.published, g.inc, g.tok), (6, 4, INC, 10));
    assert_eq!(g.manifest, Manifest::Inline(2));
    // The writer's next commit is conditioned on the version its own CAS wrote.
    let mine = landed(&h, &c);
    let c2 = ok(step_owned(&mine, &commit(g, 10, vec![key(g, 10, 5)])));
    assert_eq!((c2.cond(), c2.head().ver, c2.head().published), (6, 7, 5));
}

#[test]
fn a_commit_naming_a_passed_other_token_or_foreign_slot_is_refused() {
    let h = head();
    let bad = [key(&h, 10, 3), key(&h, 10, 5), key(&h, 11, 4), key(&h, 9, 4), PackKey { inc: 8, ..key(&h, 10, 4) }, PackKey { vol: 2, ..key(&h, 10, 4) }];
    for k in bad {
        assert_eq!(step_owned(&attach(&h), &commit(&h, 10, vec![k])), Err(Refusal::OutsideSlot), "{k:?}");
    }
}

#[test]
fn a_superseded_holder_is_fenced_on_every_holder_write() {
    let h = head();
    assert_eq!(step_owned(&attach(&h), &commit(&h, 9, vec![])), Err(Refusal::Fenced));
    {
        let e = FreshEvent::Resize { inc: INC, held: 9, def: 5 };
        assert_eq!(step_fresh(&fresh(&h), &e), Err(Refusal::Fenced), "{e:?}");
    }
}

#[test]
fn a_seize_needs_a_strictly_higher_token_and_keeps_the_incarnation() {
    let h = head();
    for t in [0u128, 9, 10] {
        assert_eq!(step_fresh(&fresh(&h), &FreshEvent::Seize { inc: INC, tok: t, holder: 0, class: Class::Instance, mark: 0 }), Err(Refusal::NotHigher));
    }
    let c = ok(step_fresh(&fresh(&h), &FreshEvent::Seize { inc: INC, tok: 11, holder: 0, class: Class::Instance, mark: 0 }));
    assert_eq!((c.head().tok, c.head().inc, c.head().ver, c.head().published), (11, INC, 6, 3));
    assert_eq!(c.cond(), 5);
    assert_eq!(step_fresh(&fresh(&h), &FreshEvent::Seize { inc: INC, tok: TOK_MAX, holder: 0, class: Class::Instance, mark: 0 }), Err(Refusal::BadToken));
}

#[test]
fn a_foreign_incarnation_is_refused_for_every_event_and_reread_says_lineage_lost() {
    let h = head();
    let o = [
        OwnedEvent::Commit { inc: 8, held: 10, manifest: Manifest::Inline(2), content_stored: true, cut: false, keys: vec![], ahead_of_disk: false },
        OwnedEvent::Live { inc: 8 },
    ];
    for e in o {
        assert_eq!(step_owned(&attach(&h), &e), Err(Refusal::WrongIncarnation), "{e:?}");
    }
    let f = [
        FreshEvent::Seize { inc: 8, tok: 11, holder: 0, class: Class::Instance, mark: 0 },
        FreshEvent::Claim { inc: 8, retired_def: None },
        FreshEvent::Resize { inc: 8, held: 10, def: 1 },
    ];
    for e in f {
        assert_eq!(step_fresh(&fresh(&h), &e), Err(Refusal::WrongIncarnation), "{e:?}");
    }
    assert_eq!(reread(&Some(fresh(&h)), 8), Reread::LineageLost);
    assert_eq!(reread(&Some(fresh(&h)), INC), Reread::Proceed);
    assert_eq!(reread(&None, 8), Reread::NotFound);
}

#[test]
fn purging_is_terminal_a_claim_needs_a_live_head_and_live_only_follows_creating() {
    let h = head();
    let claim = ok(step_fresh(&fresh(&h), &FreshEvent::Claim { inc: INC, retired_def: None }));
    let p = *claim.head();
    assert_eq!((p.life, p.tok, p.ver), (Life::Purging, TOK_MAX, 6));
    assert_eq!(claim.cond(), 5);
    let mine = landed(&h, &claim);
    for e in [commit(&p, 10, vec![]), OwnedEvent::Live { inc: INC }] {
        assert_eq!(step_owned(&mine, &e), Err(Refusal::Purging), "{e:?}");
    }
    for e in [
        FreshEvent::Seize { inc: INC, tok: 11, holder: 0, class: Class::Instance, mark: 0 },
        FreshEvent::Claim { inc: INC, retired_def: None },
        FreshEvent::Resize { inc: INC, held: 10, def: 1 },
    ] {
        assert_eq!(step_fresh(&fresh(&p), &e), Err(Refusal::Purging), "{e:?}");
    }
    assert_eq!(step_owned(&attach(&h), &OwnedEvent::Live { inc: INC }), Err(Refusal::BadLife));
    let c = Head { life: Life::Creating, ..h };
    assert_eq!(step_fresh(&fresh(&c), &FreshEvent::Claim { inc: INC, retired_def: None }), Err(Refusal::BadLife), "a Creating head is not claimed");
    assert_eq!(ok(step_owned(&attach(&c), &OwnedEvent::Live { inc: INC })).head().life, Life::Live);
}

#[test]
fn a_writer_changes_only_the_fields_it_owns_and_resize_never_raises_the_fence() {
    let h = Head { indexed: true, cut_hw: 9, ..head() };
    let r = ok(step_fresh(&fresh(&h), &FreshEvent::Resize { inc: INC, held: 12, def: 5 }));
    assert_eq!(*r.head(), Head { ver: 6, def: 5, ..h }, "a resize holding 12 over a stored 10 leaves the token at 10");
    let s = ok(step_fresh(&fresh(&h), &FreshEvent::Seize { inc: INC, tok: 12, holder: 0, class: Class::Instance, mark: 0 }));
    assert_eq!(*s.head(), Head { ver: 6, tok: 12, ..h });
}

#[test]
fn a_write_on_a_fresh_read_never_moves_the_chain_of_commits() {
    let h = Head { cut_hw: 2, indexed: false, ..head() };
    for e in [
        FreshEvent::Seize { inc: INC, tok: 11, holder: 0, class: Class::Instance, mark: 0 },
        FreshEvent::Claim { inc: INC, retired_def: None },
        FreshEvent::Resize { inc: INC, held: 10, def: 5 },
    ] {
        let g = *ok(step_fresh(&fresh(&h), &e)).head();
        assert_eq!((g.published, g.manifest, g.cut_hw), (h.published, h.manifest, h.cut_hw), "{e:?}");
    }
}

/// T2.2a: a cut is named by its commit's `published`, whatever the WAL counter reads; red under `mut_cut_names_by_wal_counter`.
#[test]
fn a_cuts_slot_is_its_commits_published_not_the_wal_counter() {
    let cut = |h: &Head| OwnedEvent::Commit { inc: h.inc, held: 10, manifest: h.manifest, content_stored: true, cut: true, keys: vec![], ahead_of_disk: false };
    let h = Head { cut_hw: 2, ..head() };
    let g = *ok(step_owned(&attach(&h), &cut(&h))).head();
    for wal in [0, 1, g.published, u64::MAX] {
        assert_eq!(cut_slot(g.published, wal), g.published, "wal {wal}");
    }
    assert!(g.published > h.cut_hw);
}

#[test]
fn a_cut_owns_its_commit_and_the_cut_high_water_merges_by_max() {
    let cut = |h: &Head| OwnedEvent::Commit { inc: h.inc, held: 10, manifest: h.manifest, content_stored: true, cut: true, keys: vec![], ahead_of_disk: false };
    let h = Head { cut_hw: 0, ..head() };
    let g = *ok(step_owned(&attach(&h), &cut(&h))).head();
    assert_eq!((g.published, g.cut_hw), (4, 4), "a cut with no dirty block still makes its commit");
    let h = Head { cut_hw: 9, ..head() };
    assert_eq!(ok(step_owned(&attach(&h), &cut(&h))).head().cut_hw, 9, "merge by max: a cut never lowers the high-water");
    assert_eq!(ok(step_owned(&attach(&h), &commit(&h, 10, vec![]))).head().cut_hw, 9, "a plain commit keeps it");
}

#[test]
fn a_commit_names_a_spill_only_after_its_content_is_stored() {
    let h = head();
    let mk = |stored| OwnedEvent::Commit { inc: INC, held: 10, manifest: Manifest::Spill(9), content_stored: stored, cut: false, keys: vec![], ahead_of_disk: false };
    assert_eq!(step_owned(&attach(&h), &mk(false)), Err(Refusal::NotStored));
    assert_eq!(ok(step_owned(&attach(&h), &mk(true))).head().manifest, Manifest::Spill(9));
}

#[test]
fn the_create_mints_its_own_incarnation_and_is_create_only() {
    let c = create(VOL, 9, 4, 10, Life::Creating, 100, Manifest::Inline(1), 0, Class::Instance, 0).unwrap();
    let h = c.head();
    assert_eq!((h.inc, h.ver, h.published, h.cut_hw, h.indexed), (9, 1, 0, 0, false));
    assert_eq!(c.cond(), 0);
    assert_eq!(create(VOL, 9, 4, TOK_MAX, Life::Live, 1, Manifest::Inline(1), 0, Class::Instance, 0), Err(Refusal::BadToken));
    assert_eq!(create(VOL, 9, 4, 1, Life::Purging, 1, Manifest::Inline(1), 0, Class::Instance, 0), Err(Refusal::BadLife));
}

/// Bug 23: the create's CAS carries the writer mark. Red under `mut_create_births_no_mark`.
#[test]
fn a_create_births_the_head_with_the_writer_mark() {
    let h = *create(VOL, 9, 4, 10, Life::Live, 100, Manifest::Inline(1), 0, Class::Instance, 77).unwrap().head();
    assert_eq!((h.mark, h.mark_since), (77, 1));
    let h = *create(VOL, 9, 4, 10, Life::Live, 100, Manifest::Inline(1), 0, Class::Instance, 0).unwrap().head();
    assert_eq!((h.mark, h.mark_since), (0, 0));
}

#[test]
fn a_purge_deletes_only_its_incarnation_at_its_version_and_only_a_clean_head() {
    let h = head();
    assert_eq!(delete_fresh(&fresh(&h), INC + 1, 10), Err(Refusal::WrongIncarnation));
    assert_eq!(delete_owned(&attach(&h), INC + 1, 10), Err(Refusal::WrongIncarnation));
    let dirty = Head { indexed: true, ..h };
    assert_eq!(delete_fresh(&fresh(&dirty), INC, 10), Err(Refusal::NotClean));
    let cut = Head { cut_hw: 2, ..h };
    assert_eq!(delete_owned(&attach(&cut), INC, 10), Err(Refusal::NotClean));
    assert_eq!(delete_fresh(&fresh(&h), INC, 10), Ok(5));
    assert_eq!(delete_fresh(&fresh(&h), INC, 9), Err(Refusal::Fenced), "a live head is not deleted under a token below the stored one");
    let p = Head { life: Life::Purging, tok: TOK_MAX, indexed: true, cut_hw: 2, ..h };
    assert_eq!(delete_owned(&attach(&p), INC, 0), Ok(5));
    assert_eq!(delete_fresh(&fresh(&p), INC, 0), Err(Refusal::NotClean), "a Purging head is deleted by its purge, on the version it wrote");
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
        assert_eq!(decode(&encode(&h), WIRE_LEN, true).map(|f| *f.head()), Some(h));
        assert!(decode(&encode(&h), WIRE_LEN + 1, true).is_none(), "trailing bytes");
        assert!(decode(&encode(&h), WIRE_LEN - 1, true).is_none());
        assert!(decode(&encode(&h), WIRE_LEN, false).is_none());
    }
    let mut e = encode(&head());
    e.life_tag = 2; // Purging with a token that is not MAX
    assert!(decode(&e, WIRE_LEN, true).is_none());
    let mut e = encode(&head());
    e.fmt = FMT + 1;
    assert!(decode(&e, WIRE_LEN, true).is_none());
    let mut e = encode(&head());
    e.man_tag = 2;
    assert!(decode(&e, WIRE_LEN, true).is_none());
}

/// `V_a` (the attach), `V_own` (the last write or adoption) and the stored head, run through `on_conflict`.
fn verdict(stored: Option<Head>, bytes_equal: bool, held: u128, v_own: &Head, v_a: &Head) -> (Conflict, Option<Head>) {
    let v = on_conflict(&stored.as_ref().map(fresh), bytes_equal, INC, held, &attach(v_own), &attach(v_a));
    (v.conflict, v.adopted.map(|o| *o.head()))
}

#[test]
fn a_conflict_is_classified_by_what_moved() {
    let a = head();
    assert_eq!(verdict(None, false, 10, &a, &a), (Conflict::Gone, None));
    assert_eq!(verdict(Some(a), true, 10, &a, &a), (Conflict::Adopt, Some(a)));
    assert_eq!(verdict(Some(Head { inc: 8, ..a }), false, 10, &a, &a), (Conflict::Gone, None));
    assert_eq!(verdict(Some(Head { tok: 11, ..a }), false, 10, &a, &a), (Conflict::Fenced, None));
    assert_eq!(verdict(Some(Head { tok: 11, ..a }), false, 0, &a, &a), (Conflict::HaltConflict, None), "held 0 below a stored token halts");
    // Only def / indexed / cut_hw moved: rebase, adopting the stored head.
    let moved = Head { def: 9, cut_hw: 4, ver: 6, ..a };
    assert_eq!(verdict(Some(moved), false, 10, &a, &a), (Conflict::Rebase, Some(moved)));
    // Exactly one foreign commit on V_a, nothing written since the attach: the dead predecessor's last CAS.
    let one = Head { published: 4, ver: 6, manifest: Manifest::Inline(2), ..a };
    assert_eq!(verdict(Some(one), false, 10, &a, &a), (Conflict::SlotLost, Some(one)));
    // The 0/0 caller loses its slot like any other.
    let z = Head { tok: 0, ..a };
    assert_eq!(verdict(Some(Head { published: 4, ver: 6, ..z }), false, 0, &z, &z).0, Conflict::SlotLost);
    assert_eq!(verdict(Some(Head { def: 9, ver: 6, ..z }), false, 0, &z, &z).0, Conflict::Rebase);
}

/// Red under `mut_only_last_sent_is_ours`.
#[test]
fn every_unanswered_write_of_the_writers_own_is_recognised_and_no_other() {
    let a = head();
    let first = Head { published: 4, ver: 6, manifest: Manifest::Inline(2), ..a };
    let second = Head { published: 4, ver: 6, manifest: Manifest::Inline(3), ..a };
    let sent = vec![first, second];
    assert!(was_sent(&first, &sent), "the earlier one, landing late");
    assert!(was_sent(&second, &sent));
    assert!(!was_sent(&Head { manifest: Manifest::Inline(4), ..first }, &sent), "a peer's write at the same token and slot");
    assert!(!was_sent(&Head { holder: first.holder + 1, ..first }, &sent));
    assert!(!was_sent(&first, &vec![]));
}

#[test]
fn a_manifest_that_moved_at_the_same_published_is_a_live_peer_not_a_rebase() {
    let a = head();
    let stored = Head { manifest: Manifest::Inline(2), ver: 6, ..a };
    assert_eq!(verdict(Some(stored), false, 10, &a, &a), (Conflict::LivePeer, None));
}

#[test]
fn a_foreign_commit_after_this_process_wrote_is_a_live_peer() {
    let a = head();
    // This process wrote (V_own past V_a); the stored head is one commit past V_a but is not the writer's own bytes.
    let own = Head { ver: 6, published: 4, manifest: Manifest::Inline(2), ..a };
    let stored = Head { ver: 6, published: 4, manifest: Manifest::Inline(3), ..a };
    assert_eq!(verdict(Some(stored), false, 10, &own, &a), (Conflict::LivePeer, None));
}

#[test]
fn a_second_foreign_commit_in_one_attach_is_a_live_peer_and_halts_with_nothing_adopted() {
    let a = head();
    let one = Head { published: 4, ver: 6, manifest: Manifest::Inline(2), ..a };
    assert_eq!(verdict(Some(one), false, 10, &a, &a), (Conflict::SlotLost, Some(one)));
    // After the SlotLost adoption V_own is the adopted head; V_a stays. A second foreign commit:
    let two = Head { published: 5, ver: 7, manifest: Manifest::Inline(3), ..a };
    assert_eq!(verdict(Some(two), false, 10, &one, &a), (Conflict::LivePeer, None));
}

#[test]
fn a_fresh_read_that_is_not_an_adoption_is_never_adopted() {
    let a = head();
    for (stored, held) in [(None, 10), (Some(Head { inc: 8, ..a }), 10), (Some(Head { tok: 11, ..a }), 10), (Some(Head { tok: 11, ..a }), 0)] {
        let (c, adopted) = verdict(stored, false, held, &a, &a);
        assert!(adopted.is_none(), "{c:?}");
    }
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
                            let owned_evs = [
                                commit(&h, held, vec![key(&h, held, published + 1)]),
                                OwnedEvent::Commit { inc: INC, held, manifest: Manifest::Spill(3), content_stored: false, cut: true, keys: vec![], ahead_of_disk: false },
                                OwnedEvent::Commit { inc: INC, held, manifest: Manifest::Inline(3), content_stored: false, cut: true, keys: vec![], ahead_of_disk: false },
                                OwnedEvent::Live { inc: INC },
                            ];
                            let fresh_evs = [
                                FreshEvent::Seize { inc: INC, tok: held, holder: 0, class: Class::Instance, mark: 0 },
                                FreshEvent::Claim { inc: INC, retired_def: None },
                                FreshEvent::Claim { inc: INC, retired_def: Some(99) },
                                FreshEvent::Resize { inc: INC, held, def: 1 },
                            ];
                            let mut results: Vec<(Option<&OwnedEvent>, Option<&FreshEvent>, Checked)> = vec![];
                            for e in &owned_evs {
                                if let Ok(c) = step_owned(&attach(&h), e) {
                                    results.push((Some(e), None, c));
                                }
                            }
                            for e in &fresh_evs {
                                if let Ok(c) = step_fresh(&fresh(&h), e) {
                                    results.push((None, Some(e), c));
                                }
                            }
                            for (oe, fe, c) in results {
                                let g = *c.head();
                                n += 1;
                                assert_eq!(c.cond(), h.ver);
                                assert_eq!((g.fmt, g.vol, g.inc, g.ver), (FMT, h.vol, h.inc, h.ver + 1), "{h:?} {oe:?} {fe:?}");
                                assert!(g.tok >= h.tok && g.published >= h.published && g.cut_hw >= h.cut_hw, "{h:?} {oe:?} {fe:?}");
                                assert_ne!(h.life, Life::Purging, "purging is terminal");
                                assert_eq!(g.life == Life::Purging, g.tok == TOK_MAX, "valid head {g:?}");
                                if let Some(e) = fe {
                                    assert_eq!((g.published, g.manifest, g.cut_hw), (h.published, h.manifest, h.cut_hw), "{e:?}");
                                    if !matches!(e, FreshEvent::Seize { .. } | FreshEvent::Claim { .. }) {
                                        assert_eq!(g.tok, h.tok, "{e:?} never raises the fence");
                                    }
                                    if let FreshEvent::Claim { retired_def: Some(id), .. } = e {
                                        assert_eq!(g.def, *id);
                                    } else if !matches!(e, FreshEvent::Resize { .. }) {
                                        assert_eq!(g.def, h.def);
                                    }
                                    assert_eq!(g.indexed, h.indexed);
                                    if matches!(e, FreshEvent::Claim { .. }) {
                                        assert_eq!(h.life, Life::Live, "a claim needs a live head");
                                    }
                                }
                                if let Some(OwnedEvent::Commit { keys, cut, .. }) = oe {
                                    assert_eq!(g.published, h.published + 1);
                                    if *cut {
                                        assert!(g.cut_hw >= g.published && g.cut_hw >= 1);
                                    }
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
    assert!(n > 100, "{n}");
}

#[test]
fn a_write_is_owned_only_when_it_landed() {
    let h = head();
    let c = ok(step_owned(&attach(&h), &commit(&h, 10, vec![key(&h, 10, 4)])));
    // Applied.
    let m = Mock::new(Some(h));
    let Written::Landed(o) = block_on(write(&m, &c)).unwrap() else { panic!("not landed") };
    assert_eq!(o.head(), c.head());
    // Applied but the answer was lost: the re-read is the head sent, so it landed.
    let m = Mock::new(Some(h));
    m.ambiguous.set(true);
    let Written::Landed(o) = block_on(write(&m, &c)).unwrap() else { panic!("not landed") };
    assert_eq!(o.head(), c.head());
    // Ambiguous and lost: the re-read is the old head, not ours.
    let m = Mock::new(Some(h));
    m.ambiguous.set(true);
    m.lost.set(true);
    let Written::Refused(Some(f)) = block_on(write(&m, &c)).unwrap() else { panic!("landed") };
    assert_eq!(f.head(), &h);
    // Refused: a foreign version is stored.
    let foreign = Head { ver: 6, ..h };
    let Written::Refused(Some(f)) = block_on(write(&Mock::new(Some(foreign)), &c)).unwrap() else { panic!("landed") };
    assert_eq!(f.head(), &foreign);
    // Create-only.
    let cr = create(VOL, 9, 4, 10, Life::Live, 100, Manifest::Inline(1), 0, Class::Instance, 0).unwrap();
    assert!(matches!(block_on(write(&Mock::new(None), &cr)).unwrap(), Written::Landed(_)));
    assert!(matches!(block_on(write(&Mock::new(Some(h)), &cr)).unwrap(), Written::Refused(_)));
}

#[test]
fn a_held_token_above_the_stored_one_is_a_live_peer_not_a_slot_lost_or_a_rebase() {
    let a = head();
    let one = Head { published: 4, ver: 6, manifest: Manifest::Inline(2), ..a };
    assert_eq!(verdict(Some(one), false, 11, &a, &a), (Conflict::LivePeer, None));
    let moved = Head { def: 9, ver: 6, ..a };
    assert_eq!(verdict(Some(moved), false, 11, &a, &a), (Conflict::LivePeer, None));
}

// ---- the writer mark (bug 22) -----------------------------------------------------------------------------------------------------

fn marked(id: u128) -> Head {
    Head { mark: id, mark_since: 5, ..head() }
}

#[test]
fn a_seize_never_overwrites_a_foreign_mark() {
    // `thm_a_seize_never_overwrites_a_foreign_mark` (red: mut_seize_overwrites_foreign_mark).
    let e = FreshEvent::Seize { inc: INC, tok: 11, holder: 0, class: Class::Instance, mark: 9 };
    assert_eq!(step_fresh(&fresh(&marked(7)), &e), Err(Refusal::MarkHeld));
    // The owner's own id, or no mark at all, is admitted.
    assert_eq!(ok(step_fresh(&fresh(&marked(9)), &e)).head().mark, 9);
    assert_eq!(ok(step_fresh(&fresh(&marked(7)), &FreshEvent::Seize { inc: INC, tok: 11, holder: 0, class: Class::Instance, mark: 0 })).head().mark, 7);
}

#[test]
fn a_seize_sets_its_mark_at_the_version_it_wrote() {
    // `thm_a_seize_sets_its_mark`, and the equal-token same-holder seize writes only when it carries a new mark.
    let e = FreshEvent::Seize { inc: INC, tok: 10, holder: 0, class: Class::Instance, mark: 9 };
    let c = ok(step_fresh(&fresh(&head()), &e));
    assert_eq!((c.head().mark, c.head().mark_since, c.head().ver, c.head().tok), (9, 6, 6, 10));
    assert_eq!(step_fresh(&fresh(&marked(9)), &e), Err(Refusal::NotHigher), "the owner's re-attach writes nothing");
    let none = FreshEvent::Seize { inc: INC, tok: 10, holder: 0, class: Class::Instance, mark: 0 };
    assert_eq!(step_fresh(&fresh(&head()), &none), Err(Refusal::NotHigher));
}

#[test]
fn a_clear_leaves_no_mark_and_keeps_the_chain() {
    // `thm_a_clear_leaves_no_mark` (red: mut_clear_keeps_mark); a clear is fenced like a resize.
    let c = ok(step_fresh(&fresh(&marked(9)), &FreshEvent::Clear { inc: INC, held: 10 }));
    assert_eq!((c.head().mark, c.head().mark_since, c.head().published, c.head().tok, c.head().ver), (0, 0, 3, 10, 6));
    assert_eq!(step_fresh(&fresh(&marked(9)), &FreshEvent::Clear { inc: INC, held: 9 }), Err(Refusal::Fenced));
}

fn rb(mark: u128, since: u64) -> FreshEvent {
    FreshEvent::Rollback { inc: INC, mark, since }
}

#[test]
fn a_rollback_that_names_another_writer_attach_is_refused() {
    // `thm_a_rollback_named_before_a_later_attach_is_refused` (red: mut_rollback_ignores_name).
    for (mark, since) in [(8, 5), (9, 4)] {
        assert_eq!(step_fresh(&fresh(&marked(9)), &rb(mark, since)), Err(Refusal::MarkMoved));
    }
}

#[test]
fn a_later_attach_of_the_same_cache_gets_its_own_name() {
    // `thm_a_seize_sets_its_mark` (red: mut_seize_keeps_mark_since): the rollback named before this attach is refused after it. A replay carries
    // no mark (0); a create retry carries its own.
    let h = marked(9);
    for mark in [0, 9] {
        let c = ok(step_fresh(&fresh(&h), &FreshEvent::Seize { inc: INC, tok: h.tok + 1, holder: h.holder, class: h.class, mark }));
        assert_eq!((c.head().mark, c.head().mark_since), (9, h.ver + 1));
        assert_eq!(step_fresh(&fresh(c.head()), &rb(9, h.mark_since)), Err(Refusal::MarkMoved));
    }
}

#[test]
fn a_restamp_gives_the_writer_a_new_name_and_nothing_else() {
    // `thm_a_rollback_named_before_a_restamp_is_refused` (red: mut_restamp_keeps_name), `lemma_an_owed_restamp_is_admitted`.
    let h = marked(9);
    let ev = FreshEvent::Restamp { inc: INC, held: h.tok, mark: h.mark, since: h.mark_since };
    let c = ok(step_fresh(&fresh(&h), &ev));
    assert_eq!(*c.head(), Head { ver: h.ver + 1, mark_since: h.ver + 1, ..h });
    assert_eq!(step_fresh(&fresh(c.head()), &rb(h.mark, h.mark_since)), Err(Refusal::MarkMoved));
    // Landed once: the same event again finds the name moved. A head with no mark and a fenced writer owe nothing either.
    assert_eq!(step_fresh(&fresh(c.head()), &ev), Err(Refusal::MarkMoved));
    assert_eq!(step_fresh(&fresh(&head()), &ev), Err(Refusal::NoMark));
    assert_eq!(step_fresh(&fresh(&Head { tok: h.tok + 1, ..h }), &ev), Err(Refusal::Fenced));
}

#[test]
fn an_open_that_left_the_name_standing_owes_a_restamp() {
    // `owes_restamp` (red: mut_reopen_owes_nothing).
    assert!(owes_restamp(9, 5, 9, 5));
    for (found, now) in [((0, 0), (0, 0)), ((0, 0), (9, 5)), ((9, 5), (9, 7)), ((9, 5), (0, 0))] {
        assert!(!owes_restamp(found.0, found.1, now.0, now.1), "{found:?} {now:?}");
    }
}

#[test]
fn a_rollback_clears_the_mark_and_counts() {
    // `thm_a_rollback_clears_the_mark_and_is_counted` (red: mut_rollback_keeps_mark, mut_rollback_not_counted).
    let c = ok(step_fresh(&fresh(&marked(9)), &rb(9, 5)));
    assert_eq!((c.head().mark, c.head().rollbacks, c.head().tok, c.head().published), (0, 1, 11, 3));
    assert_eq!(step_fresh(&fresh(&head()), &rb(9, 5)), Err(Refusal::NoMark));
    let full = Head { rollbacks: u64::MAX, ..marked(9) };
    assert_eq!(step_fresh(&fresh(&full), &rb(9, 5)), Err(Refusal::RollbacksFull));
}

#[test]
fn a_rollback_fences_the_prior_writer() {
    // `thm_a_rollback_fences_the_prior_writer` (red: mut_rollback_no_fence): the writer that held the token before the rollback is `Fenced` at its next
    // commit or clear, wherever it runs.
    let c = ok(step_fresh(&fresh(&marked(9)), &rb(9, 5)));
    let after = fresh(c.head());
    assert_eq!(step_fresh(&after, &FreshEvent::Clear { inc: INC, held: 10 }), Err(Refusal::Fenced));
    assert_eq!(step_fresh(&after, &FreshEvent::Resize { inc: INC, held: 10, def: 1 }), Err(Refusal::Fenced));
    let top = Head { tok: TOK_MAX - 1, ..marked(9) };
    assert_eq!(step_fresh(&fresh(&top), &rb(9, 5)), Err(Refusal::BadToken));
}

#[test]
fn the_mark_survives_the_codec_and_a_commit() {
    let h = Head { rollbacks: 3, ..marked(9) };
    assert_eq!(*fresh(&h).head(), h);
    let c = ok(step_owned(&attach(&h), &commit(&h, 10, vec![])));
    assert_eq!((c.head().mark, c.head().mark_since, c.head().rollbacks), (9, 5, 3));
}

/// The mark a commit leaves (`commit_mark_spec`), and the seize that takes a behind mark back. Red under `mut_publish_ahead_unmarked`.
#[test]
fn a_commit_ahead_of_the_disk_marks_the_writer_behind() {
    use glidefs_kernels::head_kernel::behind_mark;
    let h = marked(9);
    let Manifest::Inline(cid) = h.manifest else { panic!("an inline head") };
    let mine = attach(&h);
    let commit = |ahead_of_disk| OwnedEvent::Commit { inc: h.inc, held: h.tok, manifest: h.manifest, content_stored: true, cut: false, keys: vec![], ahead_of_disk };
    assert_eq!(behind_mark(9), 8);
    assert_eq!((behind_mark(8), behind_mark(1), behind_mark(0)), (8, 1, 0));
    assert_eq!(ok(step_owned(&mine, &commit(false))).head().mark, 9);
    assert_eq!(ok(step_owned(&mine, &commit(true))).head().mark, 8);
    // Marking is a change: the commit is written even over the same manifest; once marked it says nothing new.
    assert!(commit_needed(&mine, cid, false, h.tok, true));
    assert!(!commit_needed(&mine, cid, false, h.tok, false));
    assert!(!commit_needed(&attach(&marked(8)), cid, false, h.tok, true));
    let seize = FreshEvent::Seize { inc: INC, tok: 11, holder: 0, class: Class::Instance, mark: 9 };
    assert_eq!(ok(step_fresh(&fresh(&marked(8)), &seize)).head().mark, 9);
    assert_eq!(step_fresh(&fresh(&marked(7)), &seize), Err(Refusal::MarkHeld));
}
