//! `glidefs_kernels::head_kernel`, the head register's transitions, over every register and event of a small domain (two nonces, four gens,
//! two leases, windows up to 3 including inverted ones, `n`/`k` of 0..=3 and `u64::MAX`, two manifests) and over long pseudo-random runs.
//! Each test states a theorem of the module; each mutant (`mut_head_*`, `kernels/Cargo.toml`) turns at least one of them red.

use glidefs_kernels::head_kernel::{Event, Head, Life, Out, Reg, Resolve, Reread, Verdict, fence_token, is_pending, reread, resolve};

/// The step on an incarnation whose record is absent.
fn step(r: Reg, e: Event) -> Out {
    glidefs_kernels::head_kernel::step(r, e)
}

const NONCES: [u128; 2] = [1, 2];
const MANS: [u128; 2] = [10, 12];

fn heads() -> Vec<Head> {
    let mut v = vec![];
    for nonce in NONCES {
        for generation in 0..4u64 {
            for lease in 0..2u64 {
                let token = fence_token(generation, lease);
                for life in [Life::Attached, Life::Asleep] {
                    for published in 0..4u64 {
                        for reserved in 0..4u64 {
                            for man in MANS {
                                v.push(Head { nonce, token, life, def: 7, man, published, reserved });
                            }
                        }
                    }
                }
            }
        }
    }
    v
}

fn ok_heads() -> Vec<Head> {
    heads().into_iter().filter(|h| h.published <= h.reserved).collect()
}

fn regs() -> Vec<Reg> {
    let mut v = vec![Reg::Absent];
    v.extend(heads().into_iter().map(Reg::Present));
    v
}

fn amounts() -> [u64; 5] {
    [0, 1, 2, 3, u64::MAX]
}

fn events(hs: &[Head]) -> Vec<Event> {
    let mut v = vec![];
    for nonce in NONCES {
        for generation in 0..5u64 {
            for lease in 0..2u64 {
                let token = fence_token(generation, lease);
                v.push(Event::Create { draw: nonce, caller_inc: 0, token, def: 7, man: 10 });
                for (published, reserved) in [(0, 0), (1, 2), (3, 3), (3, 1)] {
                    v.push(Event::Rebase { nonce, token, man: 11, published, reserved });
                }
                v.push(Event::Seize { nonce, token });
                for n in amounts() {
                    v.push(Event::Reserve { nonce, token, k: n });
                    for man in MANS {
                        v.push(Event::Publish { nonce, token, n, man });
                        v.push(Event::Sleep { nonce, token, n, man });
                    }
                }
            }
        }
    }
    v.extend(hs.iter().step_by(7).map(|&seen| Event::Delete { seen }));
    v
}

fn nonce(ev: &Event) -> u128 {
    match *ev {
        Event::Create { draw: nonce, .. } | Event::Rebase { nonce, .. } | Event::Seize { nonce, .. } | Event::Reserve { nonce, .. } | Event::Publish { nonce, .. } | Event::Sleep { nonce, .. } => nonce,
        Event::Delete { seen } => seen.nonce,
    }
}

fn fence(ev: &Event) -> u128 {
    match *ev {
        Event::Create { token, .. } | Event::Rebase { token, .. } | Event::Seize { token, .. } | Event::Reserve { token, .. } | Event::Publish { token, .. } | Event::Sleep { token, .. } => token,
        Event::Delete { seen } => seen.token,
    }
}

fn holder_write(ev: &Event) -> bool {
    matches!(ev, Event::Reserve { .. } | Event::Publish { .. } | Event::Sleep { .. } | Event::Rebase { .. })
}

fn each(mut f: impl FnMut(Reg, Event)) {
    let hs = heads();
    let evs = events(&hs);
    for r in regs() {
        for e in &evs {
            f(r, *e);
        }
    }
}

/// Every refusal changes nothing.
#[test]
fn a_refusal_changes_nothing() {
    each(|r, e| {
        let o = step(r, e);
        if o.v != Verdict::Ok {
            assert_eq!(o.reg, r, "{r:?} {e:?}");
        }
    });
}

/// Fence (`mut_head_publish_admits_older_gen`, `mut_head_fence_ignores_lease`): a holder write whose token is not the head's is refused.
#[test]
fn a_superseded_holder_is_refused() {
    each(|r, e| {
        if let Reg::Present(h) = r {
            if holder_write(&e) && nonce(&e) == h.nonce && fence(&e) != h.token {
                let o = step(r, e);
                assert_ne!(o.v, Verdict::Ok, "{h:?} {e:?}");
                assert_eq!(o.reg, r);
            }
        }
    });
}

/// Monotone (`mut_head_seize_admits_lower`, `mut_head_reserve_shrinks`): from a head with an ordered window, a step to a head keeps the
/// incarnation and never lowers token, published or reserved.
#[test]
fn gen_published_and_reserved_never_decrease() {
    each(|r, e| {
        if let Reg::Present(h) = r {
            if h.published > h.reserved {
                return;
            }
            if let Reg::Present(h2) = step(r, e).reg {
                assert_eq!(h2.nonce, h.nonce, "{h:?} {e:?}");
                assert!(h2.token >= h.token && h2.published >= h.published && h2.reserved >= h.reserved, "{h:?} {e:?} -> {h2:?}");
            }
        }
    });
}

/// Window (`mut_head_publish_past_window`): the window is ordered after every step from an ordered one.
#[test]
fn the_window_stays_ordered() {
    each(|r, e| {
        let ordered = match r {
            Reg::Absent => true,
            Reg::Present(h) => h.published <= h.reserved,
        };
        if ordered {
            if let Reg::Present(h2) = step(r, e).reg {
                assert!(h2.published <= h2.reserved, "{r:?} {e:?} -> {h2:?}");
            }
        }
    });
}

/// Window (`mut_head_publish_past_window`): an admitted publish is the holder's, on an attached head, and names the next `n` packs inside the window.
#[test]
fn a_publish_names_only_the_holders_window() {
    each(|r, e| {
        if let (Reg::Present(h), Event::Publish { token, n, man, .. }) = (r, e) {
            let o = step(r, e);
            if o.v == Verdict::Ok {
                assert_eq!(token, h.token);
                assert_eq!(h.life, Life::Attached);
                assert!(u128::from(h.published) + u128::from(n) <= u128::from(h.reserved), "{h:?} {e:?}");
                let Reg::Present(h2) = o.reg else { panic!() };
                assert_eq!((h2.published, h2.token, h2.man), (h.published + n, h.token, man));
            }
        }
    });
}

/// Seize (`mut_head_seize_admits_lower`, `mut_head_seize_admits_equal`, `mut_head_seize_keeps_window`): the gen rises strictly and the old
/// holder's window closes.
#[test]
fn a_seize_raises_the_gen_and_closes_the_window() {
    each(|r, e| {
        if let (Reg::Present(h), Event::Seize { token, .. }) = (r, e) {
            let o = step(r, e);
            if o.v == Verdict::Ok {
                assert!(token > h.token, "{h:?} {e:?}");
                let Reg::Present(h2) = o.reg else { panic!() };
                assert_eq!((h2.token, h2.life), (token, Life::Attached));
                assert_eq!(h2.published, h2.reserved);
            }
        }
    });
}

/// Sleep (`mut_head_sleep_keeps_window`): the holder's last publish closes its window and leaves the volume asleep.
#[test]
fn a_sleep_closes_the_window() {
    each(|r, e| {
        if let (Reg::Present(h), Event::Sleep { n, .. }) = (r, e) {
            let o = step(r, e);
            if o.v == Verdict::Ok {
                assert!(u128::from(h.published) + u128::from(n) <= u128::from(h.reserved));
                let Reg::Present(h2) = o.reg else { panic!() };
                assert_eq!((h2.published, h2.reserved, h2.life), (h2.reserved, h.reserved, Life::Asleep));
            }
        }
    });
}

/// An asleep head moves only by a seize or a delete (`mut_head_publish_while_asleep`).
#[test]
fn an_asleep_head_is_frozen() {
    each(|r, e| {
        if let Reg::Present(h) = r {
            if h.life == Life::Asleep && holder_write(&e) {
                assert_ne!(step(r, e).v, Verdict::Ok, "{h:?} {e:?}");
            }
        }
    });
}

/// A head with an inverted window serves nothing but its delete (`mut_head_corrupt_head_serves`).
#[test]
fn a_corrupt_head_serves_nothing() {
    each(|r, e| {
        if let Reg::Present(h) = r {
            if h.published > h.reserved && !matches!(e, Event::Delete { .. } | Event::Create { .. } ) {
                assert_ne!(step(r, e).v, Verdict::Ok, "{h:?} {e:?}");
            }
        }
    });
}

/// Create is create-only (`mut_head_create_overwrites`) and makes an empty head carrying the creator's nonce and fence.
#[test]
fn a_create_is_create_only_and_makes_an_empty_head() {
    each(|r, e| {
        if let Event::Create { draw: nonce, token, .. } = e {
            let o = step(r, e);
            match r {
                Reg::Present(_) => {
                    assert_eq!(o.v, Verdict::Exists);
                    assert_eq!(o.reg, r);
                }
                Reg::Absent => {
                    assert_eq!(o.v, Verdict::Ok);
                    let Reg::Present(h) = o.reg else { panic!() };
                    assert_eq!((h.nonce, h.token, h.life, h.published, h.reserved), (nonce, token, Life::Attached, 0, 0));
                }
            }
        }
    });
}

/// Delete is conditional on the head read (`mut_head_delete_unconditional`).
#[test]
fn a_delete_removes_exactly_the_head_read() {
    each(|r, e| {
        if let Event::Delete { seen } = e {
            let o = step(r, e);
            if o.v == Verdict::Ok {
                assert_eq!(r, Reg::Present(seen));
                assert_eq!(o.reg, Reg::Absent);
            }
            if r == Reg::Present(seen) {
                assert_eq!(o.v, Verdict::Ok, "liveness: the head read is deleted");
            }
            if let Reg::Present(h) = r {
                if h != seen {
                    assert_eq!(o.reg, r);
                    assert_eq!(o.v, if h.nonce != seen.nonce { Verdict::WrongIncarnation } else { Verdict::Changed });
                }
            }
        }
    });
}

/// Incarnation (`mut_head_ignores_nonce`): an event naming another incarnation is refused, and after a delete every event that is not a
/// create is refused.
#[test]
fn a_deleted_or_replaced_incarnation_refuses_the_old_nonce() {
    each(|r, e| {
        if matches!(e, Event::Create { .. }) {
            return;
        }
        match r {
            Reg::Absent => {
                let o = step(r, e);
                assert_eq!((o.v, o.reg), (Verdict::Gone, Reg::Absent));
            }
            Reg::Present(h) if h.nonce != nonce(&e) => {
                let o = step(r, e);
                assert_ne!(o.v, Verdict::Ok, "{h:?} {e:?}");
                assert_eq!(o.reg, r);
            }
            _ => {}
        }
    });
    for h in heads() {
        let gone = step(Reg::Present(h), Event::Delete { seen: h }).reg;
        assert_eq!(gone, Reg::Absent);
        for e in [Event::Seize { nonce: h.nonce, token: fence_token(9, 0) }, Event::Publish { nonce: h.nonce, token: h.token, n: 0, man: 1 }] {
            assert_eq!(step(gone, e).v, Verdict::Gone);
        }
    }
}

/// Resolve (`mut_head_resolve_adopts_foreign`): landed only when the register is what the write would have made, retried only when it is what
/// was read.
#[test]
fn a_resolve_adopts_only_what_landed() {
    let rs: Vec<Reg> = regs().into_iter().step_by(11).collect();
    for &seen in &rs {
        for &intended in &rs {
            for &now in &rs {
                match resolve(seen, intended, now) {
                    Resolve::Landed => assert_eq!(now, intended),
                    Resolve::Retry => assert!(now == seen && now != intended),
                    Resolve::Lost => assert!(now != seen && now != intended),
                }
            }
        }
    }
}

/// Liveness (`mut_head_asleep_never_seized`, `mut_head_delete_refuses_corrupt`): every refusal has its cure. A higher seize admits a writer on
/// any head (asleep included) and its next write is admitted; a reserve widens the window to what a publish needs; a corrupt head is deleted;
/// a delete then a create make a new incarnation.
#[test]
fn every_refusal_has_a_cure() {
    for h in ok_heads() {
        let r = Reg::Present(h);
        let t = fence_token(9, 5);
        let s = step(r, Event::Seize { nonce: h.nonce, token: t });
        assert_eq!(s.v, Verdict::Ok, "{h:?}");
        assert_eq!(step(s.reg, Event::Publish { nonce: h.nonce, token: t, n: 0, man: 1 }).v, Verdict::Ok);
        assert_eq!(step(s.reg, Event::Reserve { nonce: h.nonce, token: t, k: 2 }).v, Verdict::Ok);
        if h.life == Life::Attached {
            let held = Event::Reserve { nonce: h.nonce, token: h.token, k: 3 };
            let o = step(r, held);
            assert_eq!(o.v, Verdict::Ok);
            let p = Event::Publish { nonce: h.nonce, token: h.token, n: 3, man: 1 };
            assert_eq!(step(o.reg, p).v, Verdict::Ok);
        }
        let created = step(step(r, Event::Delete { seen: h }).reg, Event::Create { draw: 99, caller_inc: 0, token: fence_token(0, 0), def: 7, man: 10 });
        assert_eq!(created.v, Verdict::Ok);
    }
    for h in heads().into_iter().filter(|h| h.published > h.reserved) {
        assert_eq!(step(Reg::Present(h), Event::Delete { seen: h }).v, Verdict::Ok, "a corrupt head is deleted: {h:?}");
    }
    // A write by the holder, inside the window and the seq space, is admitted.
    for h in ok_heads().into_iter().filter(|h| h.life == Life::Attached) {
        let n = h.reserved - h.published;
        for e in [
            Event::Publish { nonce: h.nonce, token: h.token, n, man: 1 },
            Event::Sleep { nonce: h.nonce, token: h.token, n, man: 1 },
            Event::Reserve { nonce: h.nonce, token: h.token, k: 1 },
        ] {
            assert_eq!(step(Reg::Present(h), e).v, Verdict::Ok, "{h:?} {e:?}");
        }
    }
}

/// Over long runs of pseudo-random events from a head: token, published and reserved never fall while the register holds the incarnation (no
/// create of it), the window stays ordered, and a holder whose gen the head passed is refused at every later step.
#[test]
fn over_long_runs_the_floor_holds_and_a_superseded_holder_stays_refused() {
    let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut next = |m: u64| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x % m
    };
    for _ in 0..300 {
        let n0: u128 = 1;
        let mut reg = Reg::Present(Head { nonce: n0, token: fence_token(3, 0), life: Life::Attached, def: 7, man: 10, published: 0, reserved: 0 });
        let (mut g, mut p, mut rs) = (fence_token(3, 0), 0, 0);
        for _ in 0..200 {
            let token = fence_token(next(8), next(2));
            let k = next(4);
            let e = match next(7) {
                0 => Event::Seize { nonce: n0, token },
                1 | 2 => Event::Reserve { nonce: n0, token, k },
                3 | 4 => Event::Publish { nonce: n0, token, n: k, man: next(9) as u128 },
                5 => Event::Sleep { nonce: n0, token, n: k, man: 3 },
                _ => Event::Create { draw: 2, caller_inc: 1, token, def: 1, man: 1 },
            };
            let was = reg;
            reg = step(reg, e).reg;
            if let Reg::Present(h) = reg {
                if h.nonce == n0 {
                    assert!(h.token >= g && h.published >= p && h.reserved >= rs && h.published <= h.reserved, "{was:?} {e:?} -> {h:?}");
                    (g, p, rs) = (h.token, h.published, h.reserved);
                }
            }
            if let Reg::Present(h) = reg {
                if h.nonce == n0 {
                    for old in 0..h.token.min(40) {
                        for ev in [Event::Reserve { nonce: n0, token: old, k: 0 }, Event::Publish { nonce: n0, token: old, n: 0, man: 1 }] {
                            assert_ne!(step(reg, ev).v, Verdict::Ok, "superseded {old}: {h:?}");
                        }
                    }
                }
            }
        }
    }
}

/// The token is the composite (`mut_head_token_gen_only`): distinct (generation, lease) pairs are distinct tokens, and a same-generation re-fork
/// on the same node (a higher lease revision) seizes and fences its predecessor.
#[test]
fn a_same_generation_refork_is_a_distinct_holder_and_fences_its_predecessor() {
    for g1 in 0..4u64 {
        for l1 in 0..4u64 {
            for g2 in 0..4u64 {
                for l2 in 0..4u64 {
                    assert_eq!(fence_token(g1, l1) == fence_token(g2, l2), (g1, l1) == (g2, l2));
                }
            }
        }
    }
    for g in 0..4u64 {
        let old = fence_token(g, 1);
        let new = fence_token(g, 2);
        let head = Reg::Present(Head { nonce: 1, token: old, life: Life::Attached, def: 7, man: 10, published: 0, reserved: 2 });
        let seized = step(head, Event::Seize { nonce: 1, token: new });
        assert_eq!(seized.v, Verdict::Ok, "the re-fork seizes at gen {g}");
        let late = step(seized.reg, Event::Publish { nonce: 1, token: old, n: 1, man: 11 });
        assert_ne!(late.v, Verdict::Ok, "the predecessor is fenced at gen {g}");
        assert_eq!(late.reg, seized.reg);
    }
}

/// Matrix L4/W5 (`mut_head_seize_keeps_window`, `mut_head_sleep_keeps_window`): after a seize or a sleep, no seq the old holder could have PUT
/// (below the old `reserved`) is pending under its token or a lower one, in any incarnation: a late PUT is garbage on arrival.
#[test]
fn a_late_put_is_never_named() {
    each(|r, e| {
        let Reg::Present(h) = r else { return };
        if !matches!(e, Event::Seize { .. } | Event::Sleep { .. }) || nonce(&e) != h.nonce {
            return;
        }
        let o = step(r, e);
        if let (Verdict::Ok, Reg::Present(h2)) = (o.v, o.reg) {
            for s in 0..h.reserved {
                for n in NONCES {
                    for t in [h.token, 0, h.token.saturating_sub(1)] {
                        assert!(!is_pending(&h2, n, t, s), "{h:?} {e:?} -> {h2:?} key ({n},{t},{s})");
                    }
                }
            }
        }
    });
}

/// D15 (`mut_head_pending_ignores_nonce`, `mut_higher_tok_reads_dead`): pending = of the head's incarnation AND (token above the head's, OR equal
/// with seq at or above `published`); a key of another incarnation or a lower token is not. A publish names each seq of its range once.
#[test]
fn pending_fails_closed_and_a_publish_names_each_seq_once() {
    for h in ok_heads() {
        for n in NONCES {
            for t in [h.token.saturating_sub(1), h.token, h.token + 1, fence_token(9, 9)] {
                for s in 0..6 {
                    let want = n == h.nonce && (t > h.token || (t == h.token && s >= h.published));
                    assert_eq!(is_pending(&h, n, t, s), want, "{h:?} ({n},{t},{s})");
                }
            }
        }
        let e = Event::Publish { nonce: h.nonce, token: h.token, n: h.reserved - h.published, man: 1 };
        if let (Verdict::Ok, Reg::Present(h2)) = (step(Reg::Present(h), e).v, step(Reg::Present(h), e).reg) {
            for s in h.published..h.reserved {
                assert!(is_pending(&h, h.nonce, h.token, s) && !is_pending(&h2, h.nonce, h.token, s));
            }
        }
    }
}

/// D15 (`mut_rebase_overwrites_window`): every writer merges the window counters by max: a rebase with a stale view never lowers them, and
/// raises each to the larger of the head's and its view.
#[test]
fn a_rebase_merges_the_window_counters_by_max() {
    for h in ok_heads() {
        for (p, r) in [(0, 0), (1, 2), (3, 3), (0, 3), (2, 2)] {
            let o = step(Reg::Present(h), Event::Rebase { nonce: h.nonce, token: h.token, man: 5, published: p, reserved: r });
            let Reg::Present(h2) = o.reg else { panic!() };
            assert_eq!(o.v, if h.life == Life::Attached { Verdict::Ok } else { Verdict::NotAttached });
            if o.v == Verdict::Ok {
                assert_eq!((h2.published, h2.reserved, h2.man), (h.published.max(p), h.reserved.max(r), 5), "{h:?} view ({p},{r})");
            }
        }
    }
}

/// Matrix L1: of two racing seizes only the higher token is the holder after, in either order.
#[test]
fn of_two_racing_seizes_only_the_higher_holds() {
    for h in ok_heads().into_iter().step_by(3) {
        for ta in [h.token, h.token + 1, h.token + 5, 0] {
            for tb in [h.token, h.token + 1, h.token + 5, 0] {
                let a = Event::Seize { nonce: h.nonce, token: ta };
                let b = Event::Seize { nonce: h.nonce, token: tb };
                let tok = |r: Reg| match r { Reg::Present(x) => x.token, _ => panic!() };
                let ab = tok(step(step(Reg::Present(h), a).reg, b).reg);
                let ba = tok(step(step(Reg::Present(h), b).reg, a).reg);
                assert_eq!(ab, ta.max(tb).max(h.token), "{h:?} {ta} {tb}");
                assert_eq!(ba, ab);
            }
        }
    }
}

/// D19 (`mut_create_takes_caller_inc`): the create mints the nonce itself. The head's nonce is the create's draw whatever incarnation the
/// command carried, so a redelivered create (carrying a dead incarnation) makes a NEW incarnation; and over any run the dead incarnation's
/// events stay refused, however many creates carry its nonce.
#[test]
fn a_create_mints_its_nonce_and_a_dead_incarnation_is_never_revived() {
    for carried in [0u128, 1, 2, 77] {
        let o = step(Reg::Absent, Event::Create { draw: 5, caller_inc: carried, token: fence_token(0, 0), def: 7, man: 10 });
        let Reg::Present(h) = o.reg else { panic!() };
        assert_eq!(h.nonce, 5, "the nonce is the draw, not the carried {carried}");
    }
    let mut x: u64 = 0x1234_5678_9ABC_DEF1;
    let mut next = |m: u64| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x % m
    };
    for _ in 0..300 {
        let mut reg = Reg::Absent;
        let mut dead: Vec<u128> = vec![];
        let mut fresh: u128 = 100;
        for _ in 0..200 {
            let n = 100 + next(4) as u128;
            let token = fence_token(next(4), next(2));
            let e = match (next(6), reg) {
                (0 | 1, _) => {
                    fresh += 1;
                    // the redelivered command carries a dead incarnation (or any); the draw is fresh
                    let carried = if dead.is_empty() { n } else { dead[next(dead.len() as u64) as usize] };
                    Event::Create { draw: fresh, caller_inc: carried, token, def: 7, man: 10 }
                }
                (2, Reg::Present(h)) => Event::Delete { seen: h },
                (3, _) => Event::Seize { nonce: n, token },
                (4, _) => Event::Reserve { nonce: n, token, k: 1 },
                _ => Event::Publish { nonce: n, token, n: 1, man: 3 },
            };
            if let (Event::Delete { seen }, Reg::Present(_)) = (e, reg) {
                dead.push(seen.nonce);
            }
            let was = reg;
            let o = step(reg, e);
            if let Reg::Present(h) = o.reg {
                assert!(!dead.contains(&h.nonce) || matches!(was, Reg::Present(w) if w.nonce == h.nonce && !matches!(e, Event::Delete { .. })), "revived {h:?} after {e:?}");
            }
            reg = o.reg;
        }
    }
}

/// WrongIncarnation, every event kind but a create (liveness): the register is untouched, the re-read answers `LineageLost` (or `NotFound` over
/// an empty register), and an event retargeted at the head's incarnation is not refused as `WrongIncarnation` again.
#[test]
fn a_reread_cures_a_wrong_incarnation_for_every_event_kind() {
    for h in ok_heads().into_iter().step_by(13) {
        let other = h.nonce + 1;
        let evs = [
            Event::Seize { nonce: other, token: h.token + 1 },
            Event::Reserve { nonce: other, token: h.token, k: 1 },
            Event::Publish { nonce: other, token: h.token, n: 0, man: 1 },
            Event::Sleep { nonce: other, token: h.token, n: 0, man: 1 },
            Event::Delete { seen: Head { nonce: other, ..h } },
            Event::Rebase { nonce: other, token: h.token, man: 1, published: 0, reserved: 0 },
        ];
        for e in evs {
            let o = step(Reg::Present(h), e);
            assert_eq!((o.v, o.reg), (Verdict::WrongIncarnation, Reg::Present(h)), "{e:?}");
            assert_eq!(reread(&o.reg, other), Reread::LineageLost);
            assert_eq!(reread(&o.reg, h.nonce), Reread::Proceed);
            assert_eq!(reread(&Reg::Absent, other), Reread::NotFound);
            let retargeted = match e {
                Event::Seize { token, .. } => Event::Seize { nonce: h.nonce, token },
                Event::Reserve { token, k, .. } => Event::Reserve { nonce: h.nonce, token, k },
                Event::Publish { token, n, man, .. } => Event::Publish { nonce: h.nonce, token, n, man },
                Event::Sleep { token, n, man, .. } => Event::Sleep { nonce: h.nonce, token, n, man },
                Event::Delete { seen } => Event::Delete { seen: Head { nonce: h.nonce, ..seen } },
                Event::Rebase { token, man, published, reserved, .. } => Event::Rebase { nonce: h.nonce, token, man, published, reserved },
                Event::Create { .. } => unreachable!(),
            };
            assert_ne!(step(Reg::Present(h), retargeted).v, Verdict::WrongIncarnation, "{retargeted:?}");
        }
    }
}
