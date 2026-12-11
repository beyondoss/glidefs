//! `glidefs_kernels::head_kernel`, the head register's transitions, over every register and event of a small domain (two nonces, four gens,
//! two leases, windows up to 3 including inverted ones, `n`/`k` of 0..=3 and `u64::MAX`, two manifests) and over long pseudo-random runs.
//! Each test states a theorem of the module; each mutant (`mut_head_*`, `kernels/Cargo.toml`) turns at least one of them red.

use glidefs_kernels::head_kernel::{Event, Head, Life, Reg, Resolve, Verdict, resolve, step};

const NONCES: [u128; 2] = [1, 2];
const MANS: [u128; 2] = [10, 12];

fn heads() -> Vec<Head> {
    let mut v = vec![];
    for nonce in NONCES {
        for generation in 0..4u64 {
            for lease in 0..2u64 {
                for life in [Life::Attached, Life::Asleep] {
                    for published in 0..4u64 {
                        for reserved in 0..4u64 {
                            for man in MANS {
                                v.push(Head { nonce, generation, lease, life, def: 7, man, published, reserved });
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
                v.push(Event::Create { nonce, generation, lease, def: 7, man: 10 });
                v.push(Event::Seize { nonce, generation, lease });
                for n in amounts() {
                    v.push(Event::Reserve { nonce, generation, lease, k: n });
                    for man in MANS {
                        v.push(Event::Publish { nonce, generation, lease, n, man });
                        v.push(Event::Sleep { nonce, generation, lease, n, man });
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
        Event::Create { nonce, .. } | Event::Seize { nonce, .. } | Event::Reserve { nonce, .. } | Event::Publish { nonce, .. } | Event::Sleep { nonce, .. } => nonce,
        Event::Delete { seen } => seen.nonce,
    }
}

fn fence(ev: &Event) -> (u64, u64) {
    match *ev {
        Event::Create { generation, lease, .. } | Event::Seize { generation, lease, .. } | Event::Reserve { generation, lease, .. } | Event::Publish { generation, lease, .. } | Event::Sleep { generation, lease, .. } => (generation, lease),
        Event::Delete { seen } => (seen.generation, seen.lease),
    }
}

fn holder_write(ev: &Event) -> bool {
    matches!(ev, Event::Reserve { .. } | Event::Publish { .. } | Event::Sleep { .. })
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

/// Fence (`mut_head_publish_admits_older_gen`, `mut_head_fence_ignores_lease`): a holder write whose (gen, lease) is not the head's is refused.
#[test]
fn a_superseded_holder_is_refused() {
    each(|r, e| {
        if let Reg::Present(h) = r {
            if holder_write(&e) && nonce(&e) == h.nonce && fence(&e) != (h.generation, h.lease) {
                let o = step(r, e);
                assert_ne!(o.v, Verdict::Ok, "{h:?} {e:?}");
                assert_eq!(o.reg, r);
            }
        }
    });
}

/// Monotone (`mut_head_seize_admits_lower`, `mut_head_reserve_shrinks`): from a head with an ordered window, a step to a head keeps the
/// incarnation and never lowers gen, published or reserved.
#[test]
fn gen_published_and_reserved_never_decrease() {
    each(|r, e| {
        if let Reg::Present(h) = r {
            if h.published > h.reserved {
                return;
            }
            if let Reg::Present(h2) = step(r, e).reg {
                assert_eq!(h2.nonce, h.nonce, "{h:?} {e:?}");
                assert!(h2.generation >= h.generation && h2.published >= h.published && h2.reserved >= h.reserved, "{h:?} {e:?} -> {h2:?}");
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
        if let (Reg::Present(h), Event::Publish { generation, lease, n, man, .. }) = (r, e) {
            let o = step(r, e);
            if o.v == Verdict::Ok {
                assert_eq!((generation, lease), (h.generation, h.lease));
                assert_eq!(h.life, Life::Attached);
                assert!(u128::from(h.published) + u128::from(n) <= u128::from(h.reserved), "{h:?} {e:?}");
                let Reg::Present(h2) = o.reg else { panic!() };
                assert_eq!((h2.published, h2.generation, h2.man), (h.published + n, h.generation, man));
            }
        }
    });
}

/// Seize (`mut_head_seize_admits_lower`, `mut_head_seize_admits_equal`, `mut_head_seize_keeps_window`): the gen rises strictly and the old
/// holder's window closes.
#[test]
fn a_seize_raises_the_gen_and_closes_the_window() {
    each(|r, e| {
        if let (Reg::Present(h), Event::Seize { generation, lease, .. }) = (r, e) {
            let o = step(r, e);
            if o.v == Verdict::Ok {
                assert!(generation > h.generation, "{h:?} {e:?}");
                let Reg::Present(h2) = o.reg else { panic!() };
                assert_eq!((h2.generation, h2.lease, h2.life), (generation, lease, Life::Attached));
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
            if h.published > h.reserved && !matches!(e, Event::Delete { .. } | Event::Create { .. }) {
                assert_ne!(step(r, e).v, Verdict::Ok, "{h:?} {e:?}");
            }
        }
    });
}

/// Create is create-only (`mut_head_create_overwrites`) and makes an empty head carrying the creator's nonce and fence.
#[test]
fn a_create_is_create_only_and_makes_an_empty_head() {
    each(|r, e| {
        if let Event::Create { nonce, generation, lease, .. } = e {
            let o = step(r, e);
            match r {
                Reg::Present(_) => {
                    assert_eq!(o.v, Verdict::Exists);
                    assert_eq!(o.reg, r);
                }
                Reg::Absent => {
                    assert_eq!(o.v, Verdict::Ok);
                    let Reg::Present(h) = o.reg else { panic!() };
                    assert_eq!((h.nonce, h.generation, h.lease, h.life, h.published, h.reserved), (nonce, generation, lease, Life::Attached, 0, 0));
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
        for e in [Event::Seize { nonce: h.nonce, generation: 9, lease: 0 }, Event::Publish { nonce: h.nonce, generation: h.generation, lease: h.lease, n: 0, man: 1 }] {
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
        let (g, l) = (h.generation + 1, 5);
        let s = step(r, Event::Seize { nonce: h.nonce, generation: g, lease: l });
        assert_eq!(s.v, Verdict::Ok, "{h:?}");
        assert_eq!(step(s.reg, Event::Publish { nonce: h.nonce, generation: g, lease: l, n: 0, man: 1 }).v, Verdict::Ok);
        assert_eq!(step(s.reg, Event::Reserve { nonce: h.nonce, generation: g, lease: l, k: 2 }).v, Verdict::Ok);
        if h.life == Life::Attached {
            let held = Event::Reserve { nonce: h.nonce, generation: h.generation, lease: h.lease, k: 3 };
            let o = step(r, held);
            assert_eq!(o.v, Verdict::Ok);
            let p = Event::Publish { nonce: h.nonce, generation: h.generation, lease: h.lease, n: 3, man: 1 };
            assert_eq!(step(o.reg, p).v, Verdict::Ok);
        }
        let created = step(step(r, Event::Delete { seen: h }).reg, Event::Create { nonce: 99, generation: 0, lease: 0, def: 7, man: 10 });
        assert_eq!(created.v, Verdict::Ok);
    }
    for h in heads().into_iter().filter(|h| h.published > h.reserved) {
        assert_eq!(step(Reg::Present(h), Event::Delete { seen: h }).v, Verdict::Ok, "a corrupt head is deleted: {h:?}");
    }
    // A write by the holder, inside the window and the seq space, is admitted.
    for h in ok_heads().into_iter().filter(|h| h.life == Life::Attached) {
        let n = h.reserved - h.published;
        for e in [
            Event::Publish { nonce: h.nonce, generation: h.generation, lease: h.lease, n, man: 1 },
            Event::Sleep { nonce: h.nonce, generation: h.generation, lease: h.lease, n, man: 1 },
            Event::Reserve { nonce: h.nonce, generation: h.generation, lease: h.lease, k: 1 },
        ] {
            assert_eq!(step(Reg::Present(h), e).v, Verdict::Ok, "{h:?} {e:?}");
        }
    }
}

/// Over long runs of pseudo-random events from a head: gen, published and reserved never fall while the register holds the incarnation (no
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
        let mut reg = Reg::Present(Head { nonce: n0, generation: 3, lease: 0, life: Life::Attached, def: 7, man: 10, published: 0, reserved: 0 });
        let (mut g, mut p, mut rs) = (3, 0, 0);
        for _ in 0..200 {
            let generation = next(8);
            let lease = next(2);
            let k = next(4);
            let e = match next(7) {
                0 => Event::Seize { nonce: n0, generation, lease },
                1 | 2 => Event::Reserve { nonce: n0, generation, lease, k },
                3 | 4 => Event::Publish { nonce: n0, generation, lease, n: k, man: next(9) as u128 },
                5 => Event::Sleep { nonce: n0, generation, lease, n: k, man: 3 },
                _ => Event::Create { nonce: 2, generation, lease, def: 1, man: 1 },
            };
            let was = reg;
            reg = step(reg, e).reg;
            if let Reg::Present(h) = reg {
                if h.nonce == n0 {
                    assert!(h.generation >= g && h.published >= p && h.reserved >= rs && h.published <= h.reserved, "{was:?} {e:?} -> {h:?}");
                    (g, p, rs) = (h.generation, h.published, h.reserved);
                }
            }
            if let Reg::Present(h) = reg {
                if h.nonce == n0 {
                    for old in 0..h.generation {
                        for ev in [Event::Reserve { nonce: n0, generation: old, lease: h.lease, k: 0 }, Event::Publish { nonce: n0, generation: old, lease: h.lease, n: 0, man: 1 }] {
                            assert_ne!(step(reg, ev).v, Verdict::Ok, "superseded {old}: {h:?}");
                        }
                    }
                }
            }
        }
    }
}
