//! The per-volume head register as a pure kernel: every decision about the one linearizable object that holds a volume's mutable state
//! (metastore design v2, "the volume is one register"), proven with Verus and meant to be called verbatim by the head store's CAS loop.
//! Nothing in the data path calls it yet: the layout decision (v1 or v2) comes first, then the wiring.
//!
//! The head is [`Head`]: an incarnation `nonce`, the fence `(generation, lease)` of its holder, a [`Life`] (attached or asleep), a definition digest, a
//! manifest reference, and the pack window `[published, reserved)`. A pack of the current generation is *pending* when its seq is in the window;
//! below `published` it is named by the manifest, at or above `reserved` it was never reserved. The register itself is [`Reg`]: absent or
//! one head. [`step`] is the whole transition: from `(register, event)` to a [`Verdict`] and the new register. A refusal changes nothing.
//! The store's CAS makes the register the one the caller read, so deciding on the head read is deciding on the head stored.
//!
//! * [`Event::Create`]: create-only. An existing head answers `Exists` and stays; the new head is empty (generation and lease as given, window
//!   `[0, 0)`), carrying the creator's fresh nonce.
//! * [`Event::Seize`] (attach, wake): the new generation must exceed the head's. It installs the new fence, attaches, and closes the old holder's
//!   window (`published := reserved`: whatever the old holder reserved and never published is outside every window, garbage on arrival).
//! * [`Event::Reserve`]: the holder widens the window (`reserved += k`) before it PUTs any pack in it.
//! * [`Event::Publish`]: the holder names the next `n` packs of its window (`published += n`) and swaps the manifest in one CAS.
//! * [`Event::Sleep`]: the holder's last publish; it also closes its window and leaves the head `Asleep`.
//! * [`Event::Delete`]: conditional on the head the deleter read (`seen`, the whole head: the ETag); the same incarnation is implied.
//! * [`resolve`]: an ambiguous outcome (timeout, lost response) is resolved by a re-read of the register: it landed, it did not (retry the
//!   transition on what was read), or another writer moved the register (lost).
//!
//! Premise: a create's nonce is fresh (128 random bits chosen by the creating node at create, never carried by a redelivered command). The
//! kernel keeps no memory of dead incarnations, and needs none: every other event names its incarnation and is refused unless the register holds it.
//! A redelivered create after a delete makes a NEW incarnation with an empty window: a head nobody owns, a detectable leak (the orchestrator has
//! no instance row for it), never a revival of the old one.
//!
//! Theorems (unbounded, no bound on events, volumes or values):
//! * Fence: [`thm_a_superseded_holder_is_refused`] (one step: a write whose `(generation, lease)` is not the head's is refused) and
//!   [`thm_a_superseded_holder_is_refused_forever`] (over every event sequence, once the head's generation is above the holder's).
//! * Monotone: [`thm_gen_published_and_reserved_never_decrease`] (one step) and [`thm_floor_holds_over_every_run`] (every run of events).
//! * Window: [`thm_the_window_is_ordered`], [`thm_publish_names_only_the_holders_window`], [`thm_seize_closes_the_window`],
//!   [`thm_sleep_closes_the_window`].
//! * Incarnation: [`thm_a_deleted_incarnation_refuses_every_event`], [`thm_a_dead_nonce_stays_dead`], [`thm_create_is_create_only`],
//!   [`thm_create_makes_an_empty_head`], [`thm_delete_is_conditional_on_the_head_read`].
//! * Every refusal changes nothing: [`thm_a_refusal_changes_nothing`]; an asleep head is frozen: [`thm_an_asleep_head_is_frozen`]; a head
//!   whose window is inverted serves nothing but its delete: [`thm_a_corrupt_head_serves_nothing`].
//! * Liveness partners (each refusal has its cure): [`lemma_a_create_cures_gone`], [`lemma_a_delete_cures_exists`],
//!   [`lemma_a_seize_cures_fenced`], [`lemma_a_seize_cures_not_attached`], [`lemma_a_higher_seize_cures_stale_gen`],
//!   [`lemma_a_reserve_cures_out_of_window`], [`lemma_a_reread_cures_changed`], [`lemma_the_whole_head_read_is_deleted`],
//!   [`lemma_a_corrupt_head_is_deleted`], [`lemma_exhaustion_ends_with_a_new_incarnation`], [`lemma_a_correct_write_is_admitted`],
//!   [`lemma_resolve_is_total`].
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red in Verus, and `kernels/tests/head_kernel.rs` red): see `Cargo.toml`.

use vstd::prelude::*;

verus! {

/// Whether the head's holder is attached or the volume is asleep.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Life {
    Attached,
    Asleep,
}

/// The head: all of a volume's mutable state. `def` and `man` are opaque references (the definition digest, the manifest digest or its
/// inline id): the kernel compares nothing about them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Head {
    pub nonce: u128,
    pub generation: u64,
    pub lease: u64,
    pub life: Life,
    pub def: u128,
    pub man: u128,
    pub published: u64,
    pub reserved: u64,
}

/// The register: no head, or one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reg {
    Absent,
    Present(Head),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Event {
    Create { nonce: u128, generation: u64, lease: u64, def: u128, man: u128 },
    Seize { nonce: u128, generation: u64, lease: u64 },
    Reserve { nonce: u128, generation: u64, lease: u64, k: u64 },
    Publish { nonce: u128, generation: u64, lease: u64, n: u64, man: u128 },
    Sleep { nonce: u128, generation: u64, lease: u64, n: u64, man: u128 },
    Delete { seen: Head },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    Ok,
    /// No head: the volume was never created, or it was deleted.
    Gone,
    /// A create over a head.
    Exists,
    /// The head is another incarnation's.
    WrongIncarnation,
    /// The writer's `(generation, lease)` is not the head's: it was superseded.
    Fenced,
    /// The volume is asleep: only a seize or a delete moves it.
    NotAttached,
    /// A publish names more packs than the window holds.
    OutOfWindow,
    /// A reserve past the top of the seq space.
    Exhausted,
    /// A seize whose generation does not exceed the head's.
    StaleGen,
    /// A delete whose `seen` is not the head any more: re-read.
    Changed,
    /// The head's window is inverted: it serves nothing but a delete.
    Corrupt,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Out {
    pub v: Verdict,
    pub reg: Reg,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Resolve {
    /// The register is what the write would have made: it landed.
    Landed,
    /// The register is what the writer read: the write did not land; run the transition again on it.
    Retry,
    /// Another writer moved the register: the write is lost; re-read and decide afresh.
    Lost,
}

// ---------------------------------------------------------------------------------------------------------------------------------
// Specs
// ---------------------------------------------------------------------------------------------------------------------------------

/// The head's window is ordered. Every head the kernel makes has it; a decoder that reads one without it is refused by [`step`].
pub open spec fn head_ok(h: Head) -> bool {
    h.published <= h.reserved
}

/// The incarnation an event names (a delete names the head it read).
pub open spec fn ev_nonce(ev: Event) -> u128 {
    match ev {
        Event::Create { nonce, .. } => nonce,
        Event::Seize { nonce, .. } => nonce,
        Event::Reserve { nonce, .. } => nonce,
        Event::Publish { nonce, .. } => nonce,
        Event::Sleep { nonce, .. } => nonce,
        Event::Delete { seen } => seen.nonce,
    }
}

/// The fence an event writes with.
pub open spec fn ev_generation(ev: Event) -> u64 {
    match ev {
        Event::Create { generation, .. } => generation,
        Event::Seize { generation, .. } => generation,
        Event::Reserve { generation, .. } => generation,
        Event::Publish { generation, .. } => generation,
        Event::Sleep { generation, .. } => generation,
        Event::Delete { seen } => seen.generation,
    }
}

pub open spec fn ev_lease(ev: Event) -> u64 {
    match ev {
        Event::Create { lease, .. } => lease,
        Event::Seize { lease, .. } => lease,
        Event::Reserve { lease, .. } => lease,
        Event::Publish { lease, .. } => lease,
        Event::Sleep { lease, .. } => lease,
        Event::Delete { seen } => seen.lease,
    }
}

/// The events only the head's holder may write: reserve, publish, sleep.
pub open spec fn holder_write(ev: Event) -> bool {
    ev is Reserve || ev is Publish || ev is Sleep
}

/// The writer `(g, l)` is the head's holder. Exactly the head's fence: a lower generation is superseded, and a higher one names a holder the head
/// never granted (a seize CAS precedes every grant), which is as unknown.
pub open spec fn holds_spec(h: Head, g: u64, l: u64) -> bool {
    if cfg!(feature = "mut_head_publish_admits_older_gen") {
        g <= h.generation && l == h.lease
    } else if cfg!(feature = "mut_head_fence_ignores_lease") {
        g == h.generation
    } else {
        g == h.generation && l == h.lease
    }
}

/// Whether a seize at `g` may replace a head at `h.generation`.
pub open spec fn seize_ok_spec(h: Head, g: u64) -> bool {
    if cfg!(feature = "mut_head_seize_admits_lower") {
        true
    } else if cfg!(feature = "mut_head_seize_admits_equal") {
        g >= h.generation
    } else {
        g > h.generation
    }
}

/// The `n` next packs fit the window.
pub open spec fn window_ok_spec(h: Head, n: u64) -> bool {
    if cfg!(feature = "mut_head_publish_past_window") {
        h.published + n <= h.reserved + 1
    } else {
        h.published + n <= h.reserved
    }
}

pub open spec fn refuse(v: Verdict, h: Head) -> Out {
    Out { v, reg: Reg::Present(h) }
}

/// A publish (`sleep` false) or the sleep (`sleep` true): the holder names the next `n` packs of its window and swaps the manifest.
pub open spec fn publish_spec(h: Head, g: u64, l: u64, n: u64, man: u128, sleep: bool) -> Out {
    if !holds_spec(h, g, l) {
        refuse(Verdict::Fenced, h)
    } else if h.life != Life::Attached && !cfg!(feature = "mut_head_publish_while_asleep") {
        refuse(Verdict::NotAttached, h)
    } else if !window_ok_spec(h, n) {
        refuse(Verdict::OutOfWindow, h)
    } else if sleep {
        Out {
            v: Verdict::Ok,
            reg: Reg::Present(Head {
                life: Life::Asleep,
                man,
                published: if cfg!(feature = "mut_head_sleep_keeps_window") { (h.published + n) as u64 } else { h.reserved },
                ..h
            }),
        }
    } else {
        Out { v: Verdict::Ok, reg: Reg::Present(Head { man, published: (h.published + n) as u64, ..h }) }
    }
}

pub open spec fn reserve_spec(h: Head, g: u64, l: u64, k: u64) -> Out {
    if !holds_spec(h, g, l) {
        refuse(Verdict::Fenced, h)
    } else if h.life != Life::Attached && !cfg!(feature = "mut_head_publish_while_asleep") {
        refuse(Verdict::NotAttached, h)
    } else if h.reserved + k > u64::MAX {
        refuse(Verdict::Exhausted, h)
    } else {
        Out {
            v: Verdict::Ok,
            reg: Reg::Present(Head {
                reserved: if cfg!(feature = "mut_head_reserve_shrinks") { (h.published + k) as u64 } else { (h.reserved + k) as u64 },
                ..h
            }),
        }
    }
}

pub open spec fn seize_spec(h: Head, g: u64, l: u64) -> Out {
    if !seize_ok_spec(h, g) {
        refuse(Verdict::StaleGen, h)
    } else if h.life == Life::Asleep && cfg!(feature = "mut_head_asleep_never_seized") {
        refuse(Verdict::StaleGen, h)
    } else {
        Out {
            v: Verdict::Ok,
            reg: Reg::Present(Head {
                generation: g,
                lease: l,
                life: Life::Attached,
                published: if cfg!(feature = "mut_head_seize_keeps_window") { h.published } else { h.reserved },
                ..h
            }),
        }
    }
}

/// The transition: from the register and an event to a verdict and the register after. A refusal leaves the register as it was.
pub open spec fn step_spec(reg: Reg, ev: Event) -> Out {
    match ev {
        Event::Create { nonce, generation, lease, def, man } => match reg {
            Reg::Absent => Out {
                v: Verdict::Ok,
                reg: Reg::Present(Head { nonce, generation, lease, life: Life::Attached, def, man, published: 0, reserved: 0 }),
            },
            Reg::Present(h) => if cfg!(feature = "mut_head_create_overwrites") {
                Out {
                    v: Verdict::Ok,
                    reg: Reg::Present(Head { nonce, generation, lease, life: Life::Attached, def, man, published: 0, reserved: 0 }),
                }
            } else {
                refuse(Verdict::Exists, h)
            },
        },
        Event::Delete { seen } => match reg {
            Reg::Absent => Out { v: Verdict::Gone, reg },
            Reg::Present(h) => if (h.nonce != seen.nonce || h != seen) && !cfg!(feature = "mut_head_delete_unconditional") {
                refuse(if h.nonce != seen.nonce { Verdict::WrongIncarnation } else { Verdict::Changed }, h)
            } else if !head_ok(h) && cfg!(feature = "mut_head_delete_refuses_corrupt") {
                refuse(Verdict::Corrupt, h)
            } else {
                Out { v: Verdict::Ok, reg: Reg::Absent }
            },
        },
        _ => match reg {
            Reg::Absent => Out { v: Verdict::Gone, reg },
            Reg::Present(h) => if h.nonce != ev_nonce(ev) && !cfg!(feature = "mut_head_ignores_nonce") {
                refuse(Verdict::WrongIncarnation, h)
            } else if !head_ok(h) && !cfg!(feature = "mut_head_corrupt_head_serves") {
                refuse(Verdict::Corrupt, h)
            } else {
                match ev {
                    Event::Seize { generation, lease, .. } => seize_spec(h, generation, lease),
                    Event::Reserve { generation, lease, k, .. } => reserve_spec(h, generation, lease, k),
                    Event::Publish { generation, lease, n, man, .. } => publish_spec(h, generation, lease, n, man, false),
                    Event::Sleep { generation, lease, n, man, .. } => publish_spec(h, generation, lease, n, man, true),
                    _ => refuse(Verdict::Corrupt, h),
                }
            },
        },
    }
}

/// An ambiguous write, resolved by a re-read: `seen` is the register the writer read, `intended` the one its CAS would have made, `now` the
/// one the re-read returned.
pub open spec fn same_incarnation(a: Reg, b: Reg) -> bool {
    match (a, b) {
        (Reg::Present(x), Reg::Present(y)) => x.nonce == y.nonce,
        _ => false,
    }
}

pub open spec fn resolve_spec(seen: Reg, intended: Reg, now: Reg) -> Resolve {
    if now == intended || (cfg!(feature = "mut_head_resolve_adopts_foreign") && same_incarnation(now, intended)) {
        Resolve::Landed
    } else if now == seen {
        Resolve::Retry
    } else {
        Resolve::Lost
    }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// The exec kernel
// ---------------------------------------------------------------------------------------------------------------------------------

/// Exec equality of the register's types (the derived `==` is not tied to the spec's, so these are).
pub fn life_eq(a: Life, b: Life) -> (r: bool)
    ensures
        r == (a == b),
{
    match (a, b) {
        (Life::Attached, Life::Attached) => true,
        (Life::Asleep, Life::Asleep) => true,
        _ => false,
    }
}

pub fn head_eq(a: &Head, b: &Head) -> (r: bool)
    ensures
        r == (*a == *b),
{
    a.nonce == b.nonce && a.generation == b.generation && a.lease == b.lease && life_eq(a.life, b.life) && a.def == b.def && a.man == b.man
        && a.published == b.published && a.reserved == b.reserved
}

pub fn reg_eq(a: &Reg, b: &Reg) -> (r: bool)
    ensures
        r == (*a == *b),
{
    match (a, b) {
        (Reg::Absent, Reg::Absent) => true,
        (Reg::Present(x), Reg::Present(y)) => head_eq(x, y),
        _ => false,
    }
}

pub fn head_ok_exec(h: &Head) -> (r: bool)
    ensures
        r == head_ok(*h),
{
    h.published <= h.reserved
}

pub fn holds(h: &Head, g: u64, l: u64) -> (r: bool)
    ensures
        r == holds_spec(*h, g, l),
{
    if cfg!(feature = "mut_head_publish_admits_older_gen") {
        g <= h.generation && l == h.lease
    } else if cfg!(feature = "mut_head_fence_ignores_lease") {
        g == h.generation
    } else {
        g == h.generation && l == h.lease
    }
}

pub fn seize_ok(h: &Head, g: u64) -> (r: bool)
    ensures
        r == seize_ok_spec(*h, g),
{
    if cfg!(feature = "mut_head_seize_admits_lower") {
        true
    } else if cfg!(feature = "mut_head_seize_admits_equal") {
        g >= h.generation
    } else {
        g > h.generation
    }
}

pub fn window_ok(h: &Head, n: u64) -> (r: bool)
    ensures
        r == window_ok_spec(*h, n),
{
    if cfg!(feature = "mut_head_publish_past_window") {
        (h.published as u128) + (n as u128) <= (h.reserved as u128) + 1
    } else {
        (h.published as u128) + (n as u128) <= (h.reserved as u128)
    }
}

fn publish(h: &Head, g: u64, l: u64, n: u64, man: u128, sleep: bool) -> (o: Out)
    ensures
        o == publish_spec(*h, g, l, n, man, sleep),
{
    if !holds(h, g, l) {
        Out { v: Verdict::Fenced, reg: Reg::Present(*h) }
    } else if !life_eq(h.life, Life::Attached) && !cfg!(feature = "mut_head_publish_while_asleep") {
        Out { v: Verdict::NotAttached, reg: Reg::Present(*h) }
    } else if !window_ok(h, n) {
        Out { v: Verdict::OutOfWindow, reg: Reg::Present(*h) }
    } else if sleep {
        let published = if cfg!(feature = "mut_head_sleep_keeps_window") {
            ((h.published as u128) + (n as u128)) as u64
        } else {
            h.reserved
        };
        Out {
            v: Verdict::Ok,
            reg: Reg::Present(Head {
                nonce: h.nonce,
                generation: h.generation,
                lease: h.lease,
                life: Life::Asleep,
                def: h.def,
                man,
                published,
                reserved: h.reserved,
            }),
        }
    } else {
        Out {
            v: Verdict::Ok,
            reg: Reg::Present(Head {
                nonce: h.nonce,
                generation: h.generation,
                lease: h.lease,
                life: h.life,
                def: h.def,
                man,
                published: ((h.published as u128) + (n as u128)) as u64,
                reserved: h.reserved,
            }),
        }
    }
}

fn reserve(h: &Head, g: u64, l: u64, k: u64) -> (o: Out)
    ensures
        o == reserve_spec(*h, g, l, k),
{
    if !holds(h, g, l) {
        Out { v: Verdict::Fenced, reg: Reg::Present(*h) }
    } else if !life_eq(h.life, Life::Attached) && !cfg!(feature = "mut_head_publish_while_asleep") {
        Out { v: Verdict::NotAttached, reg: Reg::Present(*h) }
    } else if (h.reserved as u128) + (k as u128) > (u64::MAX as u128) {
        Out { v: Verdict::Exhausted, reg: Reg::Present(*h) }
    } else {
        let reserved = if cfg!(feature = "mut_head_reserve_shrinks") {
            ((h.published as u128) + (k as u128)) as u64
        } else {
            ((h.reserved as u128) + (k as u128)) as u64
        };
        Out {
            v: Verdict::Ok,
            reg: Reg::Present(Head {
                nonce: h.nonce,
                generation: h.generation,
                lease: h.lease,
                life: h.life,
                def: h.def,
                man: h.man,
                published: h.published,
                reserved,
            }),
        }
    }
}

fn seize(h: &Head, g: u64, l: u64) -> (o: Out)
    ensures
        o == seize_spec(*h, g, l),
{
    if !seize_ok(h, g) {
        Out { v: Verdict::StaleGen, reg: Reg::Present(*h) }
    } else if life_eq(h.life, Life::Asleep) && cfg!(feature = "mut_head_asleep_never_seized") {
        Out { v: Verdict::StaleGen, reg: Reg::Present(*h) }
    } else {
        Out {
            v: Verdict::Ok,
            reg: Reg::Present(Head {
                nonce: h.nonce,
                generation: g,
                lease: l,
                life: Life::Attached,
                def: h.def,
                man: h.man,
                published: if cfg!(feature = "mut_head_seize_keeps_window") { h.published } else { h.reserved },
                reserved: h.reserved,
            }),
        }
    }
}

/// The transition. Callers: read the head, call this on it, and PUT the result `If-Match` the ETag read (create: create-only; delete:
/// conditional DELETE); an ambiguous answer goes to [`resolve`].
pub fn step(reg: Reg, ev: Event) -> (o: Out)
    ensures
        o == step_spec(reg, ev),
{
    match ev {
        Event::Create { nonce, generation, lease, def, man } => match reg {
            Reg::Absent => Out {
                v: Verdict::Ok,
                reg: Reg::Present(Head { nonce, generation, lease, life: Life::Attached, def, man, published: 0, reserved: 0 }),
            },
            Reg::Present(_) => if cfg!(feature = "mut_head_create_overwrites") {
                Out {
                    v: Verdict::Ok,
                    reg: Reg::Present(Head { nonce, generation, lease, life: Life::Attached, def, man, published: 0, reserved: 0 }),
                }
            } else {
                Out { v: Verdict::Exists, reg }
            },
        },
        Event::Delete { seen } => match reg {
            Reg::Absent => Out { v: Verdict::Gone, reg },
            Reg::Present(h) => if (h.nonce != seen.nonce || !head_eq(&h, &seen)) && !cfg!(feature = "mut_head_delete_unconditional") {
                Out { v: if h.nonce != seen.nonce { Verdict::WrongIncarnation } else { Verdict::Changed }, reg }
            } else if !head_ok_exec(&h) && cfg!(feature = "mut_head_delete_refuses_corrupt") {
                Out { v: Verdict::Corrupt, reg }
            } else {
                Out { v: Verdict::Ok, reg: Reg::Absent }
            },
        },
        Event::Seize { nonce, generation, lease } => match reg {
            Reg::Absent => Out { v: Verdict::Gone, reg },
            Reg::Present(h) => if h.nonce != nonce && !cfg!(feature = "mut_head_ignores_nonce") {
                Out { v: Verdict::WrongIncarnation, reg }
            } else if !head_ok_exec(&h) && !cfg!(feature = "mut_head_corrupt_head_serves") {
                Out { v: Verdict::Corrupt, reg }
            } else {
                seize(&h, generation, lease)
            },
        },
        Event::Reserve { nonce, generation, lease, k } => match reg {
            Reg::Absent => Out { v: Verdict::Gone, reg },
            Reg::Present(h) => if h.nonce != nonce && !cfg!(feature = "mut_head_ignores_nonce") {
                Out { v: Verdict::WrongIncarnation, reg }
            } else if !head_ok_exec(&h) && !cfg!(feature = "mut_head_corrupt_head_serves") {
                Out { v: Verdict::Corrupt, reg }
            } else {
                reserve(&h, generation, lease, k)
            },
        },
        Event::Publish { nonce, generation, lease, n, man } => match reg {
            Reg::Absent => Out { v: Verdict::Gone, reg },
            Reg::Present(h) => if h.nonce != nonce && !cfg!(feature = "mut_head_ignores_nonce") {
                Out { v: Verdict::WrongIncarnation, reg }
            } else if !head_ok_exec(&h) && !cfg!(feature = "mut_head_corrupt_head_serves") {
                Out { v: Verdict::Corrupt, reg }
            } else {
                publish(&h, generation, lease, n, man, false)
            },
        },
        Event::Sleep { nonce, generation, lease, n, man } => match reg {
            Reg::Absent => Out { v: Verdict::Gone, reg },
            Reg::Present(h) => if h.nonce != nonce && !cfg!(feature = "mut_head_ignores_nonce") {
                Out { v: Verdict::WrongIncarnation, reg }
            } else if !head_ok_exec(&h) && !cfg!(feature = "mut_head_corrupt_head_serves") {
                Out { v: Verdict::Corrupt, reg }
            } else {
                publish(&h, generation, lease, n, man, true)
            },
        },
    }
}

pub fn same_incarnation_exec(a: &Reg, b: &Reg) -> (r: bool)
    ensures
        r == same_incarnation(*a, *b),
{
    match (a, b) {
        (Reg::Present(x), Reg::Present(y)) => x.nonce == y.nonce,
        _ => false,
    }
}

/// An ambiguous write's outcome from a re-read.
pub fn resolve(seen: Reg, intended: Reg, now: Reg) -> (r: Resolve)
    ensures
        r == resolve_spec(seen, intended, now),
{
    if reg_eq(&now, &intended) || (cfg!(feature = "mut_head_resolve_adopts_foreign") && same_incarnation_exec(&now, &intended)) {
        Resolve::Landed
    } else if reg_eq(&now, &seen) {
        Resolve::Retry
    } else {
        Resolve::Lost
    }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// Theorems: fence, monotone, window, incarnation
// ---------------------------------------------------------------------------------------------------------------------------------

/// Every refusal changes nothing.
pub proof fn thm_a_refusal_changes_nothing(reg: Reg, ev: Event)
    ensures
        step_spec(reg, ev).v != Verdict::Ok ==> step_spec(reg, ev).reg == reg,
{
}

/// Fence: a holder-write whose `(generation, lease)` is not the head's, to the head's incarnation, is refused.
pub proof fn thm_a_superseded_holder_is_refused(h: Head, ev: Event)
    requires
        holder_write(ev),
        ev_nonce(ev) == h.nonce,
        !(ev_generation(ev) == h.generation && ev_lease(ev) == h.lease),
    ensures
        step_spec(Reg::Present(h), ev).v != Verdict::Ok,
        step_spec(Reg::Present(h), ev).reg == Reg::Present(h),
{
}

/// Monotone: a transition from a head to a head keeps its incarnation and never lowers generation, published or reserved.
pub proof fn thm_gen_published_and_reserved_never_decrease(h: Head, ev: Event)
    requires
        head_ok(h),
    ensures
        step_spec(Reg::Present(h), ev).reg is Present ==> ({
            let h2 = step_spec(Reg::Present(h), ev).reg->Present_0;
            &&& h2.nonce == h.nonce
            &&& h2.generation >= h.generation
            &&& h2.published >= h.published
            &&& h2.reserved >= h.reserved
        }),
{
}

/// Window: the head a step makes has an ordered window, from any head with one and from nothing.
pub proof fn thm_the_window_is_ordered(reg: Reg, ev: Event)
    requires
        reg is Present ==> head_ok(reg->Present_0),
    ensures
        step_spec(reg, ev).reg is Present ==> head_ok(step_spec(reg, ev).reg->Present_0),
{
}

/// Window: an admitted publish is the holder's (`generation`, `lease`) naming the `n` packs from `published`, all below `reserved`; the head
/// after names exactly them.
pub proof fn thm_publish_names_only_the_holders_window(h: Head, ev: Event)
    requires
        ev is Publish,
        ev_nonce(ev) == h.nonce,
        step_spec(Reg::Present(h), ev).v == Verdict::Ok,
    ensures
        ev_generation(ev) == h.generation,
        ev_lease(ev) == h.lease,
        h.life == Life::Attached,
        h.published + ev->Publish_n <= h.reserved,
        step_spec(Reg::Present(h), ev).reg->Present_0.published == h.published + ev->Publish_n,
        step_spec(Reg::Present(h), ev).reg->Present_0.generation == h.generation,
{
}

/// A seize raises the generation strictly, and closes whatever window the old holder had open.
pub proof fn thm_seize_closes_the_window(h: Head, ev: Event)
    requires
        ev is Seize,
        ev_nonce(ev) == h.nonce,
        step_spec(Reg::Present(h), ev).v == Verdict::Ok,
    ensures
        ev_generation(ev) > h.generation,
        step_spec(Reg::Present(h), ev).reg->Present_0.generation == ev_generation(ev),
        step_spec(Reg::Present(h), ev).reg->Present_0.published == step_spec(Reg::Present(h), ev).reg->Present_0.reserved,
        step_spec(Reg::Present(h), ev).reg->Present_0.life == Life::Attached,
{
}

/// A sleep names its packs, closes the window and leaves the volume asleep.
pub proof fn thm_sleep_closes_the_window(h: Head, ev: Event)
    requires
        ev is Sleep,
        ev_nonce(ev) == h.nonce,
        step_spec(Reg::Present(h), ev).v == Verdict::Ok,
    ensures
        h.published + ev->Sleep_n <= h.reserved,
        step_spec(Reg::Present(h), ev).reg->Present_0.published == step_spec(Reg::Present(h), ev).reg->Present_0.reserved,
        step_spec(Reg::Present(h), ev).reg->Present_0.life == Life::Asleep,
{
}

/// An asleep head moves only by a seize or a delete.
pub proof fn thm_an_asleep_head_is_frozen(h: Head, ev: Event)
    requires
        h.life == Life::Asleep,
        holder_write(ev),
    ensures
        step_spec(Reg::Present(h), ev).v != Verdict::Ok,
{
}

/// A head whose window is inverted serves no event but its delete.
pub proof fn thm_a_corrupt_head_serves_nothing(h: Head, ev: Event)
    requires
        !head_ok(h),
        !(ev is Delete),
        !(ev is Create),
    ensures
        step_spec(Reg::Present(h), ev).v != Verdict::Ok,
{
}

/// Create is create-only: it succeeds only on no head, and over a head it answers `Exists` and leaves it.
pub proof fn thm_create_is_create_only(reg: Reg, ev: Event)
    requires
        ev is Create,
    ensures
        step_spec(reg, ev).v == Verdict::Ok ==> reg == Reg::Absent,
        reg is Present ==> step_spec(reg, ev).v == Verdict::Exists && step_spec(reg, ev).reg == reg,
{
}

/// A created head is empty: the creator's fence and nonce, an empty window, nothing of an earlier incarnation.
pub proof fn thm_create_makes_an_empty_head(ev: Event)
    requires
        ev is Create,
    ensures
        step_spec(Reg::Absent, ev).v == Verdict::Ok,
        ({
            let h = step_spec(Reg::Absent, ev).reg->Present_0;
            &&& h.nonce == ev_nonce(ev)
            &&& h.generation == ev_generation(ev)
            &&& h.lease == ev_lease(ev)
            &&& h.life == Life::Attached
            &&& h.published == 0
            &&& h.reserved == 0
        }),
{
}

/// Delete is conditional on the head the deleter read: it removes exactly that head, and a head that is not it (another incarnation, or
/// the same one moved on) stays.
pub proof fn thm_delete_is_conditional_on_the_head_read(reg: Reg, seen: Head)
    ensures
        step_spec(reg, Event::Delete { seen }).v == Verdict::Ok ==> reg == Reg::Present(seen) && step_spec(reg, Event::Delete { seen }).reg == Reg::Absent,
        reg is Present && reg->Present_0 != seen ==> step_spec(reg, Event::Delete { seen }).reg == reg,
{
}

/// Incarnation: after a delete, the register is empty and every event that is not a create is refused (an old incarnation's seize, reserve,
/// publish, sleep or delete finds nothing).
pub proof fn thm_a_deleted_incarnation_refuses_every_event(h: Head, ev: Event)
    requires
        !(ev is Create),
    ensures
        step_spec(Reg::Present(h), Event::Delete { seen: h }).reg == Reg::Absent,
        step_spec(step_spec(Reg::Present(h), Event::Delete { seen: h }).reg, ev).v != Verdict::Ok,
        step_spec(step_spec(Reg::Present(h), Event::Delete { seen: h }).reg, ev).reg == Reg::Absent,
{
}

/// Incarnation: another incarnation's head refuses every event that names this one (a stale seize or publish carrying the old nonce finds
/// a different incarnation).
pub proof fn thm_another_incarnation_refuses_the_old_nonce(h: Head, ev: Event)
    requires
        !(ev is Create),
        ev_nonce(ev) != h.nonce,
    ensures
        step_spec(Reg::Present(h), ev).v != Verdict::Ok,
        step_spec(Reg::Present(h), ev).reg == Reg::Present(h),
{
}

// ---- over every run of events ---------------------------------------------------------------------------------------------------

/// The register after a sequence of events (each refusal leaves it as it was).
pub open spec fn run(reg: Reg, evs: Seq<Event>) -> Reg
    decreases evs.len(),
{
    if evs.len() == 0 {
        reg
    } else {
        run(step_spec(reg, evs[0]).reg, evs.drop_first())
    }
}

/// No event of the sequence creates incarnation `n` (the premise: a create's nonce is fresh).
pub open spec fn no_create_of(evs: Seq<Event>, n: u128) -> bool {
    forall|i: int| 0 <= i < evs.len() ==> !(#[trigger] evs[i] is Create && ev_nonce(evs[i]) == n)
}

/// The floor of incarnation `n`: if the register holds it, its generation, published and reserved are at least these.
pub open spec fn floor_holds(reg: Reg, n: u128, g: u64, p: u64, rs: u64) -> bool {
    match reg {
        Reg::Absent => true,
        Reg::Present(h) => h.nonce != n || (h.generation >= g && h.published >= p && h.reserved >= rs),
    }
}

proof fn lemma_step_keeps_the_floor(reg: Reg, ev: Event, n: u128, g: u64, p: u64, rs: u64)
    requires
        floor_holds(reg, n, g, p, rs),
        !(ev is Create && ev_nonce(ev) == n),
        reg is Present ==> head_ok(reg->Present_0),
    ensures
        floor_holds(step_spec(reg, ev).reg, n, g, p, rs),
{
}

/// The step keeps a window's order and, from a head, its incarnation.
proof fn lemma_run_keeps_the_floor(reg: Reg, evs: Seq<Event>, n: u128, g: u64, p: u64, rs: u64)
    requires
        floor_holds(reg, n, g, p, rs),
        no_create_of(evs, n),
        reg is Present ==> head_ok(reg->Present_0),
    ensures
        floor_holds(run(reg, evs), n, g, p, rs),
    decreases evs.len(),
{
    if evs.len() > 0 {
        let e = evs[0];
        assert(!(e is Create && ev_nonce(e) == n));
        lemma_step_keeps_the_floor(reg, e, n, g, p, rs);
        let r1 = step_spec(reg, e).reg;
        thm_the_window_is_ordered(reg, e);
        let rest = evs.drop_first();
        assert forall|i: int| 0 <= i < rest.len() implies !(#[trigger] rest[i] is Create && ev_nonce(rest[i]) == n) by {
            assert(rest[i] == evs[i + 1]);
        }
        lemma_run_keeps_the_floor(r1, rest, n, g, p, rs);
    }
}

/// Monotone over every run: within incarnation `n` (no event of the run creates it), a head's generation, published and reserved never fall below
/// what the register held at the start.
pub proof fn thm_floor_holds_over_every_run(h: Head, evs: Seq<Event>)
    requires
        head_ok(h),
        no_create_of(evs, h.nonce),
    ensures
        floor_holds(run(Reg::Present(h), evs), h.nonce, h.generation, h.published, h.reserved),
{
    lemma_run_keeps_the_floor(Reg::Present(h), evs, h.nonce, h.generation, h.published, h.reserved);
}

/// Fence over every run: a holder whose generation is below the head's at the start is refused after any events (a seize that superseded it, any
/// number of later events), for as long as no create reuses the incarnation.
pub proof fn thm_a_superseded_holder_is_refused_forever(h: Head, evs: Seq<Event>, ev: Event)
    requires
        head_ok(h),
        no_create_of(evs, h.nonce),
        holder_write(ev),
        ev_nonce(ev) == h.nonce,
        ev_generation(ev) < h.generation,
    ensures
        step_spec(run(Reg::Present(h), evs), ev).v != Verdict::Ok,
{
    thm_floor_holds_over_every_run(h, evs);
    let r = run(Reg::Present(h), evs);
    match r {
        Reg::Absent => {}
        Reg::Present(h2) => {
            if h2.nonce == h.nonce {
                assert(h2.generation >= h.generation);
                assert(ev_generation(ev) != h2.generation);
            }
        }
    }
}

/// Every register a run reaches from a head or from nothing has an ordered window.
pub proof fn thm_every_reachable_window_is_ordered(reg: Reg, evs: Seq<Event>)
    requires
        reg is Present ==> head_ok(reg->Present_0),
    ensures
        run(reg, evs) is Present ==> head_ok(run(reg, evs)->Present_0),
    decreases evs.len(),
{
    if evs.len() > 0 {
        thm_the_window_is_ordered(reg, evs[0]);
        thm_every_reachable_window_is_ordered(step_spec(reg, evs[0]).reg, evs.drop_first());
    }
}

/// Incarnation over every run: once incarnation `n` is not in the register (deleted, or never created), no run that does not create it
/// brings it back, and every event naming it is refused.
pub proof fn thm_a_dead_nonce_stays_dead(reg: Reg, evs: Seq<Event>, n: u128, ev: Event)
    requires
        !(reg is Present && reg->Present_0.nonce == n),
        no_create_of(evs, n),
        !(ev is Create),
        ev_nonce(ev) == n,
    ensures
        !(run(reg, evs) is Present && run(reg, evs)->Present_0.nonce == n),
        step_spec(run(reg, evs), ev).v != Verdict::Ok,
    decreases evs.len(),
{
    lemma_dead_nonce_stays_dead(reg, evs, n);
}

proof fn lemma_dead_nonce_stays_dead(reg: Reg, evs: Seq<Event>, n: u128)
    requires
        !(reg is Present && reg->Present_0.nonce == n),
        no_create_of(evs, n),
    ensures
        !(run(reg, evs) is Present && run(reg, evs)->Present_0.nonce == n),
    decreases evs.len(),
{
    if evs.len() > 0 {
        let e = evs[0];
        assert(!(e is Create && ev_nonce(e) == n));
        let rest = evs.drop_first();
        assert forall|i: int| 0 <= i < rest.len() implies !(#[trigger] rest[i] is Create && ev_nonce(rest[i]) == n) by {
            assert(rest[i] == evs[i + 1]);
        }
        lemma_dead_nonce_stays_dead(step_spec(reg, e).reg, rest, n);
    }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// Resolve
// ---------------------------------------------------------------------------------------------------------------------------------

/// A write is adopted as landed only when the register is exactly what it would have made, and retried only when the register is exactly
/// what it read: never over a register another writer moved.
pub proof fn thm_resolve_adopts_only_what_landed(seen: Reg, intended: Reg, now: Reg)
    ensures
        resolve_spec(seen, intended, now) == Resolve::Landed ==> now == intended,
        resolve_spec(seen, intended, now) == Resolve::Retry ==> now == seen && now != intended,
        resolve_spec(seen, intended, now) == Resolve::Lost ==> now != seen && now != intended,
{
}

// ---------------------------------------------------------------------------------------------------------------------------------
// Liveness: every refusal has a cure
// ---------------------------------------------------------------------------------------------------------------------------------

/// Gone: a create makes the head the events need.
pub proof fn lemma_a_create_cures_gone(ev: Event)
    requires
        ev is Create,
    ensures
        step_spec(Reg::Absent, ev).v == Verdict::Ok,
{
}

/// Exists: the head's delete (with the head read) leaves the register open to a create.
pub proof fn lemma_a_delete_cures_exists(h: Head, ev: Event)
    requires
        ev is Create,
        head_ok(h),
    ensures
        step_spec(Reg::Present(h), ev).v == Verdict::Exists,
        step_spec(step_spec(Reg::Present(h), Event::Delete { seen: h }).reg, ev).v == Verdict::Ok,
{
}

/// WrongIncarnation and Changed: a delete whose `seen` is the register's head is admitted, so a deleter that re-reads gets through when
/// the head stops moving.
pub proof fn lemma_a_reread_cures_changed(h: Head)
    ensures
        step_spec(Reg::Present(h), Event::Delete { seen: h }).v == Verdict::Ok,
{
}

/// A head read is a head deleted: whatever the head's state (asleep, corrupt, any generation), the delete of the head read is admitted.
pub proof fn lemma_the_whole_head_read_is_deleted(h: Head)
    ensures
        step_spec(Reg::Present(h), Event::Delete { seen: h }) == (Out { v: Verdict::Ok, reg: Reg::Absent }),
{
}

/// Corrupt: the delete cures it.
pub proof fn lemma_a_corrupt_head_is_deleted(h: Head)
    requires
        !head_ok(h),
    ensures
        step_spec(Reg::Present(h), Event::Delete { seen: h }).v == Verdict::Ok,
{
}

/// Fenced: a seize whose generation exceeds the head's makes its writer the holder: its next publish (naming nothing) is admitted.
pub proof fn lemma_a_seize_cures_fenced(h: Head, generation: u64, lease: u64, man: u128)
    requires
        head_ok(h),
        generation > h.generation,
    ensures
        step_spec(Reg::Present(h), Event::Seize { nonce: h.nonce, generation, lease }).v == Verdict::Ok,
        step_spec(
            step_spec(Reg::Present(h), Event::Seize { nonce: h.nonce, generation, lease }).reg,
            Event::Publish { nonce: h.nonce, generation, lease, n: 0, man },
        ).v == Verdict::Ok,
{
}

/// NotAttached: a seize wakes an asleep head, and its holder then writes.
pub proof fn lemma_a_seize_cures_not_attached(h: Head, generation: u64, lease: u64, k: u64)
    requires
        head_ok(h),
        h.life == Life::Asleep,
        generation > h.generation,
        h.reserved + k <= u64::MAX,
    ensures
        step_spec(
            step_spec(Reg::Present(h), Event::Seize { nonce: h.nonce, generation, lease }).reg,
            Event::Reserve { nonce: h.nonce, generation, lease, k },
        ).v == Verdict::Ok,
{
}

/// StaleGen: the caller raises its generation and seizes: any generation above the head's is admitted, whatever the life.
pub proof fn lemma_a_higher_seize_cures_stale_gen(h: Head, generation: u64, lease: u64)
    requires
        head_ok(h),
        generation > h.generation,
    ensures
        step_spec(Reg::Present(h), Event::Seize { nonce: h.nonce, generation, lease }).v == Verdict::Ok,
{
}

/// OutOfWindow: the holder reserves what it needs and then publishes it (the window `[published, reserved)` holds `n` after a reserve of
/// `n - (reserved - published)`; here: a reserve of `n`, which always suffices).
pub proof fn lemma_a_reserve_cures_out_of_window(h: Head, n: u64, man: u128)
    requires
        head_ok(h),
        h.life == Life::Attached,
        h.reserved + n <= u64::MAX,
    ensures
        step_spec(Reg::Present(h), Event::Reserve { nonce: h.nonce, generation: h.generation, lease: h.lease, k: n }).v == Verdict::Ok,
        step_spec(
            step_spec(Reg::Present(h), Event::Reserve { nonce: h.nonce, generation: h.generation, lease: h.lease, k: n }).reg,
            Event::Publish { nonce: h.nonce, generation: h.generation, lease: h.lease, n, man },
        ).v == Verdict::Ok,
{
}

/// Exhausted: the seq space of an incarnation ends only with its head: a delete and a create make a new incarnation whose reserve is
/// admitted.
pub proof fn lemma_exhaustion_ends_with_a_new_incarnation(h: Head, nonce2: u128, k: u64)
    ensures
        step_spec(
            step_spec(step_spec(Reg::Present(h), Event::Delete { seen: h }).reg, Event::Create { nonce: nonce2, generation: 0, lease: 0, def: h.def, man: h.man }).reg,
            Event::Reserve { nonce: nonce2, generation: 0, lease: 0, k },
        ).v == Verdict::Ok,
{
}

/// The refusals of a write by the head's holder are all a window, the life or the seq space: a holder write with the head's fence on an
/// attached head, within the window and the seq space, is admitted.
pub proof fn lemma_a_correct_write_is_admitted(h: Head, ev: Event)
    requires
        head_ok(h),
        h.life == Life::Attached,
        holder_write(ev),
        ev_nonce(ev) == h.nonce,
        ev_generation(ev) == h.generation,
        ev_lease(ev) == h.lease,
        ev is Publish ==> h.published + ev->Publish_n <= h.reserved,
        ev is Sleep ==> h.published + ev->Sleep_n <= h.reserved,
        ev is Reserve ==> h.reserved + ev->Reserve_k <= u64::MAX,
    ensures
        step_spec(Reg::Present(h), ev).v == Verdict::Ok,
{
}

/// Resolve answers every re-read.
pub proof fn lemma_resolve_is_total(seen: Reg, intended: Reg, now: Reg)
    ensures
        now == intended ==> resolve_spec(seen, intended, now) == Resolve::Landed,
        now == seen && now != intended ==> resolve_spec(seen, intended, now) == Resolve::Retry,
        now != seen && now != intended ==> resolve_spec(seen, intended, now) == Resolve::Lost,
{
}

} // verus!
