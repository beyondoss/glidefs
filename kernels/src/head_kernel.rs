//! The per-volume head register as a pure kernel: every decision about the one linearizable object that holds a volume's mutable state
//! (metastore design v2, "the volume is one register"), proven with Verus and meant to be called verbatim by the head store's CAS loop.
//! Nothing in the data path calls it yet: the layout decision (v1 or v2) comes first, then the wiring.
//!
//! The head is [`Head`]: an incarnation `nonce`, the fence `(token)` of its holder, a [`Life`] (attached or asleep), a definition digest, a
//! manifest reference, and the pack window `[published, reserved)`. A pack of the current generation is *pending* when its seq is in the window;
//! below `published` it is named by the manifest, at or above `reserved` it was never reserved. The register itself is [`Reg`]: absent or
//! one head. [`step`] is the whole transition: from `(register, event)` to a [`Verdict`] and the new register. A refusal changes nothing.
//! The store's CAS makes the register the one the caller read, so deciding on the head read is deciding on the head stored.
//!
//! * [`Event::Create`]: create-only, and the create MINTS the nonce itself (D19): the head's nonce is the create's own `draw` (fresh randomness the
//!   creating node draws at the create), never the incarnation the command carried (`caller_inc`, ignored). The new head is empty (token as
//!   given, window `[0, 0)`). An existing head answers `Exists` and stays.
//! * [`Event::Seize`] (attach, wake): the new token must exceed the head's. It installs the new fence, attaches, and closes the old holder's
//!   window (`published := reserved`: whatever the old holder reserved and never published is garbage on arrival).
//! * [`Event::Reserve`]: the holder widens the window (`reserved += k`) before it PUTs any pack in it.
//! * [`Event::Publish`]: the holder names the next `n` packs of its window (`published += n`) and swaps the manifest in one CAS.
//! * [`Event::Sleep`]: the holder's last publish; it also closes its window and leaves the head `Asleep`.
//! * [`Event::Rebase`]: the holder writes the head with its own view of the window counters (a rebase, a cut, a resize); the counters merge by
//!   max, never overwrite (D15). There is no reaper (D16): a crashed holder's open window closes at the next seize, detach or purge.
//! * [`Event::Delete`]: conditional on the head the deleter read (`seen`, the whole head: the ETag); the same incarnation is implied. It deletes
//!   no pack (D13): the head is the only thing removed; the collector reclaims packs.
//! * [`resolve`]: an ambiguous outcome (timeout, lost response) is resolved by a re-read of the register: it landed, it did not (retry the
//!   transition on what was read), or another writer moved the register (lost). [`reread`]: after a `WrongIncarnation` or `Gone` the re-read
//!   answers `Proceed`, `LineageLost` or `NotFound`, a definite answer for every event kind.
//!
//! The token is the composite `fence_kernel::compose_token(generation, lease revision)` and ORDERS holders. It is NOT a holder identity (equal-token
//! re-attach, the 0/0 caller, handoff adopt and a kill -9 restart share one; D14): what keeps two equal-token writers from corrupting a pack is
//! the content-hash suffix of the pack key, outside this kernel.
//!
//! Premise (the one): a create's `draw` is fresh randomness (128 bits), so it equals no earlier incarnation. Nothing the caller sends can name an
//! incarnation, so a redelivered create after a delete makes a NEW incarnation with an empty window (an ownerless head, a detectable leak),
//! never the old one; the kernel keeps no record of dead incarnations and needs none.
//!
//! Theorems (unbounded, no bound on events, volumes or values):
//! * Fence: [`thm_a_superseded_holder_is_refused`] (one step: a write whose token is not the head's is refused) and
//!   [`thm_a_superseded_holder_is_refused_forever`] (over every event sequence, once the head's token is above the writer's);
//!   [`lemma_a_same_generation_refork_is_fenced`] (a higher lease revision of one generation is a higher token).
//! * Monotone: [`thm_gen_published_and_reserved_never_decrease`] (one step), [`thm_window_counters_monotone`] (every writer merges by max) and
//!   [`thm_floor_holds_over_every_run`] (every run of events).
//! * Window: [`thm_the_window_is_ordered`], [`thm_publish_names_only_the_holders_window`], [`thm_seize_closes_the_window`],
//!   [`thm_sleep_closes_the_window`]. Pack keys: [`thm_late_put_unnamed`], [`thm_a_higher_token_key_is_pending`] (pending fails closed),
//!   [`thm_a_lower_token_key_is_never_pending`], [`thm_a_foreign_key_is_never_pending`].
//! * Incarnation: [`thm_a_deleted_incarnation_refuses_every_event`], [`thm_a_dead_nonce_stays_dead`] (the premise above is its only assumption),
//!   [`thm_create_mints_the_nonce`], [`thm_create_is_create_only`], [`thm_create_makes_an_empty_head`],
//!   [`thm_delete_is_conditional_on_the_head_read`].
//! * Every refusal changes nothing: [`thm_a_refusal_changes_nothing`]; an asleep head is frozen: [`thm_an_asleep_head_is_frozen`]; a head
//!   whose window is inverted serves nothing but its delete: [`thm_a_corrupt_head_serves_nothing`].
//! * Liveness partners (each refusal has its cure): [`lemma_a_create_cures_gone`], [`lemma_a_delete_cures_exists`],
//!   [`lemma_a_seize_cures_fenced`], [`lemma_a_seize_cures_not_attached`], [`lemma_a_higher_seize_cures_stale_gen`],
//!   [`lemma_a_reserve_cures_out_of_window`], [`lemma_a_reread_cures_changed`], [`lemma_a_reread_cures_wrong_incarnation`],
//!   [`lemma_the_whole_head_read_is_deleted`], [`lemma_a_corrupt_head_is_deleted`], [`lemma_exhaustion_ends_with_a_new_incarnation`],
//!   [`lemma_a_correct_write_is_admitted`], [`lemma_resolve_is_total`].
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red in Verus, and `kernels/tests/head_kernel.rs` red): see `Cargo.toml`.

use vstd::prelude::*;

use crate::fence_kernel;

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
    pub token: u128,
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
    /// `draw`: the fresh randomness the creating node draws AT the create (D19: the nonce is minted by the create, never taken from the caller).
    /// `caller_inc`: the incarnation the command carried (a redelivered command's is stale); the kernel ignores it.
    Create { draw: u128, caller_inc: u128, token: u128, def: u128, man: u128 },
    Seize { nonce: u128, token: u128 },
    Reserve { nonce: u128, token: u128, k: u64 },
    Publish { nonce: u128, token: u128, n: u64, man: u128 },
    Sleep { nonce: u128, token: u128, n: u64, man: u128 },
    /// A holder writes the head with its own view of the window counters (a rebase after another field moved, a cut, a resize): the counters
    /// merge by max, never overwrite (D15). Nobody but the holder writes it: there is no reaper (D16).
    Rebase { nonce: u128, token: u128, man: u128, published: u64, reserved: u64 },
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
    /// The writer's `(token)` is not the head's: it was superseded.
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
        Event::Create { draw, .. } => draw,
        Event::Seize { nonce, .. } => nonce,
        Event::Reserve { nonce, .. } => nonce,
        Event::Publish { nonce, .. } => nonce,
        Event::Sleep { nonce, .. } => nonce,
        Event::Delete { seen } => seen.nonce,
        Event::Rebase { nonce, .. } => nonce,
    }
}

/// The fence an event writes with.
pub open spec fn ev_token(ev: Event) -> u128 {
    match ev {
        Event::Create { token, .. } => token,
        Event::Seize { token, .. } => token,
        Event::Reserve { token, .. } => token,
        Event::Publish { token, .. } => token,
        Event::Sleep { token, .. } => token,
        Event::Delete { seen } => seen.token,
        Event::Rebase { token, .. } => token,
    }
}

/// The events only the head's holder may write: reserve, publish, sleep.
pub open spec fn holder_write(ev: Event) -> bool {
    ev is Reserve || ev is Publish || ev is Sleep || ev is Rebase
}

/// The writer's composite token `t` is the head's holder. Exactly the head's fence: a lower token is superseded, and a higher one names a holder the head
/// never granted (a seize CAS precedes every grant), which is as unknown.
pub open spec fn holds_spec(h: Head, t: u128) -> bool {
    if cfg!(feature = "mut_head_publish_admits_older_gen") {
        t <= h.token
    } else {
        t == h.token
    }
}

/// Whether a seize at token `t` may replace a head at `h.token`.
pub open spec fn seize_ok_spec(h: Head, t: u128) -> bool {
    if cfg!(feature = "mut_head_seize_admits_lower") {
        true
    } else if cfg!(feature = "mut_head_seize_admits_equal") {
        t >= h.token
    } else {
        t > h.token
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

/// The fence token a holder writes with, and that the pack keys of its gen carry: the COMPOSITE of the placement generation and the lease
/// revision (`fence_kernel::compose_token`), never the generation alone. Two holders of one generation (a re-fork on the same node bumps only
/// the lease revision) are distinct tokens, so the second fences the first.
pub open spec fn fence_token_spec(generation: u64, lease: u64) -> int {
    if cfg!(feature = "mut_head_token_gen_only") {
        generation as int
    } else {
        fence_kernel::compose_spec(generation, lease)
    }
}

pub fn fence_token(generation: u64, lease: u64) -> (t: u128)
    ensures
        t as int == fence_token_spec(generation, lease),
{
    if cfg!(feature = "mut_head_token_gen_only") {
        generation as u128
    } else {
        fence_kernel::compose_token(generation, lease)
    }
}

/// A pack key `(nonce, token, seq)` is pending (a PUT in flight or landed, not yet named; D15) when it is of the head's incarnation and its token
/// is ABOVE the head's (a seize whose head is not yet read: fail closed) or EQUAL with a seq at or above `published` (the window's top is not
/// consulted: a reserve in flight may be ahead of the head read). Every other key is garbage on arrival: a fenced holder's late PUT (lower token),
/// a published seq, a dead incarnation's.
pub open spec fn pending_spec(h: Head, nonce: u128, t: u128, s: u64) -> bool {
    (nonce == h.nonce || cfg!(feature = "mut_head_pending_ignores_nonce"))
        && (t > h.token && !cfg!(feature = "mut_higher_tok_reads_dead") || t == h.token && h.published <= s)
}

pub open spec fn refuse(v: Verdict, h: Head) -> Out {
    Out { v, reg: Reg::Present(h) }
}

/// A publish (`sleep` false) or the sleep (`sleep` true): the holder names the next `n` packs of its window and swaps the manifest.
pub open spec fn publish_spec(h: Head, t: u128, n: u64, man: u128, sleep: bool) -> Out {
    if !holds_spec(h, t) {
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

pub open spec fn reserve_spec(h: Head, t: u128, k: u64) -> Out {
    if !holds_spec(h, t) {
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

/// A holder's write of the head with its own view `(p, r)` of the window counters: the counters merge by max (D15), so a stale view never lowers
/// them; a view whose window is inverted is refused.
pub open spec fn rebase_spec(h: Head, t: u128, man: u128, p: u64, r: u64) -> Out {
    if !holds_spec(h, t) {
        refuse(Verdict::Fenced, h)
    } else if h.life != Life::Attached && !cfg!(feature = "mut_head_publish_while_asleep") {
        refuse(Verdict::NotAttached, h)
    } else if p > r {
        refuse(Verdict::Corrupt, h)
    } else {
        Out {
            v: Verdict::Ok,
            reg: Reg::Present(Head {
                man,
                published: if cfg!(feature = "mut_rebase_overwrites_window") { p } else if p > h.published { p } else { h.published },
                reserved: if cfg!(feature = "mut_rebase_overwrites_window") { r } else if r > h.reserved { r } else { h.reserved },
                ..h
            }),
        }
    }
}

pub open spec fn seize_spec(h: Head, t: u128) -> Out {
    if !seize_ok_spec(h, t) {
        refuse(Verdict::StaleGen, h)
    } else if h.life == Life::Asleep && cfg!(feature = "mut_head_asleep_never_seized") {
        refuse(Verdict::StaleGen, h)
    } else {
        Out {
            v: Verdict::Ok,
            reg: Reg::Present(Head {
                token: t,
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
        Event::Create { draw, caller_inc, token, def, man } => match reg {
            Reg::Absent => Out {
                v: Verdict::Ok,
                reg: Reg::Present(Head {
                    nonce: if cfg!(feature = "mut_create_takes_caller_inc") { caller_inc } else { draw },
                    token,
                    life: Life::Attached,
                    def,
                    man,
                    published: 0,
                    reserved: 0,
                }),
            },
            Reg::Present(h) => if cfg!(feature = "mut_head_create_overwrites") {
                Out {
                    v: Verdict::Ok,
                    reg: Reg::Present(Head { nonce: draw, token, life: Life::Attached, def, man, published: 0, reserved: 0 }),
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
                    Event::Seize { token, .. } => seize_spec(h, token),
                    Event::Reserve { token, k, .. } => reserve_spec(h, token, k),
                    Event::Publish { token, n, man, .. } => publish_spec(h, token, n, man, false),
                    Event::Sleep { token, n, man, .. } => publish_spec(h, token, n, man, true),
                    Event::Rebase { token, man, published, reserved, .. } => rebase_spec(h, token, man, published, reserved),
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
#[allow(clippy::match_like_matches_macro)]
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
    a.nonce == b.nonce && a.token == b.token && life_eq(a.life, b.life) && a.def == b.def && a.man == b.man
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

pub fn is_pending(h: &Head, nonce: u128, t: u128, s: u64) -> (r: bool)
    ensures
        r == pending_spec(*h, nonce, t, s),
{
    (nonce == h.nonce || cfg!(feature = "mut_head_pending_ignores_nonce"))
        && (t > h.token && !cfg!(feature = "mut_higher_tok_reads_dead") || t == h.token && h.published <= s)
}

pub fn head_ok_exec(h: &Head) -> (r: bool)
    ensures
        r == head_ok(*h),
{
    h.published <= h.reserved
}

pub fn holds(h: &Head, t: u128) -> (r: bool)
    ensures
        r == holds_spec(*h, t),
{
    if cfg!(feature = "mut_head_publish_admits_older_gen") {
        t <= h.token
    } else {
        t == h.token
    }
}

pub fn seize_ok(h: &Head, t: u128) -> (r: bool)
    ensures
        r == seize_ok_spec(*h, t),
{
    if cfg!(feature = "mut_head_seize_admits_lower") {
        true
    } else if cfg!(feature = "mut_head_seize_admits_equal") {
        t >= h.token
    } else {
        t > h.token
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

fn publish(h: &Head, t: u128, n: u64, man: u128, sleep: bool) -> (o: Out)
    ensures
        o == publish_spec(*h, t, n, man, sleep),
{
    if !holds(h, t) {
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
                token: h.token,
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
                token: h.token,
                life: h.life,
                def: h.def,
                man,
                published: ((h.published as u128) + (n as u128)) as u64,
                reserved: h.reserved,
            }),
        }
    }
}

fn reserve(h: &Head, t: u128, k: u64) -> (o: Out)
    ensures
        o == reserve_spec(*h, t, k),
{
    if !holds(h, t) {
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
                token: h.token,
                life: h.life,
                def: h.def,
                man: h.man,
                published: h.published,
                reserved,
            }),
        }
    }
}

fn rebase(h: &Head, t: u128, man: u128, p: u64, r: u64) -> (o: Out)
    ensures
        o == rebase_spec(*h, t, man, p, r),
{
    if !holds(h, t) {
        Out { v: Verdict::Fenced, reg: Reg::Present(*h) }
    } else if !life_eq(h.life, Life::Attached) && !cfg!(feature = "mut_head_publish_while_asleep") {
        Out { v: Verdict::NotAttached, reg: Reg::Present(*h) }
    } else if p > r {
        Out { v: Verdict::Corrupt, reg: Reg::Present(*h) }
    } else {
        let published = if cfg!(feature = "mut_rebase_overwrites_window") || p > h.published { p } else { h.published };
        let reserved = if cfg!(feature = "mut_rebase_overwrites_window") || r > h.reserved { r } else { h.reserved };
        Out {
            v: Verdict::Ok,
            reg: Reg::Present(Head { nonce: h.nonce, token: h.token, life: h.life, def: h.def, man, published, reserved }),
        }
    }
}

fn seize(h: &Head, t: u128) -> (o: Out)
    ensures
        o == seize_spec(*h, t),
{
    if !seize_ok(h, t) || (life_eq(h.life, Life::Asleep) && cfg!(feature = "mut_head_asleep_never_seized")) {
        Out { v: Verdict::StaleGen, reg: Reg::Present(*h) }
    } else {
        Out {
            v: Verdict::Ok,
            reg: Reg::Present(Head {
                nonce: h.nonce,
                token: t,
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
        Event::Create { draw, caller_inc, token, def, man } => match reg {
            Reg::Absent => Out {
                v: Verdict::Ok,
                reg: Reg::Present(Head {
                    nonce: if cfg!(feature = "mut_create_takes_caller_inc") { caller_inc } else { draw },
                    token,
                    life: Life::Attached,
                    def,
                    man,
                    published: 0,
                    reserved: 0,
                }),
            },
            Reg::Present(_) => if cfg!(feature = "mut_head_create_overwrites") {
                Out {
                    v: Verdict::Ok,
                    reg: Reg::Present(Head { nonce: draw, token, life: Life::Attached, def, man, published: 0, reserved: 0 }),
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
        Event::Rebase { nonce, token, man, published, reserved } => match reg {
            Reg::Absent => Out { v: Verdict::Gone, reg },
            Reg::Present(h) => if h.nonce != nonce && !cfg!(feature = "mut_head_ignores_nonce") {
                Out { v: Verdict::WrongIncarnation, reg }
            } else if !head_ok_exec(&h) && !cfg!(feature = "mut_head_corrupt_head_serves") {
                Out { v: Verdict::Corrupt, reg }
            } else {
                rebase(&h, token, man, published, reserved)
            },
        },
        Event::Seize { nonce, token } => match reg {
            Reg::Absent => Out { v: Verdict::Gone, reg },
            Reg::Present(h) => if h.nonce != nonce && !cfg!(feature = "mut_head_ignores_nonce") {
                Out { v: Verdict::WrongIncarnation, reg }
            } else if !head_ok_exec(&h) && !cfg!(feature = "mut_head_corrupt_head_serves") {
                Out { v: Verdict::Corrupt, reg }
            } else {
                seize(&h, token)
            },
        },
        Event::Reserve { nonce, token, k } => match reg {
            Reg::Absent => Out { v: Verdict::Gone, reg },
            Reg::Present(h) => if h.nonce != nonce && !cfg!(feature = "mut_head_ignores_nonce") {
                Out { v: Verdict::WrongIncarnation, reg }
            } else if !head_ok_exec(&h) && !cfg!(feature = "mut_head_corrupt_head_serves") {
                Out { v: Verdict::Corrupt, reg }
            } else {
                reserve(&h, token, k)
            },
        },
        Event::Publish { nonce, token, n, man } => match reg {
            Reg::Absent => Out { v: Verdict::Gone, reg },
            Reg::Present(h) => if h.nonce != nonce && !cfg!(feature = "mut_head_ignores_nonce") {
                Out { v: Verdict::WrongIncarnation, reg }
            } else if !head_ok_exec(&h) && !cfg!(feature = "mut_head_corrupt_head_serves") {
                Out { v: Verdict::Corrupt, reg }
            } else {
                publish(&h, token, n, man, false)
            },
        },
        Event::Sleep { nonce, token, n, man } => match reg {
            Reg::Absent => Out { v: Verdict::Gone, reg },
            Reg::Present(h) => if h.nonce != nonce && !cfg!(feature = "mut_head_ignores_nonce") {
                Out { v: Verdict::WrongIncarnation, reg }
            } else if !head_ok_exec(&h) && !cfg!(feature = "mut_head_corrupt_head_serves") {
                Out { v: Verdict::Corrupt, reg }
            } else {
                publish(&h, token, n, man, true)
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

/// Fence: a holder-write whose `(token)` is not the head's, to the head's incarnation, is refused.
pub proof fn thm_a_superseded_holder_is_refused(h: Head, ev: Event)
    requires
        holder_write(ev),
        ev_nonce(ev) == h.nonce,
        ev_token(ev) != h.token,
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
            &&& h2.token >= h.token
            &&& h2.published >= h.published
            &&& h2.reserved >= h.reserved
        }),
{
}

/// D15: every writer merges the window counters by max: no event, a rebase with a stale view included, lowers published or reserved, and a
/// rebase raises each to the larger of the head's and its own view.
pub proof fn thm_window_counters_monotone(h: Head, ev: Event)
    requires
        head_ok(h),
    ensures
        step_spec(Reg::Present(h), ev).reg is Present ==> ({
            let h2 = step_spec(Reg::Present(h), ev).reg->Present_0;
            &&& h2.published >= h.published
            &&& h2.reserved >= h.reserved
        }),
        (ev is Rebase && step_spec(Reg::Present(h), ev).v == Verdict::Ok) ==> ({
            let h2 = step_spec(Reg::Present(h), ev).reg->Present_0;
            &&& h2.published >= ev->Rebase_published
            &&& h2.reserved >= ev->Rebase_reserved
            &&& h2.published == h.published || h2.published == ev->Rebase_published
            &&& h2.reserved == h.reserved || h2.reserved == ev->Rebase_reserved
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

/// Window: an admitted publish is the holder's token naming the `n` packs from `published`, all below `reserved`; the head
/// after names exactly them.
pub proof fn thm_publish_names_only_the_holders_window(h: Head, ev: Event)
    requires
        ev is Publish,
        ev_nonce(ev) == h.nonce,
        step_spec(Reg::Present(h), ev).v == Verdict::Ok,
    ensures
        ev_token(ev) == h.token,
        h.life == Life::Attached,
        h.published + ev->Publish_n <= h.reserved,
        step_spec(Reg::Present(h), ev).reg->Present_0.published == h.published + ev->Publish_n,
        step_spec(Reg::Present(h), ev).reg->Present_0.token == h.token,
{
}

/// A seize raises the generation strictly, and closes whatever window the old holder had open.
pub proof fn thm_seize_closes_the_window(h: Head, ev: Event)
    requires
        ev is Seize,
        ev_nonce(ev) == h.nonce,
        step_spec(Reg::Present(h), ev).v == Verdict::Ok,
    ensures
        ev_token(ev) > h.token,
        step_spec(Reg::Present(h), ev).reg->Present_0.token == ev_token(ev),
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

/// D19: the create mints the nonce itself. The head's nonce is the create's own draw, whatever incarnation the command carried (`caller_inc`):
/// the same create with two different carried incarnations makes the same head, so a redelivered command cannot name a dead incarnation.
pub proof fn thm_create_mints_the_nonce(draw: u128, a: u128, b: u128, token: u128, def: u128, man: u128)
    ensures
        step_spec(Reg::Absent, Event::Create { draw, caller_inc: a, token, def, man }) == step_spec(Reg::Absent, Event::Create { draw, caller_inc: b, token, def, man }),
        step_spec(Reg::Absent, Event::Create { draw, caller_inc: a, token, def, man }).reg->Present_0.nonce == draw,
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
            &&& h.token == ev_token(ev)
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

// ---- pack keys: pending, late, foreign -------------------------------------------------------------------------------------------------

/// A key of another incarnation is never pending (matrix N2).
pub proof fn thm_a_foreign_key_is_never_pending(h: Head, nonce: u128, t: u128, s: u64)
    requires
        nonce != h.nonce,
    ensures
        !pending_spec(h, nonce, t, s),
{
}

/// A key under a lower token is never pending: the holder it belonged to was superseded.
pub proof fn thm_a_lower_token_key_is_never_pending(h: Head, t: u128, s: u64)
    requires
        t < h.token,
    ensures
        !pending_spec(h, h.nonce, t, s),
{
}

/// D15, pending fails closed: a key of the head's incarnation under a HIGHER token (a seize whose head the reader has not seen) is pending at
/// any seq; under the head's own token it is pending from `published` up, with no upper bound (a reserve in flight).
pub proof fn thm_a_higher_token_key_is_pending(h: Head, t: u128, s: u64)
    requires
        t > h.token,
    ensures
        pending_spec(h, h.nonce, t, s),
        s >= h.published ==> pending_spec(h, h.nonce, h.token, s),
{
}

/// A publish names exactly the next `n` seqs of its own key space, each pending before and none after: a seq is named once.
pub proof fn thm_publish_names_only_pending_keys(h: Head, ev: Event, s: u64)
    requires
        ev is Publish,
        ev_nonce(ev) == h.nonce,
        step_spec(Reg::Present(h), ev).v == Verdict::Ok,
    ensures
        (h.published <= s && s < h.published + ev->Publish_n) ==> pending_spec(h, h.nonce, ev_token(ev), s),
        (h.published <= s && s < h.published + ev->Publish_n) ==> !pending_spec(step_spec(Reg::Present(h), ev).reg->Present_0, h.nonce, ev_token(ev), s),
{
}

/// Matrix L4 / W5, a late PUT is never named: after a seize or a sleep, every seq below what the old holder had reserved, under the old
/// holder's token or a lower one, is not pending in any incarnation, so a late PUT of the fenced holder is garbage on arrival and no publish
/// can name it.
pub proof fn thm_late_put_unnamed(h: Head, ev: Event, nonce: u128, t: u128, s: u64)
    requires
        ev is Seize || ev is Sleep,
        ev_nonce(ev) == h.nonce,
        step_spec(Reg::Present(h), ev).v == Verdict::Ok,
        s < h.reserved,
        t <= h.token,
    ensures
        !pending_spec(step_spec(Reg::Present(h), ev).reg->Present_0, nonce, t, s),
{
}

/// A reserve extends the window from the top: the new seqs lie above every seq this incarnation ever reserved (a key is created once).
pub proof fn thm_a_reserve_extends_from_the_top(h: Head, ev: Event)
    requires
        ev is Reserve,
        ev_nonce(ev) == h.nonce,
        step_spec(Reg::Present(h), ev).v == Verdict::Ok,
    ensures
        step_spec(Reg::Present(h), ev).reg->Present_0.reserved == h.reserved + ev->Reserve_k,
{
}

/// Matrix L1: of two racing seizes only the higher token is the holder after, in either order.
pub proof fn thm_of_two_racing_seizes_only_the_higher_holds(h: Head, ta: u128, tb: u128)
    requires
        head_ok(h),
    ensures
        ({
            let a = Event::Seize { nonce: h.nonce, token: ta };
            let b = Event::Seize { nonce: h.nonce, token: tb };
            let ab = step_spec(step_spec(Reg::Present(h), a).reg, b).reg->Present_0.token;
            let ba = step_spec(step_spec(Reg::Present(h), b).reg, a).reg->Present_0.token;
            &&& ab == if ta > h.token && ta >= tb { ta } else if tb > h.token { tb } else { h.token }
            &&& ba == ab
        }),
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

/// No create of the sequence DRAWS incarnation `n` (`ev_nonce` of a create is its draw; the incarnation a command carries is not a draw). The one premise: a create's draw is fresh randomness, so it equals no earlier incarnation. The caller's incarnation never enters ([`thm_create_mints_the_nonce`]).
pub open spec fn no_create_of(evs: Seq<Event>, n: u128) -> bool {
    forall|i: int| 0 <= i < evs.len() ==> !(#[trigger] evs[i] is Create && ev_nonce(evs[i]) == n)
}

/// The floor of incarnation `n`: if the register holds it, its generation, published and reserved are at least these.
pub open spec fn floor_holds(reg: Reg, n: u128, g: u128, p: u64, rs: u64) -> bool {
    match reg {
        Reg::Absent => true,
        Reg::Present(h) => h.nonce != n || (h.token >= g && h.published >= p && h.reserved >= rs),
    }
}

proof fn lemma_step_keeps_the_floor(reg: Reg, ev: Event, n: u128, g: u128, p: u64, rs: u64)
    requires
        floor_holds(reg, n, g, p, rs),
        !(ev is Create && ev_nonce(ev) == n),
        reg is Present ==> head_ok(reg->Present_0),
    ensures
        floor_holds(step_spec(reg, ev).reg, n, g, p, rs),
{
}

/// The step keeps a window's order and, from a head, its incarnation.
proof fn lemma_run_keeps_the_floor(reg: Reg, evs: Seq<Event>, n: u128, g: u128, p: u64, rs: u64)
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
        floor_holds(run(Reg::Present(h), evs), h.nonce, h.token, h.published, h.reserved),
{
    lemma_run_keeps_the_floor(Reg::Present(h), evs, h.nonce, h.token, h.published, h.reserved);
}

/// Fence over every run: a holder whose generation is below the head's at the start is refused after any events (a seize that superseded it, any
/// number of later events), for as long as no create reuses the incarnation.
pub proof fn thm_a_superseded_holder_is_refused_forever(h: Head, evs: Seq<Event>, ev: Event)
    requires
        head_ok(h),
        no_create_of(evs, h.nonce),
        holder_write(ev),
        ev_nonce(ev) == h.nonce,
        ev_token(ev) < h.token,
    ensures
        step_spec(run(Reg::Present(h), evs), ev).v != Verdict::Ok,
{
    thm_floor_holds_over_every_run(h, evs);
    let r = run(Reg::Present(h), evs);
    match r {
        Reg::Absent => {}
        Reg::Present(h2) => {
            if h2.nonce == h.nonce {
                assert(h2.token >= h.token);
                assert(ev_token(ev) != h2.token);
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


// ---- WrongIncarnation: the re-read gives a definite answer ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reread {
    /// The register holds the incarnation the caller named: proceed on it.
    Proceed,
    /// The register holds another incarnation: the one the caller named is gone (`lineage_lost`).
    LineageLost,
    /// The register is empty (`not_found`).
    NotFound,
}

pub open spec fn reread_spec(reg: Reg, n: u128) -> Reread {
    match reg {
        Reg::Absent => Reread::NotFound,
        Reg::Present(h) => if h.nonce == n { Reread::Proceed } else { Reread::LineageLost },
    }
}

/// What a caller does after a `WrongIncarnation`, `Gone` or `Changed`: re-read the register and ask.
pub fn reread(reg: &Reg, n: u128) -> (r: Reread)
    ensures
        r == reread_spec(*reg, n),
{
    match reg {
        Reg::Absent => Reread::NotFound,
        Reg::Present(h) => if h.nonce == n { Reread::Proceed } else { Reread::LineageLost },
    }
}

/// The event retargeted at incarnation `n` (a delete or close re-reads its `seen` as the head now held).
pub open spec fn with_nonce(ev: Event, n: u128) -> Event {
    match ev {
        Event::Create { .. } => ev,
        Event::Seize { token, .. } => Event::Seize { nonce: n, token },
        Event::Reserve { token, k, .. } => Event::Reserve { nonce: n, token, k },
        Event::Publish { token, n: c, man, .. } => Event::Publish { nonce: n, token, n: c, man },
        Event::Sleep { token, n: c, man, .. } => Event::Sleep { nonce: n, token, n: c, man },
        Event::Delete { seen } => Event::Delete { seen: Head { nonce: n, ..seen } },
        Event::Rebase { token, man, published, reserved, .. } => Event::Rebase { nonce: n, token, man, published, reserved },
    }
}

/// The cure of `WrongIncarnation`, for EVERY event kind but a create: an event naming another incarnation than the head's is refused and the
/// register is untouched; the re-read answers `LineageLost` (definite: the incarnation the caller named is gone, and the caller stops); a caller
/// that adopts the head's incarnation (retargets the event) is not refused as `WrongIncarnation` again. An empty register answers `NotFound`
/// (`Gone`), also definite: [`lemma_a_create_cures_gone`].
pub proof fn lemma_a_reread_cures_wrong_incarnation(h: Head, ev: Event)
    requires
        !(ev is Create),
        ev_nonce(ev) != h.nonce,
    ensures
        step_spec(Reg::Present(h), ev).v == Verdict::WrongIncarnation,
        step_spec(Reg::Present(h), ev).reg == Reg::Present(h),
        reread_spec(Reg::Present(h), ev_nonce(ev)) == Reread::LineageLost,
        reread_spec(Reg::Present(h), h.nonce) == Reread::Proceed,
        step_spec(Reg::Present(h), with_nonce(ev, h.nonce)).v != Verdict::WrongIncarnation,
        step_spec(Reg::Absent, ev).v == Verdict::Gone,
        reread_spec(Reg::Absent, ev_nonce(ev)) == Reread::NotFound,
{
}

// ---- the token is the composite (it orders holders; equal tokens are NOT one holder: D14) -----------------------------------------------------------------------------------------------------

/// A same-generation re-fork on the same node (a higher lease revision) fences its predecessor: its seize is admitted, and the old holder's
/// next write is refused.
pub proof fn lemma_a_same_generation_refork_is_fenced(h: Head, generation: u64, l1: u64, l2: u64, n: u64, man: u128)
    requires
        head_ok(h),
        l1 < l2,
        h.token as int == fence_token_spec(generation, l1),
    ensures
        step_spec(Reg::Present(h), Event::Seize { nonce: h.nonce, token: fence_token_spec(generation, l2) as u128 }).v == Verdict::Ok,
        step_spec(
            step_spec(Reg::Present(h), Event::Seize { nonce: h.nonce, token: fence_token_spec(generation, l2) as u128 }).reg,
            Event::Publish { nonce: h.nonce, token: h.token, n, man },
        ).v != Verdict::Ok,
{
    fence_kernel::lemma_token_order(generation, l1, generation, l2);
    fence_kernel::lemma_token_injective(generation, l1, generation, l2);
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
pub proof fn lemma_a_seize_cures_fenced(h: Head, token: u128, man: u128)
    requires
        head_ok(h),
        token > h.token,
    ensures
        step_spec(Reg::Present(h), Event::Seize { nonce: h.nonce, token }).v == Verdict::Ok,
        step_spec(
            step_spec(Reg::Present(h), Event::Seize { nonce: h.nonce, token }).reg,
            Event::Publish { nonce: h.nonce, token, n: 0, man },
        ).v == Verdict::Ok,
{
}

/// NotAttached: a seize wakes an asleep head, and its holder then writes.
pub proof fn lemma_a_seize_cures_not_attached(h: Head, token: u128, k: u64)
    requires
        head_ok(h),
        h.life == Life::Asleep,
        token > h.token,
        h.reserved + k <= u64::MAX,
    ensures
        step_spec(
            step_spec(Reg::Present(h), Event::Seize { nonce: h.nonce, token }).reg,
            Event::Reserve { nonce: h.nonce, token, k },
        ).v == Verdict::Ok,
{
}

/// StaleGen: the caller raises its generation and seizes: any generation above the head's is admitted, whatever the life.
pub proof fn lemma_a_higher_seize_cures_stale_gen(h: Head, token: u128)
    requires
        head_ok(h),
        token > h.token,
    ensures
        step_spec(Reg::Present(h), Event::Seize { nonce: h.nonce, token }).v == Verdict::Ok,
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
        step_spec(Reg::Present(h), Event::Reserve { nonce: h.nonce, token: h.token, k: n }).v == Verdict::Ok,
        step_spec(
            step_spec(Reg::Present(h), Event::Reserve { nonce: h.nonce, token: h.token, k: n }).reg,
            Event::Publish { nonce: h.nonce, token: h.token, n, man },
        ).v == Verdict::Ok,
{
}

/// Exhausted: the seq space of an incarnation ends only with its head: a delete and a create make a new incarnation whose reserve is
/// admitted.
pub proof fn lemma_exhaustion_ends_with_a_new_incarnation(h: Head, nonce2: u128, k: u64)
    ensures
        step_spec(
            step_spec(step_spec(Reg::Present(h), Event::Delete { seen: h }).reg, Event::Create { draw: nonce2, caller_inc: 0, token: 0, def: h.def, man: h.man }).reg,
            Event::Reserve { nonce: nonce2, token: 0, k },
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
        ev_token(ev) == h.token,
        ev is Publish ==> h.published + ev->Publish_n <= h.reserved,
        ev is Sleep ==> h.published + ev->Sleep_n <= h.reserved,
        ev is Reserve ==> h.reserved + ev->Reserve_k <= u64::MAX,
        ev is Rebase ==> ev->Rebase_published <= ev->Rebase_reserved,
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
