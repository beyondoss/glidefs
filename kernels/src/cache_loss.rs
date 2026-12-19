//! What an export's attach does when its local cache may have been lost (bug 22), as one pure function proven with Verus, called verbatim by the
//! router's attach (`block/router.rs`) and by the handoff model.
//!
//! An acknowledged FLUSH is durable on the local cache only; publication to the store is async. If the cache directory is lost (node or SSD
//! loss) and the export is attached again with an empty one, the open path would serve the last published head: the acknowledged writes are gone
//! and nothing says so. The head therefore carries a writer mark (`head_kernel::Head::mark`): the attach id of a writer that has not drained.
//! The attach sets it by the seize's own CAS; the drain that publishes everything clears it (`FreshEvent::Clear`); the operator's rollback accepts
//! the loss and clears it (`FreshEvent::Rollback`).
//!
//! * [`attach_verdict`]: from the head's mark and the attach id the cache directory holds (`Local`), `Proceed` (no mark: a normal attach, which sets
//!   its own), `Replay` (the mark is ours: the cache holds the writes it stands for, the open replays them) or `CacheLost` (a mark the cache does
//!   not own: typed refusal, never an open).
//! * [`thm_an_empty_cache_never_proceeds_over_a_mark`]: no `Proceed` over a mark, and in particular none with an absent cache.
//! * [`thm_a_cache_replays_only_its_own_mark`]: `Replay` exactly when the mark is the cache's own id.
//! * Liveness partners: [`lemma_a_cleared_mark_lets_a_fresh_attach_proceed`] and
//!   [`lemma_a_delivered_drain_ranks_the_head_down_and_a_fresh_attach_proceeds`] (a ranking over a sequence of writes under the named axiom
//!   DRAIN-DELIVERED: the writer is not superseded before its clear; the kernel's `Clear` is derived `Ok`, not assumed),
//!   [`lemma_a_rollback_lets_a_fresh_attach_proceed`] and [`lemma_an_attach_that_set_its_mark_replays_after_a_restart`].
//!
//! Mutation (`scripts/verify-kernels.sh --features mut_x` must go red): `mut_cache_loss_today` is main before this module: the open path reads no
//! mark (every verdict is `Proceed`) and sets none (`mark_to_set` is `0`, so no `.attach` is written and no head gains a mark).

#[cfg_attr(not(verus_only), allow(unused_imports))] // used inside `verus!` only: a build without Verus strips the proofs that name them
use crate::head_kernel::{self as hk, FreshEvent, Head, OwnedEvent};
use vstd::prelude::*;

verus! {

/// What the cache directory holds of the attach that last wrote to it: nothing (a fresh or lost directory), or the attach id it persisted
/// (before the attach's seize set the same id in the head).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Local {
    Absent,
    Attached(u128),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    /// No writer mark: open normally and set a new one.
    Proceed,
    /// The mark is this cache's own: open normally, the WAL replay recovers what the mark stands for.
    Replay,
    /// The head says a writer has unpublished acknowledged writes and this cache is not that writer's: refuse (`CacheError::CacheLost`).
    CacheLost,
}

pub open spec fn verdict_spec(mark: u128, local: Local) -> Verdict {
    if mark == 0 {
        Verdict::Proceed
    } else if local == Local::Attached(mark) {
        Verdict::Replay
    } else {
        Verdict::CacheLost
    }
}

#[cfg(not(feature = "mut_cache_loss_today"))]
pub fn attach_verdict(mark: u128, local: Local) -> (v: Verdict)
    ensures
        v == verdict_spec(mark, local),
{
    if mark == 0 {
        Verdict::Proceed
    } else if matches!(local, Local::Attached(id) if id == mark) {
        Verdict::Replay
    } else {
        Verdict::CacheLost
    }
}

/// Mutation: main's open path, which reads no mark.
#[cfg(feature = "mut_cache_loss_today")]
pub fn attach_verdict(mark: u128, local: Local) -> (v: Verdict)
    ensures
        v == verdict_spec(mark, local),
{
    Verdict::Proceed
}

/// The mark the attach's seize carries: its own id when the verdict is `Proceed` (the head holds none), nothing (`0`: leave it) otherwise. A `Replay`
/// finds its own id already in the head; a `CacheLost` attach never seizes.
pub open spec fn mark_to_set_spec(v: Verdict, id: u128) -> u128 {
    // `mut_cache_loss_today`: main sets no mark and persists no `.attach` (the seize carries `0`).
    if v == Verdict::Proceed && !cfg!(feature = "mut_cache_loss_today") { id } else { 0 }
}

pub fn mark_to_set(v: Verdict, id: u128) -> (m: u128)
    ensures
        m == mark_to_set_spec(v, id),
{
    if matches!(v, Verdict::Proceed) && !cfg!(feature = "mut_cache_loss_today") { id } else { 0 }
}

/// The rule: a cache never proceeds over an undrained mark, whatever it holds, and in particular an absent one (a lost or fresh directory) never does.
pub proof fn thm_an_empty_cache_never_proceeds_over_a_mark(mark: u128, local: Local)
    ensures
        verdict_spec(mark, local) == Verdict::Proceed ==> mark == 0,
        mark != 0 && local == Local::Absent ==> verdict_spec(mark, local) == Verdict::CacheLost,
{
}

/// A cache replays only the writes of its own attach: `Replay` exactly when the mark is the id the directory persisted.
pub proof fn thm_a_cache_replays_only_its_own_mark(mark: u128, local: Local)
    ensures
        verdict_spec(mark, local) == Verdict::Replay <==> (mark != 0 && local == Local::Attached(mark)),
{
}

/// Liveness (the named axiom: the clearing CAS is admitted, which `head_kernel` proves for a writer that passes the fence): a head whose mark the
/// drain cleared lets any later attach proceed, whatever its cache holds.
pub proof fn lemma_a_cleared_mark_lets_a_fresh_attach_proceed(pred: Head, held: u128, local: Local)
    requires
        pred.life == hk::Life::Live,
        pred.ver < u64::MAX,
        held != hk::TOK_MAX,
        held >= pred.tok,
    ensures
        hk::step_fresh_spec(pred, FreshEvent::Clear { inc: pred.inc, held }) is Ok,
        verdict_spec(hk::made_f(pred, FreshEvent::Clear { inc: pred.inc, held }).mark, local) == Verdict::Proceed,
{
    hk::thm_a_clear_leaves_no_mark(pred, FreshEvent::Clear { inc: pred.inc, held });
}

/// The mark's rank: `1` while a writer's acknowledged writes may be unpublished, `0` once none are.
pub open spec fn mark_rank(h: Head) -> int {
    if h.mark == 0 { 0 } else { 1 }
}

/// A ranking, with no step but an attach able to raise it: any write that is admitted leaves the rank where it was or lowers it, except a `Seize`
/// over a head with no mark (an attach that `Proceed`ed, which sets its own). So the rank only rises at an attach whose verdict was `Proceed`.
pub proof fn lemma_only_a_proceeding_attach_raises_the_mark_rank(pred: Head, ev: FreshEvent)
    requires
        hk::step_fresh_spec(pred, ev) is Ok,
        mark_rank(hk::made_f(pred, ev)) > mark_rank(pred),
    ensures
        ev is Seize,
        pred.mark == 0,
        verdict_spec(pred.mark, Local::Absent) == Verdict::Proceed,
{
    hk::thm_a_mark_rises_only_at_a_seize(pred, ev);
}

/// An owner's write (a flush, a compaction, a cut) never moves the rank: only the drain lowers it and only a proceeding attach raises it.
pub proof fn lemma_an_owner_write_keeps_the_mark_rank(pred: Head, ev: hk::OwnedEvent)
    requires
        hk::step_owned_spec(pred, ev) is Ok,
    ensures
        mark_rank(hk::made_o(pred, ev)) == mark_rank(pred),
{
    hk::thm_an_owner_write_keeps_the_mark(pred, ev);
}

/// A write the head register sees, from any writer: the event of one of the two step functions.
pub enum TEv {
    Fresh(FreshEvent),
    Owned(OwnedEvent),
}

/// The head after one write: the step if the kernel admits it, else the head as it was (a refused write changes nothing; the writer retries).
pub open spec fn step_or_stay(h: Head, ev: TEv) -> Head {
    match ev {
        TEv::Fresh(f) => if hk::step_fresh_spec(h, f) is Ok { hk::made_f(h, f) } else { h },
        TEv::Owned(o) => if hk::step_owned_spec(h, o) is Ok { hk::made_o(h, o) } else { h },
    }
}

/// The head after a sequence of writes, from `h`.
pub open spec fn run(h: Head, tr: Seq<TEv>) -> Head
    decreases tr.len(),
{
    if tr.len() == 0 { h } else { step_or_stay(run(h, tr.drop_last()), tr.last()) }
}

/// A write that cannot supersede a writer holding `held`: it raises no token above it and does not purge the head. Every write another holder can make
/// before the drain's clear is one of these, or it fences the writer (a higher seize, a rollback) and the writer has nothing to clear.
pub open spec fn leaves_the_writer_standing(ev: TEv, held: u128) -> bool {
    match ev {
        TEv::Fresh(FreshEvent::Seize { tok, .. }) => tok <= held,
        TEv::Fresh(FreshEvent::Rollback { .. }) => false,
        TEv::Fresh(FreshEvent::Claim { .. }) => false,
        TEv::Fresh(FreshEvent::Clear { .. }) => true,
        TEv::Fresh(FreshEvent::Resize { .. }) => true,
        TEv::Owned(OwnedEvent::Commit { held: h2, .. }) => h2 <= held,
        TEv::Owned(OwnedEvent::Live { .. }) => true,
    }
}

/// A write that sets a writer mark: the attach that `Proceed`ed.
pub open spec fn sets_a_mark(ev: TEv) -> bool {
    match ev {
        TEv::Fresh(FreshEvent::Seize { mark, .. }) => mark != 0,
        _ => false,
    }
}

/// The writer still holds the head: the same incarnation, `Live`, its token not below the head's.
pub open spec fn standing(h: Head, inc: u128, held: u128) -> bool {
    h.inc == inc && h.life == hk::Life::Live && h.tok <= held
}

/// One write that leaves the writer standing keeps it standing and bumps `ver` by at most one.
proof fn lemma_a_standing_writer_survives_a_write(h: Head, ev: TEv, inc: u128, held: u128)
    requires
        standing(h, inc, held),
        held != hk::TOK_MAX,
        leaves_the_writer_standing(ev, held),
    ensures
        standing(step_or_stay(h, ev), inc, held),
        step_or_stay(h, ev).ver as int <= h.ver as int + 1,
{
    match ev {
        TEv::Fresh(f) => {
            if hk::step_fresh_spec(h, f) is Ok {
                hk::thm_an_admitted_write_keeps_the_incarnation_and_moves_the_token_by_its_event(h, f);
            }
        },
        TEv::Owned(o) => {
            if hk::step_owned_spec(h, o) is Ok {
                hk::thm_an_admitted_owner_write_keeps_the_incarnation_and_sets_its_token(h, o);
            }
        },
    }
}

/// The writer stays standing through every prefix of writes that leave it standing, and `ver` moves at most once per write.
proof fn lemma_a_standing_writer_survives_a_prefix(pred: Head, tr: Seq<TEv>, held: u128, k: int)
    requires
        standing(pred, pred.inc, held),
        held != hk::TOK_MAX,
        0 <= k <= tr.len(),
        forall|j: int| 0 <= j < k ==> leaves_the_writer_standing(#[trigger] tr[j], held),
    ensures
        standing(run(pred, tr.take(k)), pred.inc, held),
        run(pred, tr.take(k)).ver as int <= pred.ver as int + k,
    decreases k,
{
    if k > 0 {
        lemma_a_standing_writer_survives_a_prefix(pred, tr, held, k - 1);
        assert(tr.take(k).drop_last() =~= tr.take(k - 1));
        assert(tr.take(k).last() == tr[k - 1]);
        lemma_a_standing_writer_survives_a_write(run(pred, tr.take(k - 1)), tr[k - 1], pred.inc, held);
    }
}

/// With no write that sets a mark, a head with no mark has none after any number of writes (the rank never rises but at a proceeding attach).
proof fn lemma_no_marking_write_keeps_the_rank_at_zero(h0: Head, tr: Seq<TEv>, from: int, k: int)
    requires
        0 <= from <= k <= tr.len(),
        run(h0, tr.take(from)).mark == 0,
        forall|j: int| from <= j < k ==> !sets_a_mark(#[trigger] tr[j]),
    ensures
        run(h0, tr.take(k)).mark == 0,
    decreases k - from,
{
    if k > from {
        lemma_no_marking_write_keeps_the_rank_at_zero(h0, tr, from, k - 1);
        assert(tr.take(k).drop_last() =~= tr.take(k - 1));
        assert(tr.take(k).last() == tr[k - 1]);
        let prev = run(h0, tr.take(k - 1));
        match tr[k - 1] {
            TEv::Fresh(f) => {
                if hk::step_fresh_spec(prev, f) is Ok {
                    hk::thm_a_mark_rises_only_at_a_seize(prev, f);
                }
            },
            TEv::Owned(o) => {
                if hk::step_owned_spec(prev, o) is Ok {
                    hk::thm_an_owner_write_keeps_the_mark(prev, o);
                }
            },
        }
    }
}

/// Liveness under a NAMED fairness axiom, as a ranking over a step sequence, and it does not assume the clear is admitted.
///
/// Axiom DRAIN-DELIVERED: the writer that drained is not superseded before its clear is delivered: no write between its attach and its clear fences it
/// (`leaves_the_writer_standing`: no seize at a token above its own, no rollback, no purge claim, no commit under a higher one), and its clear reaches the
/// head register (`HeadHandle::clear_mark` re-reads and retries a lost race, `Site::ManifestRebase`). That is a fact about the writes around the clear,
/// not about the clear: the lemma derives from it, write by write through the kernel's own steps, that the writer still stands at the clear, and the
/// kernel (`step_fresh_spec`'s `Clear`) admits it, whatever else the head's other writers did in between. A superseded writer has nothing to clear
/// (the rollback or the newer attach moved the mark: `lemma_a_rollback_lets_a_fresh_attach_proceed`).
///
/// The rank is `mark_rank` (`1` while a writer's acknowledged writes may be unpublished, `0` once none are). At the clear it strictly falls if the head
/// still held a mark, and after it no write raises it (only an attach that sets a mark does, [`sets_a_mark`]): so every head the sequence ends on has
/// rank `0`, and a fresh attach `Proceed`s whatever its cache holds. `ver + len < 2^64` bounds the sequence (a head's writes are counted, 2^64 - 1 of them).
pub proof fn lemma_a_delivered_drain_ranks_the_head_down_and_a_fresh_attach_proceeds(pred: Head, tr: Seq<TEv>, i: int, held: u128, local: Local)
    requires
        pred.life == hk::Life::Live,
        held != hk::TOK_MAX,
        held >= pred.tok,
        pred.ver as int + tr.len() < u64::MAX as int,
        0 <= i < tr.len(),
        tr[i] == TEv::Fresh(FreshEvent::Clear { inc: pred.inc, held }),
        forall|j: int| 0 <= j < i ==> leaves_the_writer_standing(#[trigger] tr[j], held),
        forall|j: int| i < j < tr.len() ==> !sets_a_mark(#[trigger] tr[j]),
    ensures
        hk::step_fresh_spec(run(pred, tr.take(i)), FreshEvent::Clear { inc: pred.inc, held }) is Ok,
        run(pred, tr.take(i)).mark != 0 ==> mark_rank(run(pred, tr.take(i + 1))) < mark_rank(run(pred, tr.take(i))),
        mark_rank(run(pred, tr.take(i + 1))) == 0,
        mark_rank(run(pred, tr)) == 0,
        verdict_spec(run(pred, tr).mark, local) == Verdict::Proceed,
{
    lemma_a_standing_writer_survives_a_prefix(pred, tr, held, i);
    let before = run(pred, tr.take(i));
    let clear = FreshEvent::Clear { inc: pred.inc, held };
    assert(tr.take(i + 1).drop_last() =~= tr.take(i));
    assert(tr.take(i + 1).last() == tr[i]);
    // The writer stands at the clear (the induction above), so the kernel's gate and fence pass: `Ok`, derived, not assumed.
    assert(hk::step_fresh_spec(before, clear) is Ok);
    hk::thm_a_clear_leaves_no_mark(before, clear);
    assert(run(pred, tr.take(i + 1)).mark == 0);
    lemma_no_marking_write_keeps_the_rank_at_zero(pred, tr, i + 1, tr.len() as int);
    assert(tr.take(tr.len() as int) =~= tr);
}

/// Liveness: the operator's rollback of a marked head lets a later attach proceed.
pub proof fn lemma_a_rollback_lets_a_fresh_attach_proceed(pred: Head, local: Local)
    requires
        pred.life == hk::Life::Live,
        pred.ver < u64::MAX,
        pred.mark != 0,
        pred.rollbacks < u64::MAX,
        pred.tok + 1 < hk::TOK_MAX,
    ensures
        hk::step_fresh_spec(pred, FreshEvent::Rollback { inc: pred.inc }) is Ok,
        verdict_spec(hk::made_f(pred, FreshEvent::Rollback { inc: pred.inc }).mark, local) == Verdict::Proceed,
{
    hk::thm_a_rollback_clears_the_mark_and_is_counted(pred, FreshEvent::Rollback { inc: pred.inc });
}

/// Liveness: an attach whose seize set its id over a clear head replays after a restart with the same directory (no operator step).
pub proof fn lemma_an_attach_that_set_its_mark_replays_after_a_restart(pred: Head, tok: u128, holder: u128, class: hk::Class, id: u128)
    requires
        pred.life == hk::Life::Live,
        pred.ver < u64::MAX,
        pred.mark == 0,
        id != 0,
        tok != hk::TOK_MAX,
        tok > pred.tok,
    ensures
        hk::step_fresh_spec(pred, FreshEvent::Seize { inc: pred.inc, tok, holder, class, mark: id }) is Ok,
        verdict_spec(hk::made_f(pred, FreshEvent::Seize { inc: pred.inc, tok, holder, class, mark: id }).mark, Local::Attached(id)) == Verdict::Replay,
{
    hk::thm_a_seize_sets_its_mark(pred, FreshEvent::Seize { inc: pred.inc, tok, holder, class, mark: id });
}

} // verus!
