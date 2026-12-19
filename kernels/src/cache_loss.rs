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
//! * Liveness partners: [`lemma_a_cleared_mark_lets_a_fresh_attach_proceed`] (under the axiom that the clearing CAS is admitted: a drain that
//!   succeeds makes a later fresh attach proceed, `head_kernel::step_fresh_spec`'s `Clear` is `Ok` for a writer that passes the fence),
//!   [`lemma_a_rollback_lets_a_fresh_attach_proceed`] and [`lemma_an_attach_that_set_its_mark_replays_after_a_restart`].
//!
//! Mutation (`scripts/verify-kernels.sh --features mut_x` must go red): `mut_cache_loss_today` is main before this module: the open path reads no
//! mark (every verdict is `Proceed`) and sets none (`mark_to_set` is `0`, so no `.attach` is written and no head gains a mark).

#[allow(unused_imports)] // used inside `verus!` only: a build without Verus strips the proofs that name them
use crate::head_kernel::{self as hk, Head, FreshEvent};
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

/// Liveness under a NAMED fairness axiom, as a ranking. Axiom DRAIN-DELIVERED: a writer that holds the head's token and has published every dirty block
/// has its clearing CAS admitted (`HeadHandle::clear_mark` re-reads and retries a lost race, `Site::ManifestRebase`; the writer is not starved by
/// the other writers of the head, and nothing fences it while it drains). It is the `requires` below: the fence passes. Under it, the drain strictly
/// lowers the head's rank (`1` to `0`), and at rank `0` every attach proceeds, whatever its cache holds: a drain that succeeds makes a later fresh
/// attach `Proceed`. [`lemma_only_a_proceeding_attach_raises_the_mark_rank`] says nothing else raises the rank in between.
pub proof fn lemma_a_delivered_drain_ranks_the_head_down_and_a_fresh_attach_proceeds(pred: Head, held: u128, local: Local)
    requires
        pred.life == hk::Life::Live,
        pred.ver < u64::MAX,
        pred.mark != 0,
        held != hk::TOK_MAX,
        held >= pred.tok,
    ensures
        hk::step_fresh_spec(pred, FreshEvent::Clear { inc: pred.inc, held }) is Ok,
        mark_rank(hk::made_f(pred, FreshEvent::Clear { inc: pred.inc, held })) < mark_rank(pred),
        verdict_spec(hk::made_f(pred, FreshEvent::Clear { inc: pred.inc, held }).mark, local) == Verdict::Proceed,
{
    hk::thm_a_clear_leaves_no_mark(pred, FreshEvent::Clear { inc: pred.inc, held });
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
