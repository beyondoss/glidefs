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

/// The go-ahead to seize a head (bug 26): built only by [`attach_go`], from the cache-loss verdict, and carrying the writer mark the seize sets. Every
/// path that writes a seize (`HeadRegister::attach_marked`) takes one, so a caller cannot attach without having decided the verdict first.
#[derive(Debug)]
pub struct AttachGo {
    mark: u128,
}

impl AttachGo {
    /// The mark the seize carries (`mark_to_set`).
    pub closed spec fn mark_of(self) -> u128 {
        self.mark
    }

    pub fn mark(&self) -> (m: u128)
        ensures
            m == self.mark_of(),
    {
        self.mark
    }
}

/// `Some` exactly when the verdict lets the attach seize (`Proceed` or `Replay`), carrying `mark_to_set`: the only way to an [`AttachGo`]. A `CacheLost`
/// verdict mints none.
pub fn attach_go(v: Verdict, id: u128) -> (r: Option<AttachGo>)
    ensures
        r is Some <==> v != Verdict::CacheLost,
        r is Some ==> r->Some_0.mark_of() == mark_to_set_spec(v, id),
{
    match v {
        Verdict::CacheLost => None,
        _ => Some(AttachGo { mark: mark_to_set(v, id) }),
    }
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

/// The head after the environment's sequence of writes `evs` (every writer's, in the order the register admitted or refused them), from `h`.
pub open spec fn run(h: Head, evs: Seq<TEv>) -> Head
    decreases evs.len(),
{
    if evs.len() == 0 { h } else { run(step_or_stay(h, evs[0]), evs.skip(1)) }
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

/// The delivered clear lowers the rank: a writer that stands, over a head with room, has its clear admitted by the kernel (`Clear`'s fence is the
/// token), and the head it makes holds no mark. Strictly lower when the head held one.
proof fn lemma_a_standing_writers_clear_lowers_the_rank(h: Head, held: u128)
    requires
        standing(h, h.inc, held),
        held != hk::TOK_MAX,
        h.ver < u64::MAX,
    ensures
        hk::step_fresh_spec(h, FreshEvent::Clear { inc: h.inc, held }) is Ok,
        mark_rank(hk::made_f(h, FreshEvent::Clear { inc: h.inc, held })) == 0,
        h.mark != 0 ==> mark_rank(hk::made_f(h, FreshEvent::Clear { inc: h.inc, held })) < mark_rank(h),
{
    hk::thm_a_clear_leaves_no_mark(h, FreshEvent::Clear { inc: h.inc, held });
}

/// FAIRNESS AXIOM DRAIN-DELIVERED, on the environment's write sequence `evs` seen from the head `h` (a predicate on the sequence, never a fact about
/// the result): the clear of the writer holding `held` is in the sequence, no write before it supersedes that writer (`leaves_the_writer_standing`: no
/// seize at a token above its own, no rollback, no purge claim, no commit under a higher one), and no write after it sets a mark (the fresh attach
/// whose verdict is asked is the next to look). The clear reaches the head register because `HeadHandle::clear_mark` re-reads and retries a lost race
/// (`Site::ManifestRebase`).
pub open spec fn drain_delivered(h: Head, evs: Seq<TEv>, held: u128) -> bool
    decreases evs.len(),
{
    evs.len() > 0 && if evs[0] == TEv::Fresh(FreshEvent::Clear { inc: h.inc, held }) {
        forall|j: int| 0 < j < evs.len() ==> !sets_a_mark(#[trigger] evs[j])
    } else {
        leaves_the_writer_standing(evs[0], held) && drain_delivered(step_or_stay(h, evs[0]), evs.skip(1), held)
    }
}

/// Once the head holds no mark, a sequence with no write that sets one leaves it with none (the rank never rises but at a proceeding attach).
proof fn lemma_no_marking_write_keeps_the_rank_at_zero(h: Head, evs: Seq<TEv>)
    requires
        h.mark == 0,
        forall|j: int| 0 <= j < evs.len() ==> !sets_a_mark(#[trigger] evs[j]),
    ensures
        run(h, evs).mark == 0,
    decreases evs.len(),
{
    if evs.len() > 0 {
        match evs[0] {
            TEv::Fresh(f) => {
                if hk::step_fresh_spec(h, f) is Ok {
                    hk::thm_a_mark_rises_only_at_a_seize(h, f);
                }
            },
            TEv::Owned(o) => {
                if hk::step_owned_spec(h, o) is Ok {
                    hk::thm_an_owner_write_keeps_the_mark(h, o);
                }
            },
        }
        let rest = evs.skip(1);
        assert forall|j: int| 0 <= j < rest.len() implies !sets_a_mark(#[trigger] rest[j]) by {
            assert(rest[j] == evs[j + 1]);
        }
        lemma_no_marking_write_keeps_the_rank_at_zero(step_or_stay(h, evs[0]), rest);
    }
}

/// LIVENESS, no bound on the other writers: under DRAIN-DELIVERED, induction over the sequence (`decreases evs.len()`). Every write before the clear
/// leaves the writer standing (`lemma_a_standing_writer_survives_a_write`), so at the clear the kernel admits it (`lemma_a_standing_writers_clear_lowers_the_rank`:
/// the rank falls from `1` to `0` if the head held a mark, derived from the kernel's own `Clear`, not assumed), and from then on no write raises the rank
/// (`lemma_no_marking_write_keeps_the_rank_at_zero`). So the head the sequence ends on has rank `0`, and a fresh attach `Proceed`s whatever its cache
/// holds: a drain that succeeds makes a later fresh attach proceed. `ver + len < 2^64` bounds the sequence (a head's writes are counted).
pub proof fn lemma_a_delivered_drain_ranks_the_head_down_and_a_fresh_attach_proceeds(h: Head, evs: Seq<TEv>, held: u128, local: Local)
    requires
        standing(h, h.inc, held),
        held != hk::TOK_MAX,
        h.ver as int + evs.len() < u64::MAX as int,
        drain_delivered(h, evs, held),
    ensures
        mark_rank(run(h, evs)) == 0,
        verdict_spec(run(h, evs).mark, local) == Verdict::Proceed,
    decreases evs.len(),
{
    let rest = evs.skip(1);
    if evs[0] == TEv::Fresh(FreshEvent::Clear { inc: h.inc, held }) {
        lemma_a_standing_writers_clear_lowers_the_rank(h, held);
        assert forall|j: int| 0 <= j < rest.len() implies !sets_a_mark(#[trigger] rest[j]) by {
            assert(rest[j] == evs[j + 1]);
        }
        lemma_no_marking_write_keeps_the_rank_at_zero(step_or_stay(h, evs[0]), rest);
    } else {
        lemma_a_standing_writer_survives_a_write(h, evs[0], h.inc, held);
        lemma_a_delivered_drain_ranks_the_head_down_and_a_fresh_attach_proceeds(step_or_stay(h, evs[0]), rest, held, local);
    }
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
