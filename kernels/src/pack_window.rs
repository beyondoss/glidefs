//! Which packs a collector may delete, and which a commit may name (storage layout v5.1 s4): a pure decision, proven with Verus.
//!
//! A pack or spill key `p/{h}/{vol}/{inc}/{tok}/{seq}.{cid}` (parsed by `key_grammar`) is *pending* while the volume's writer may still name
//! it: the head of its volume, as one read returned it, is of the same incarnation and the key's token is above the head's, or equal with the
//! slot at or above the head's `published`. It is *dead* when no root names it and it is not pending. A commit may *name* a new key only
//! at the next slot of the token it holds.
//!
//! * [`pending`], [`dead`], [`may_name`]: the three decisions, over the parsed key and a [`HeadView`] (the head one read returned, or none).
//! * [`thm_dead_is_stable`] (the core of M1): along any chain of head versions the token and `published` only rise and an incarnation
//!   that left never returns, so a key that is not pending at one version is not pending at any later one, and no commit ever names it
//!   ([`thm_a_commit_names_only_pending_keys`]). Once no root names it and it is not pending, nothing can name it again.
//! * [`thm_pending_fails_closed_above_head`] (D15): a key whose token is above the head's is pending, and so is any key whose head is of
//!   another volume. Only a head of the key's own incarnation at or below the key's token, or no head at all, lets a key be dead.
//! * [`thm_foreign_is_never_dead`]: only a pack or spill key is ever dead; whatever else is under the pool is none of the collector's.
//! * Liveness ([`lemma_a_dead_pack_is_reclaimed`], [`lemma_a_crashed_tail_is_released`], [`lemma_every_pending_pack_has_an_exit`]): every key the
//!   writer can no longer name is dead as soon as no root names it, and a pending key becomes dead at a seize, at the second following commit or at
//!   a purge. Ranking: `release_rank`, which each commit that lifts `published` strictly lowers, under FA-collector-runs and FA-writer-commits
//!   (the collector eventually lists the key; the live holder or its successor eventually commits or seizes).
//!
//! The premise of [`thm_dead_is_stable`], written once: the head versions a pass reads are versions of one volume (the collector reads
//! `h/{h}/{vol}` for the key's own volume; a head read for another volume is `pending`), read after the key was listed, so after the incarnation
//! of the key began; an incarnation nonce is minted by the create and never reused, so a head that is not of `inc` never becomes one.
//!
//! Premises, named. [`head_step`] (tok and `published` only rise within an incarnation, an incarnation that left never returns) is the
//! environment K1 (#232, `head_kernel`) discharges: `thm_head_counters_monotone`, `thm_counters_never_fall_along_any_chain`, `thm_head_inc_is_fixed`.
//! Until K1 and this module are wired together it is a `requires` of [`thm_dead_is_stable`], tracked as `gfs-pack-window-wiring`
//! (`kernels/AHEAD.toml`). Its second half, a head that is not of `inc` at a read never becomes one, rests on create ordering (D18, s6.1-6.2):
//! `put_create` puts the head before any `p/` or `m/` key of the incarnation. K1 states `may_name`/`pending` over its own types; the wiring lane
//! makes one of the two the definition and the other a call (tracked in the same row).
//!
//! Mutations (`scripts/verify-kernels.sh --features <m>` must go red): `mut_pw_higher_tok_reads_dead` (a key above the head's token is not pending),
//! `mut_pw_pending_ignores_inc` (a head of another incarnation still holds the key), `mut_delete_pending` (dead ignores pending),
//! `mut_absent_head_reads_pending` (no head keeps every key forever: the liveness partner), `mut_pending_gt` (the slot at `published` is released:
//! `thm_the_slot_at_published_is_pending`), `mut_may_name_any_tok` (a holder above the head's token names too:
//! `thm_may_name_is_the_next_slot_of_the_held_token`).

#[allow(unused_imports)] // `Key` is read by the spec fns only
use crate::key_grammar::{Fam, Key};
use vstd::prelude::*;

verus! {

/// A head as one read returned it: the volume it is the head of and the three numbers the window rule reads.
pub struct HeadV {
    pub vol: Seq<u8>,
    pub inc: int,
    pub tok: int,
    pub published: int,
}

/// The key is a pack or a spill, the families a collector reclaims.
pub open spec fn is_pack_key(k: Key) -> bool {
    k.fam == Fam::Pack || k.fam == Fam::Spill
}

/// The slot at `published` is still the writer's to name (D15's `>=`, the strict side of s4.4).
#[cfg(not(feature = "mut_pending_gt"))]
pub open spec fn slot_held(seq: int, published: int) -> bool {
    seq >= published
}

/// Mutation `mut_pending_gt`: the slot at `published` is released (a model-only relaxation).
#[cfg(feature = "mut_pending_gt")]
pub open spec fn slot_held(seq: int, published: int) -> bool {
    seq > published
}

/// The token a commit holds is the head's token (s4.1 `P.tok == held_tok == pred.tok`).
#[cfg(not(feature = "mut_may_name_any_tok"))]
pub open spec fn held_is_head_tok(held: int, head_tok: int) -> bool {
    held == head_tok
}

/// Mutation `mut_may_name_any_tok`: a holder with a token above the head's may name too.
#[cfg(feature = "mut_may_name_any_tok")]
pub open spec fn held_is_head_tok(held: int, head_tok: int) -> bool {
    held >= head_tok
}

/// `pending(P, H)`: the writer of `P`'s volume may still name `P`.
#[cfg(not(any(feature = "mut_pw_higher_tok_reads_dead", feature = "mut_pw_pending_ignores_inc", feature = "mut_absent_head_reads_pending")))]
pub open spec fn pending(k: Key, h: Option<HeadV>) -> bool {
    match h {
        None => false,
        Some(h) => h.vol != k.vol || (h.inc == k.inc && (k.tok > h.tok || (k.tok == h.tok && slot_held(k.seq, h.published)))),
    }
}

/// Mutation `mut_pw_higher_tok_reads_dead`: a key above the head's token is not pending (its holder's head may be behind a restore).
#[cfg(feature = "mut_pw_higher_tok_reads_dead")]
pub open spec fn pending(k: Key, h: Option<HeadV>) -> bool {
    match h {
        None => false,
        Some(h) => h.vol != k.vol || (h.inc == k.inc && (k.tok == h.tok && slot_held(k.seq, h.published))),
    }
}

/// Mutation `mut_pw_pending_ignores_inc`: a head of another incarnation still holds the key.
#[cfg(feature = "mut_pw_pending_ignores_inc")]
pub open spec fn pending(k: Key, h: Option<HeadV>) -> bool {
    match h {
        None => false,
        Some(h) => h.vol != k.vol || (k.tok > h.tok || (k.tok == h.tok && slot_held(k.seq, h.published))),
    }
}

/// Mutation `mut_absent_head_reads_pending`: no head keeps the key (a purged volume's packs are never reclaimed).
#[cfg(feature = "mut_absent_head_reads_pending")]
pub open spec fn pending(k: Key, h: Option<HeadV>) -> bool {
    match h {
        None => true,
        Some(h) => h.vol != k.vol || (h.inc == k.inc && (k.tok > h.tok || (k.tok == h.tok && slot_held(k.seq, h.published)))),
    }
}

/// `dead(P, roots, H)`: no root names `P` (`named` is whether the pass's root set names it) and `P` is not pending. Only pack and spill keys.
#[cfg(not(feature = "mut_delete_pending"))]
pub open spec fn dead(k: Key, named: bool, h: Option<HeadV>) -> bool {
    is_pack_key(k) && !named && !pending(k, h)
}

/// Mutation `mut_delete_pending`: dead ignores pending.
#[cfg(feature = "mut_delete_pending")]
pub open spec fn dead(k: Key, named: bool, h: Option<HeadV>) -> bool {
    is_pack_key(k) && !named
}

/// `may_name(pred, held_tok, P)`: a commit over `pred` (the head after the step's sync) by the holder of `held_tok` may name the new key `P`:
/// the next slot of the token it holds, in the volume and incarnation of `pred`. (A key that is not new, carried over or copied from a root, is
/// not named by this rule.)
pub open spec fn may_name(pred: HeadV, held_tok: int, k: Key) -> bool {
    is_pack_key(k) && k.vol == pred.vol && k.inc == pred.inc && k.tok == held_tok && held_is_head_tok(held_tok, pred.tok) && k.seq == pred.published + 1
}

/// One step of a volume's head history seen by a key of `k`'s incarnation: both versions are the volume's; once a head is of `k.inc`
/// its token and `published` never fall, and a head that is not of `k.inc` (another incarnation, or none) never becomes one.
pub open spec fn head_step(k: Key, a: Option<HeadV>, b: Option<HeadV>) -> bool {
    &&& a is Some ==> a.unwrap().vol == k.vol
    &&& b is Some ==> b.unwrap().vol == k.vol
    &&& (b is Some && b.unwrap().inc == k.inc) ==> (a is Some && a.unwrap().inc == k.inc && b.unwrap().tok >= a.unwrap().tok
        && b.unwrap().published >= a.unwrap().published)
}

/// A key that is not pending at one head version is not pending at the next.
pub proof fn lemma_unpending_step(k: Key, a: Option<HeadV>, b: Option<HeadV>)
    requires head_step(k, a, b), !pending(k, a),
    ensures !pending(k, b),
{
}

/// The core of M1: a key that is not pending at one version of its volume's head is not pending at any later version.
pub proof fn thm_dead_is_stable(k: Key, chain: Seq<Option<HeadV>>, i: int, j: int)
    requires
        forall|n: int| 0 <= n < chain.len() - 1 ==> #[trigger] head_step(k, chain[n], chain[n + 1]),
        0 <= i <= j < chain.len(),
        !pending(k, chain[i]),
    ensures
        !pending(k, chain[j]),
    decreases j - i,
{
    if j > i {
        thm_dead_is_stable(k, chain, i, j - 1);
        let n = j - 1;
        assert(n + 1 == j);
        assert(head_step(k, chain[n], chain[n + 1]));
        lemma_unpending_step(k, chain[j - 1], chain[j]);
    }
}

/// A commit names only pending keys: `may_name` at a head implies the key is pending against it.
pub proof fn thm_a_commit_names_only_pending_keys(k: Key, pred: HeadV, held_tok: int)
    requires may_name(pred, held_tok, k),
    ensures pending(k, Some(pred)),
{
}

/// No commit ever newly names a key that is not pending: not at this head version, not at any later one. With
/// [`thm_dead_is_stable`], once no root names a key and it is not pending, nothing can name it again.
pub proof fn thm_no_commit_names_a_dead_key(k: Key, chain: Seq<Option<HeadV>>, i: int, j: int, held_tok: int)
    requires
        forall|n: int| 0 <= n < chain.len() - 1 ==> #[trigger] head_step(k, chain[n], chain[n + 1]),
        0 <= i <= j < chain.len(),
        !pending(k, chain[i]),
        chain[j] is Some,
    ensures
        !may_name(chain[j].unwrap(), held_tok, k),
{
    thm_dead_is_stable(k, chain, i, j);
    if may_name(chain[j].unwrap(), held_tok, k) {
        thm_a_commit_names_only_pending_keys(k, chain[j].unwrap(), held_tok);
    }
}

/// D15: a key whose token is above its head's (same incarnation) is pending, whatever the roots say.
pub proof fn thm_pending_fails_closed_above_head(k: Key, h: HeadV, named: bool)
    requires h.vol == k.vol, h.inc == k.inc, k.tok > h.tok,
    ensures pending(k, Some(h)), !dead(k, named, Some(h)),
{
}

/// A head read for another volume holds the key: the collector cannot reclaim a key on the evidence of a different volume's head.
pub proof fn thm_pending_fails_closed_on_another_volume(k: Key, h: HeadV, named: bool)
    requires h.vol != k.vol,
    ensures pending(k, Some(h)), !dead(k, named, Some(h)),
{
}

/// D15 / s4.4: the slot AT `published` is pending, not released (`>=`, never `>`): the commit that moved `published` there may not have
/// landed its pack's name yet, and a PUT of that slot may still be in flight.
pub proof fn thm_the_slot_at_published_is_pending(k: Key, h: HeadV)
    requires h.vol == k.vol, h.inc == k.inc, k.tok == h.tok, k.seq == h.published,
    ensures pending(k, Some(h)),
{
}

/// The slot just below `published` is released (the boundary from the other side): `published - 1` is not pending, so the pair pins `>=`.
pub proof fn thm_the_slot_below_published_is_not_pending(k: Key, h: HeadV)
    requires h.vol == k.vol, h.inc == k.inc, k.tok == h.tok, k.seq == h.published - 1,
    ensures !pending(k, Some(h)),
{
}

/// s4.1: a commit names exactly the next slot of the token it holds, and the token it holds is the head's (`P.tok == held_tok == pred.tok`,
/// `P.seq == pred.published + 1`): a holder with a token above the head's names nothing, a key at any other slot is not named.
pub proof fn thm_may_name_is_the_next_slot_of_the_held_token(pred: HeadV, held_tok: int, k: Key)
    ensures
        may_name(pred, held_tok, k) <==> (is_pack_key(k) && k.vol == pred.vol && k.inc == pred.inc && k.tok == held_tok
            && held_tok == pred.tok && k.seq == pred.published + 1),
        held_tok > pred.tok ==> !may_name(pred, held_tok, k),
        may_name(pred, held_tok, k) ==> k.seq > pred.published,
{
}

/// Dead means unnamed and not pending.
pub proof fn thm_dead_means_unnamed_and_not_pending(k: Key, named: bool, h: Option<HeadV>)
    requires dead(k, named, h),
    ensures !named, !pending(k, h),
{
}

/// Only a pack or a spill is ever dead: a snapshot, a head, a manifest, a chunk or anything foreign is none of the collector's to delete.
pub proof fn thm_foreign_is_never_dead(k: Key, named: bool, h: Option<HeadV>)
    requires !is_pack_key(k),
    ensures !dead(k, named, h),
{
}

/// Liveness: a pack or spill that no root names is reclaimed once its head cannot name it: there is no head, or the head (of the key's
/// volume) is of another incarnation, or has a higher token, or the same token and a `published` past the key's slot.
pub proof fn lemma_a_dead_pack_is_reclaimed(k: Key, listed: bool, h: Option<HeadV>)
    requires
        listed, // FA-collector-runs: a pass lists the key
        is_pack_key(k),
        h is None
            || (h.unwrap().vol == k.vol
                && (h.unwrap().inc != k.inc || k.tok < h.unwrap().tok || (k.tok == h.unwrap().tok && k.seq < h.unwrap().published))),
    ensures
        listed && dead(k, false, h),
{
}

/// A pack of another incarnation is dead as soon as nothing names it: a purge and a re-create never leave its packs pending (the head of the
/// new incarnation does not hold them).
pub proof fn lemma_a_pack_of_another_incarnation_is_dead(k: Key, h: HeadV)
    requires is_pack_key(k), h.vol == k.vol, h.inc != k.inc,
    ensures dead(k, false, Some(h)),
{
}

/// How many commits it takes the writer of the key's own token to release it: zero once it is not pending.
pub open spec fn release_rank(k: Key, h: HeadV) -> int {
    if pending(k, Some(h)) && k.tok == h.tok { k.seq + 1 - h.published } else { 0 }
}

/// Liveness: a commit that lifts `published` strictly lowers the rank of every key of the holder's token, until the key is not pending; the
/// crashed tail of one flush (at most one commit's packs) is therefore released at the second following commit. (FA-writer-commits.)
pub proof fn lemma_a_crashed_tail_is_released(k: Key, a: HeadV, b: HeadV)
    requires
        head_step(k, Some(a), Some(b)),
        b.inc == k.inc,
        pending(k, Some(a)),
        k.tok == a.tok,
        b.tok == a.tok,
        b.published > a.published,
    ensures
        !pending(k, Some(b)) || release_rank(k, b) < release_rank(k, a),
{
}

/// The key the flush that crashed left is released once `published` passes its slot: the second commit after the flush that was cut.
pub proof fn lemma_a_released_slot_is_not_pending(k: Key, b: HeadV)
    requires b.vol == k.vol, b.inc == k.inc, k.tok == b.tok, b.published > k.seq,
    ensures !pending(k, Some(b)),
{
}

/// FA-writer-commits, for a key above the head's token: the holder of the key's token (or its successor) eventually seizes, so the head's token
/// reaches the key's, or the head is purged or re-created. Over the chain of head versions the collector reads.
pub open spec fn fa_seize(k: Key, chain: Seq<Option<HeadV>>) -> bool {
    forall|i: int| #![trigger chain[i]]
        0 <= i < chain.len() && chain[i] is Some && chain[i].unwrap().inc == k.inc && chain[i].unwrap().tok < k.tok
            ==> exists|j: int| i < j < chain.len()
                && (chain[j] is None || chain[j].unwrap().inc != k.inc || chain[j].unwrap().tok >= k.tok)
}

/// FA-writer-commits, for a key at the head's token: the live holder commits again (`published` rises), or is seized (the token rises), or the head
/// is purged or re-created.
pub open spec fn fa_commit(k: Key, chain: Seq<Option<HeadV>>) -> bool {
    forall|i: int| #![trigger chain[i]]
        0 <= i < chain.len() && chain[i] is Some && chain[i].unwrap().inc == k.inc && chain[i].unwrap().tok == k.tok
            && pending(k, chain[i])
            ==> exists|j: int| i < j < chain.len()
                && (chain[j] is None || chain[j].unwrap().inc != k.inc || chain[j].unwrap().tok > k.tok
                    || (chain[j].unwrap().tok == k.tok && chain[j].unwrap().published > chain[i].unwrap().published))
}

/// A key at the head's token leaves pending: each commit lifts `published` past the last, so the slot of the key is passed (rank
/// `k.seq + 1 - published`).
proof fn lemma_exit_at_token(k: Key, chain: Seq<Option<HeadV>>, i: int)
    requires
        forall|n: int| 0 <= n < chain.len() && chain[n] is Some ==> (#[trigger] chain[n]).unwrap().vol == k.vol,
        forall|n: int| 0 <= n < chain.len() - 1 ==> #[trigger] head_step(k, chain[n], chain[n + 1]),
        fa_commit(k, chain),
        0 <= i < chain.len(),
        chain[i] is Some,
        chain[i].unwrap().inc == k.inc,
        chain[i].unwrap().tok == k.tok,
        pending(k, chain[i]),
    ensures
        exists|j: int| i <= j < chain.len() && !pending(k, chain[j]),
    decreases k.seq + 1 - chain[i].unwrap().published,
{
    assert(chain[i].unwrap().vol == k.vol);
    let j = choose|j: int| i < j < chain.len()
        && (chain[j] is None || chain[j].unwrap().inc != k.inc || chain[j].unwrap().tok > k.tok
            || (chain[j].unwrap().tok == k.tok && chain[j].unwrap().published > chain[i].unwrap().published));
    if chain[j] is Some && chain[j].unwrap().inc == k.inc && chain[j].unwrap().tok == k.tok && pending(k, chain[j]) {
        assert(chain[j].unwrap().published > chain[i].unwrap().published);
        assert(chain[j].unwrap().vol == k.vol);
        assert(chain[j].unwrap().published <= k.seq);
        lemma_exit_at_token(k, chain, j);
    }
}

/// Every pending key has an exit, under FA-writer-commits ([`fa_commit`], [`fa_seize`]): along the head versions the collector reads there is a
/// version at which the key is not pending. (A purge, a re-create, a seize past the key's token, or enough commits.)
#[verifier::spinoff_prover]
pub proof fn lemma_every_pending_pack_has_an_exit(k: Key, chain: Seq<Option<HeadV>>, i: int)
    requires
        forall|n: int| 0 <= n < chain.len() && chain[n] is Some ==> (#[trigger] chain[n]).unwrap().vol == k.vol,
        forall|n: int| 0 <= n < chain.len() - 1 ==> #[trigger] head_step(k, chain[n], chain[n + 1]),
        fa_commit(k, chain),
        fa_seize(k, chain),
        0 <= i < chain.len(),
        pending(k, chain[i]),
    ensures
        exists|j: int| i <= j < chain.len() && !pending(k, chain[j]),
{
    if chain[i] is Some && chain[i].unwrap().inc == k.inc {
        let h = chain[i].unwrap();
        assert(h.vol == k.vol);
        if h.tok == k.tok {
            lemma_exit_at_token(k, chain, i);
        } else if h.tok < k.tok {
            assert(chain[i] is Some && chain[i].unwrap().inc == k.inc && chain[i].unwrap().tok < k.tok);
            let j = choose|j: int| i < j < chain.len()
                && (chain[j] is None || chain[j].unwrap().inc != k.inc || chain[j].unwrap().tok >= k.tok);
            if chain[j] is Some && chain[j].unwrap().inc == k.inc && chain[j].unwrap().tok == k.tok && pending(k, chain[j]) {
                assert(chain[j].unwrap().vol == k.vol);
                lemma_exit_at_token(k, chain, j);
            }
        }
    }
}

// --- the exec twins: plain data in, the decision out (what `gc` and the commit path call) ---

/// A head as one read returned it, with the volume as the bytes of its key.
#[derive(Clone, Copy)]
pub struct HeadX<'a> {
    pub vol: &'a [u8],
    pub inc: u128,
    pub tok: u128,
    pub published: u64,
}

/// A listed key's window fields (from `key_grammar::Parsed`) and its volume bytes.
#[derive(Clone, Copy)]
pub struct PackX<'a> {
    pub fam: Fam,
    pub vol: &'a [u8],
    pub inc: u128,
    pub tok: u128,
    pub seq: u64,
}

pub open spec fn head_view(h: HeadX) -> HeadV {
    HeadV { vol: h.vol@, inc: h.inc as int, tok: h.tok as int, published: h.published as int }
}

pub open spec fn pack_view(k: PackX) -> Key {
    Key { fam: k.fam, h: 0, vol: k.vol@, inc: k.inc as int, tok: k.tok as int, seq: k.seq as int, cid: 0, x: Seq::empty() }
}

pub open spec fn head_opt_view(h: Option<HeadX>) -> Option<HeadV> {
    match h {
        None => None,
        Some(h) => Some(head_view(h)),
    }
}

/// [`pending`] over plain data.
#[allow(clippy::needless_return)] // verus! exec code: keep the form Verus verifies
pub fn pending_exec(k: PackX, h: Option<HeadX>) -> (r: bool)
    ensures r == pending(pack_view(k), head_opt_view(h)),
{
    match h {
        None => {
            #[cfg(feature = "mut_absent_head_reads_pending")]
            { return true; }
            #[cfg(not(feature = "mut_absent_head_reads_pending"))]
            { return false; }
        },
        Some(h) => {
            if !crate::purge_gate::slices_eq(k.vol, h.vol) {
                return true;
            }
            #[cfg(not(feature = "mut_pw_pending_ignores_inc"))]
            if h.inc != k.inc {
                return false;
            }
            #[cfg(not(feature = "mut_pw_higher_tok_reads_dead"))]
            if k.tok > h.tok {
                return true;
            }
            #[cfg(not(feature = "mut_pending_gt"))]
            { k.tok == h.tok && k.seq >= h.published }
            #[cfg(feature = "mut_pending_gt")]
            { k.tok == h.tok && k.seq > h.published }
        },
    }
}

/// [`dead`] over plain data: the collector may delete `k` when this is true.
#[allow(clippy::match_like_matches_macro)] // verus! exec code: keep the match form Verus verifies
pub fn dead_exec(k: PackX, named: bool, h: Option<HeadX>) -> (r: bool)
    ensures r == dead(pack_view(k), named, head_opt_view(h)),
{
    let is_pack = match k.fam {
        Fam::Pack => true,
        Fam::Spill => true,
        _ => false,
    };
    if !is_pack || named {
        return false;
    }
    #[cfg(feature = "mut_delete_pending")]
    { return true; }
    #[cfg(not(feature = "mut_delete_pending"))]
    { !pending_exec(k, h) }
}

/// [`may_name`] over plain data.
#[allow(clippy::match_like_matches_macro)] // verus! exec code: keep the match form Verus verifies
pub fn may_name_exec(pred: HeadX, held_tok: u128, k: PackX) -> (r: bool)
    ensures r == may_name(head_view(pred), held_tok as int, pack_view(k)),
{
    let is_pack = match k.fam {
        Fam::Pack => true,
        Fam::Spill => true,
        _ => false,
    };
    #[cfg(not(feature = "mut_may_name_any_tok"))]
    let held_ok = held_tok == pred.tok;
    #[cfg(feature = "mut_may_name_any_tok")]
    let held_ok = held_tok >= pred.tok;
    is_pack && crate::purge_gate::slices_eq(k.vol, pred.vol) && k.inc == pred.inc && k.tok == held_tok && held_ok
        && pred.published < u64::MAX && k.seq == pred.published + 1
}

} // verus!
