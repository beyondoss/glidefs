//! The per-volume head register as a pure kernel (metastore DESIGN-v5.1 s2, D25-D27): every decision about the one object that holds a volume's
//! mutable state, proven with Verus, to be called verbatim by the head store's writers. Nothing in the data path calls it yet: the `MetaStore`
//! trait (#236) wires it, and the trait accepts only a [`Checked`] that a step returned.
//!
//! The head is [`Head`]: `fmt`, `vol`, `inc` (the incarnation nonce, minted by the create), `ver` (+1 on every write), `tok` (the composite fence
//! token, `u128::MAX` = the purge claim), `life` (`Creating` -> `Live` -> `Purging`, terminal), `def`, `published` (the number of commits: the slot of
//! the last one), `cut_hw`, `indexed` and `manifest` (inline, or a spill key). There is no reserved window: a commit names its packs at the slot
//! `published + 1` and nothing else (the slot rule, v5.1 s4.4).
//!
//! # The predecessor types (F2, CE-5)
//!
//! A head write is conditioned on a predecessor, and the type of the predecessor decides what the write may change:
//!
//! * [`Fresh`]: any decoded read. Only [`decode`] makes one. [`step_fresh`] takes it and a [`FreshEvent`] (seize, claim, resize), none of which
//!   owns the manifest or `published`, so a CAS conditioned on a fresh read can never unname a block ([`thm_a_fresh_predecessor_never_moves_the_chain`]).
//! * [`Owned`]: a version THIS writer wrote or adopted. Its field is private and it has NO public constructor: it is minted only inside this module,
//!   by [`attach`] (a read of the store the writer adopts: the attach/seize, the create's completion, the handoff successor's adopt), by [`write`]
//!   (its own CAS applied, or an ambiguous one re-read as landed) and by [`on_conflict`]'s adoption verdicts ([`thm_an_owned_head_is_minted_only_by_adoption`]).
//!   The store implementation ([`HeadStore`]) answers with plain data and never builds one. [`step_owned`] takes an `Owned` (its predecessor trait is
//!   sealed) and an [`OwnedEvent`] (commit, cut, live): a commit on a fresh read does not typecheck (`tests/ui`, trybuild).
//! * [`Checked`]: what a step returns, with the version the CAS is conditioned on. Its fields are private: only a step makes one.
//!
//! * [`create`]: mints the nonce from its own draw (D19), never from the caller's command.
//! * [`delete_owned`], [`delete_fresh`]: the conditional delete of the head (purge, last): for the expected incarnation, not below the stored token,
//!   only a `Purging` head or a head with nothing to clean (`cut_hw == 0`, not indexed); a fresh predecessor only for the second.
//! * [`on_conflict`]: after a refused or ambiguous CAS, the verdict on a re-read from `V_own` and `V_a` (F1): adopt, gone, fenced, rebase, `SlotLost`
//!   (exactly one foreign commit on `V_a`, nothing written since the attach) or `LivePeer` (any other shape: halt loudly).
//! * [`reread`]: after a `WrongIncarnation` or `Gone`, a definite answer: proceed, `LineageLost`, `NotFound`.
//! * [`decode`]: which decoded fields and lengths a node accepts (exact length, CRC ok, known tags, `life` and `tok` coherent). The byte layout and
//!   CRC32C are the caller's.
//!
//! The token ORDERS holders. It is NOT a holder identity: equal-token re-attach, the 0/0 caller, handoff adopt and a kill -9 restart share one.
//! What keeps two equal-token writers from corrupting a pack is the content-hash suffix of the pack key (D14), outside this kernel, and `SlotLost` /
//! `LivePeer`.
//!
//! Theorems (unbounded): fence [`thm_a_superseded_holder_is_refused`], [`thm_a_superseded_commit_is_refused`],
//! [`thm_a_superseded_holder_is_refused_forever`]; counters [`thm_head_counters_monotone`], [`thm_counters_never_fall_along_any_chain`];
//! [`thm_head_inc_is_fixed`]; slot rule [`thm_may_name_is_strict`], [`thm_a_commit_names_only_pending_keys`], [`thm_a_passed_slot_is_never_named`],
//! [`thm_a_higher_token_key_is_pending`], [`thm_a_lower_token_key_is_never_pending`], [`thm_a_late_key_of_a_superseded_holder_is_not_pending`];
//! [`thm_purging_is_terminal`], [`thm_life_moves_forward_only`]; [`thm_step_keeps_unowned_fields`]; F2 [`thm_a_fresh_predecessor_never_moves_the_chain`],
//! [`thm_an_owned_head_is_minted_only_by_adoption`], [`thm_a_cas_is_conditioned_on_its_predecessors_version`]; [`thm_every_cut_has_its_own_commit`], [`thm_a_cuts_slot_is_its_commits_published`];
//! [`thm_head_names_only_stored_content`]; [`thm_head_codec_roundtrip`], [`thm_decode_admits_only_valid_heads`]; [`thm_create_mints_the_inc`];
//! [`thm_a_purge_destroys_only_its_expected_incarnation`]; F1 [`thm_one_slot_lost_per_attach`], [`thm_rebase_only_if_the_commit_chain_is_unmoved`],
//! [`thm_slot_lost_is_one_foreign_commit_on_the_attach_version`], [`thm_any_other_equal_token_move_is_a_live_peer`],
//! [`thm_a_commit_takes_an_owned_predecessor_only`]; a writer's own unanswered writes [`thm_every_sent_head_is_adopted`],
//! [`thm_a_head_never_sent_is_not_adopted_as_ours`]. Liveness partners: [`lemma_a_correct_commit_is_admitted`],
//! [`lemma_a_creating_head_goes_live_then_commits`], [`lemma_a_higher_seize_is_admitted`] (NotHigher, BadToken, Fenced, the held-0 halt),
//! [`lemma_a_same_generation_refork_is_fenced`], [`lemma_a_stale_writer_adopts_and_commits`], [`lemma_a_slot_lost_writer_commits_or_halts`],
//! [`lemma_exhaustion_needs_a_full_counter`], [`lemma_a_reread_cures_wrong_incarnation`], [`lemma_a_stored_spill_cures_not_stored`],
//! [`lemma_a_claim_then_delete_removes_the_head`].
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red in Verus, and `kernels/tests/head_kernel.rs` red): see `Cargo.toml`.

use vstd::prelude::*;

use crate::fence_kernel;

verus! {

pub const TOK_MAX: u128 = 0xFFFF_FFFF_FFFF_FFFF_FFFF_FFFF_FFFF_FFFFu128;
/// The release's one head fmt (DESIGN-v5.2-delta T0.2 b): a head of any other fmt is refused at decode (`mut_head_fmt_unchecked` accepts it).
pub const FMT: u32 = 3;
/// The head's encoded length: fmt 4, vol 16, inc 16, ver 8, tok 16, life 1, def 16, published 8, cut_hw 8, indexed 1, manifest tag 1, manifest 16, holder 16, class 1, mark 16, mark_since 8, rollbacks 8, crc 4.
pub const WIRE_LEN: usize = 164;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Life {
    Creating,
    Live,
    Purging,
}

/// What kind of holder wrote the head last (T4.14): the reconcile's verdict is per class. Set by the create and by every attach that writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Class {
    Instance,
    DataVolume,
    NodeScoped,
}

/// The manifest: inline (an id of the GLVM bytes the head carries) or a spill key (an `m/` object). Opaque: the kernel compares them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Manifest {
    Inline(u128),
    Spill(u128),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Head {
    pub fmt: u32,
    pub vol: u128,
    pub inc: u128,
    pub ver: u64,
    pub tok: u128,
    pub life: Life,
    pub def: u128,
    pub published: u64,
    pub cut_hw: u64,
    pub indexed: bool,
    pub manifest: Manifest,
    /// The holder of the last create or attach that wrote: `(node_id << 64) | holder_incarnation` (T4.14 r17). Moves in the same write as `tok`.
    pub holder: u128,
    pub class: Class,
    /// The writer mark (bug 22): the attach id of a writer whose acknowledged writes may not be published yet, `0` = none. Set by the attach that
    /// opens the writer, cleared by the drain that publishes everything (`FreshEvent::Clear`) or by the operator's rollback. A fresh cache that
    /// finds a mark it does not own has lost acknowledged writes (`cache_loss::attach_verdict`).
    pub mark: u128,
    /// The head `ver` of the last attach that wrote the marked head; 0 with no mark. With `mark` it names one writer attach: what a `cache_lost`
    /// refusal reports and what the operator's rollback must name.
    pub mark_since: u64,
    /// How many times an operator accepted a cache loss (`FreshEvent::Rollback`): the volume's identity for consumers that must not trust older state.
    pub rollbacks: u64,
}

/// A pack key `p/{vol}/{inc}/{tok}/{seq}.{cid}` without its content id (D14: the cid only keeps one key to one byte string).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PackKey {
    pub vol: u128,
    pub inc: u128,
    pub tok: u128,
    pub seq: u64,
}

/// Any decoded read. Only [`decode`] makes one; anyone may hold it. A step on it owns no manifest and no `published`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fresh {
    head: Head,
}

/// A head version THIS writer wrote or adopted. Not `Clone`, no public constructor from a head: see the module doc for the three ways to make one.
///
/// None of these compiles (F2, CE-5): the field is private, and a commit takes an `Owned`, not a read. `tests/ui/*.rs` (trybuild) proves each.
#[derive(Debug, PartialEq, Eq)]
pub struct Owned {
    head: Head,
}

/// The only head a store accepts: the new head, and the version its CAS is conditioned on (0 = the key must be absent: a create).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Checked {
    head: Head,
    cond: u64,
}

pub closed spec fn mk_checked(head: Head, cond: u64) -> Checked {
    Checked { head, cond }
}

pub closed spec fn ch_head(c: Checked) -> Head {
    c.head
}

pub closed spec fn ch_cond(c: Checked) -> u64 {
    c.cond
}

pub closed spec fn mk_fresh(head: Head) -> Fresh {
    Fresh { head }
}

pub closed spec fn fr_head(f: Fresh) -> Head {
    f.head
}

pub closed spec fn mk_owned(head: Head) -> Owned {
    Owned { head }
}

pub closed spec fn ow_head(o: Owned) -> Head {
    o.head
}

/// What the owner of a head writes: carries only the fields its writer owns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OwnedEvent {
    /// The holder's commit (flush, compaction, drain, publish) or, with `cut`, a cut's final commit (`cut_hw' = published'`: every cut owns its
    /// own commit, CE-11). The manifest, the held token (the sync decides `tok'`), the new pack keys it names, and whether a spill's `m/` object is
    /// stored. `published' = published + 1` is computed by the step, not passed. `ahead_of_disk`: the manifest names bytes the writer's local files
    /// do not durably hold (a sync of them failed), so the mark becomes [`behind_mark`] in the same write.
    Commit { inc: u128, held: u128, manifest: Manifest, content_stored: bool, cut: bool, keys: Vec<PackKey>, ahead_of_disk: bool },
    /// `Creating -> Live` after the create's recheck.
    Live { inc: u128 },
}

/// What any reader of a head may write: none of it owns the manifest or `published`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FreshEvent {
    /// An attach with a token above the stored one.
    /// `mark`: the attach id the writer sets (0 = leave the mark as it is).
    Seize { inc: u128, tok: u128, holder: u128, class: Class, mark: u128 },
    /// The drain that published every dirty block clears the writer mark; the held token only has to pass the fence.
    Clear { inc: u128, held: u128 },
    /// The operator accepts a cache loss: clear the mark, count it (`rollbacks`) and raise the token by one, which fences the writer that held the old
    /// one (live on any node): its next commit is `Fenced`. The operator holds no token of its own. `mark` and `since` are the writer attach the
    /// refusal reported: a head that names another one is left (`MarkMoved`), so a rollback that lands late accepts no loss nobody was told of.
    Rollback { inc: u128, mark: u128, since: u64 },
    /// A writer that re-opened the same cache and wrote nothing (same token, same holder, its own mark) takes a new name: `mark_since` moves, so a
    /// rollback that named the writer before it re-opened is `MarkMoved`. `mark` and `since` are the name the open found: a head that no longer holds
    /// it (an attach renamed it, a clear or a rollback dropped it, an earlier restamp landed unanswered) has nothing left to restamp, and neither has
    /// a writer the fence refuses. Every refusal therefore means "not owed" ([`lemma_an_owed_restamp_is_admitted`]).
    Restamp { inc: u128, held: u128, mark: u128, since: u64 },
    /// The purge claim: `Purging`, token `MAX`. A retirement binds its floor into the definition id in this same CAS,
    /// so even an unnumbered recovery of the claim must preserve it.
    Claim { inc: u128, retired_def: Option<u128> },
    /// Owns `def`; the held token only has to pass the fence.
    Resize { inc: u128, held: u128, def: u128 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    WrongIncarnation,
    /// The head is `Purging`: terminal.
    Purging,
    /// The held token is below the stored one: a newer holder owns the volume.
    Fenced,
    /// The event does not apply to this life.
    BadLife,
    /// A seize whose token does not exceed the stored one.
    NotHigher,
    /// A holder token of `u128::MAX` (the purge claim's).
    BadToken,
    /// A commit names a spill whose `m/` object is not stored (the head is written after its content).
    NotStored,
    /// A commit names a key outside the slot `published + 1` of its own volume, incarnation and held token.
    OutsideSlot,
    /// `ver` or `published` is at the top of its range (2^64 - 1 writes).
    Exhausted,
    /// A seize that would overwrite another attach's writer mark: that writer's acknowledged writes are not published (only its owner or a rollback moves it).
    MarkHeld,
    /// A rollback of a head with no writer mark: nothing to accept.
    NoMark,
    /// A rollback that names another writer attach than the one whose mark stands: its loss was not the one accepted.
    MarkMoved,
    /// `rollbacks` is at the top of its range (2^64 - 1 operator rollbacks).
    RollbacksFull,
    /// A delete of a head that still has an index or snapshots to clean, or a fresh delete of a `Purging` head.
    NotClean,
}

// ---------------------------------------------------------------------------------------------------------------------------------
// Specs
// ---------------------------------------------------------------------------------------------------------------------------------

/// The head is one the kernel could have made: `Purging` exactly when the token is `MAX`, and the format is current.
pub open spec fn head_valid(h: Head) -> bool {
    h.fmt == FMT && ((h.life == Life::Purging) == (h.tok == TOK_MAX))
}

pub open spec fn ev_inc_o(ev: OwnedEvent) -> u128 {
    match ev {
        OwnedEvent::Commit { inc, .. } => inc,
        OwnedEvent::Live { inc } => inc,
    }
}

pub open spec fn ev_inc_f(ev: FreshEvent) -> u128 {
    match ev {
        FreshEvent::Seize { inc, .. } => inc,
        FreshEvent::Claim { inc, .. } => inc,
        FreshEvent::Resize { inc, .. } => inc,
        FreshEvent::Clear { inc, .. } => inc,
        FreshEvent::Rollback { inc, .. } => inc,
        FreshEvent::Restamp { inc, .. } => inc,
    }
}

/// The token a holder write carries (a seize's new token, a commit's held one); a claim and a live carry none.
pub open spec fn ev_held_o(ev: OwnedEvent) -> u128 {
    match ev {
        OwnedEvent::Commit { held, .. } => held,
        OwnedEvent::Live { .. } => 0,
    }
}

pub open spec fn ev_held_f(ev: FreshEvent) -> u128 {
    match ev {
        FreshEvent::Seize { tok, .. } => tok,
        FreshEvent::Claim { .. } => 0,
        FreshEvent::Resize { held, .. } => held,
        FreshEvent::Clear { held, .. } => held,
        FreshEvent::Rollback { .. } => 0,
        FreshEvent::Restamp { held, .. } => held,
    }
}

/// The fresh events that write under the fence: they carry a held token that must not be below the stored one.
pub open spec fn fenced_write_f(ev: FreshEvent) -> bool {
    ev is Resize || ev is Clear || ev is Restamp
}

pub open spec fn with_inc_o(ev: OwnedEvent, inc: u128) -> OwnedEvent {
    match ev {
        OwnedEvent::Commit { held, manifest, content_stored, cut, keys, ahead_of_disk, .. } => OwnedEvent::Commit { inc, held, manifest, content_stored, cut, keys, ahead_of_disk },
        OwnedEvent::Live { .. } => OwnedEvent::Live { inc },
    }
}

pub open spec fn with_inc_f(ev: FreshEvent, inc: u128) -> FreshEvent {
    match ev {
        FreshEvent::Seize { tok, holder, class, mark, .. } => FreshEvent::Seize { inc, tok, holder, class, mark },
        FreshEvent::Claim { retired_def, .. } => FreshEvent::Claim { inc, retired_def },
        FreshEvent::Resize { held, def, .. } => FreshEvent::Resize { inc, held, def },
        FreshEvent::Clear { held, .. } => FreshEvent::Clear { inc, held },
        FreshEvent::Rollback { mark, since, .. } => FreshEvent::Rollback { inc, mark, since },
        FreshEvent::Restamp { held, mark, since, .. } => FreshEvent::Restamp { inc, held, mark, since },
    }
}

/// A key a commit may name: of the head's volume and incarnation, under the held token, at the slot AFTER the last commit (strict, s4.4).
pub open spec fn may_name_spec(pred: Head, held: u128, k: PackKey) -> bool {
    k.vol == pred.vol && k.inc == pred.inc && (k.tok == held || cfg!(feature = "mut_may_name_ignores_tok"))
        && (k.seq as int == pred.published as int + 1 || (cfg!(feature = "mut_may_name_accepts_old_slot") && k.seq == pred.published))
}

pub open spec fn all_may_name_spec(pred: Head, held: u128, keys: Seq<PackKey>) -> bool {
    forall|i: int| 0 <= i < keys.len() ==> #[trigger] may_name_spec(pred, held, keys[i])
}

/// A pack key is pending (a PUT in flight or landed, not yet named; D15) when it is of the head's volume and incarnation and its token is ABOVE
/// the head's (a seize whose head the reader has not seen: fail closed) or EQUAL with a seq at or above `published`. Every other key is garbage
/// on arrival: a fenced holder's late PUT (lower token), a slot already passed, another incarnation's.
pub open spec fn pending_spec(h: Head, k: PackKey) -> bool {
    k.vol == h.vol && (k.inc == h.inc || cfg!(feature = "mut_pending_ignores_inc"))
        && ((k.tok > h.tok && !cfg!(feature = "mut_higher_tok_reads_dead")) || (k.tok == h.tok && k.seq >= h.published))
}

/// What every write checks first: the incarnation, then the terminal state, then the counter's room.
pub open spec fn gate_spec(pred: Head, inc: u128) -> Option<Refusal> {
    if inc != pred.inc {
        Some(Refusal::WrongIncarnation)
    } else if pred.life == Life::Purging && !cfg!(feature = "mut_purging_reopens") {
        Some(Refusal::Purging)
    } else if pred.ver == u64::MAX {
        Some(Refusal::Exhausted)
    } else {
        None
    }
}

/// The published count after a commit: +1, always, a cut included (a cut with no dirty block still makes this commit, CE-11).
pub open spec fn next_published(pred: Head, cut: bool) -> u64 {
    if cut && cfg!(feature = "mut_empty_cut_skips_commit") { pred.published } else { (pred.published + 1) as u64 }
}

/// The cut's high-water after a commit: a cut sets it to the commit's own slot, merged by max; any other commit keeps it.
pub open spec fn next_cut_hw(pred: Head, cut: bool) -> u64 {
    if cfg!(feature = "mut_rebase_overwrites_counters") {
        if cut { next_published(pred, cut) } else { 0 }
    } else if cut && next_published(pred, cut) > pred.cut_hw {
        next_published(pred, cut)
    } else {
        pred.cut_hw
    }
}

/// The mark of a writer whose local files are behind the store: its attach id with the low bit cleared. Attach ids are odd and above 1
/// (`cache_loss::attach_id`), so no id reads as another writer's behind mark, and `0` (no mark) stays `0`.
pub open spec fn behind_mark_spec(mark: u128) -> u128 {
    if mark % 2 == 1 && mark > 1 { (mark - 1) as u128 } else { mark }
}

pub fn behind_mark(mark: u128) -> (r: u128)
    ensures
        r == behind_mark_spec(mark),
{
    if mark % 2 == 1 && mark > 1 { mark - 1 } else { mark }
}

/// The mark a commit leaves. `mut_publish_ahead_unmarked` (origin/main) says nothing of files the store has passed.
pub open spec fn commit_mark_spec(mark: u128, ahead_of_disk: bool) -> u128 {
    if ahead_of_disk && !cfg!(feature = "mut_publish_ahead_unmarked") { behind_mark_spec(mark) } else { mark }
}

pub open spec fn commit_spec(pred: Head, held: u128, manifest: Manifest, stored: bool, cut: bool, keys: Seq<PackKey>, ahead_of_disk: bool) -> Result<Checked, Refusal> {
    if pred.life != Life::Live {
        Err(Refusal::BadLife)
    } else if held == TOK_MAX {
        Err(Refusal::BadToken)
    } else if held < pred.tok && !cfg!(feature = "mut_fence_admits_older_tok") {
        Err(Refusal::Fenced)
    } else if manifest is Spill && !stored && !cfg!(feature = "mut_head_before_content") {
        Err(Refusal::NotStored)
    } else if pred.published == u64::MAX {
        Err(Refusal::Exhausted)
    } else if !all_may_name_spec(pred, held, keys) {
        Err(Refusal::OutsideSlot)
    } else {
        Ok(mk_checked(Head {
                ver: if cfg!(feature = "mut_ver_not_bumped") { pred.ver } else { (pred.ver + 1) as u64 },
                tok: held,
                published: next_published(pred, cut),
                cut_hw: next_cut_hw(pred, cut),
                manifest,
                mark: commit_mark_spec(pred.mark, ahead_of_disk),
                ..pred
            }, pred.ver))
    }
}

/// The fence a held token must pass, for a write that does not move the token.
pub open spec fn fence_spec(pred: Head, held: u128) -> Option<Refusal> {
    if pred.life != Life::Live {
        Some(Refusal::BadLife)
    } else if held == TOK_MAX {
        Some(Refusal::BadToken)
    } else if held < pred.tok && !cfg!(feature = "mut_fence_admits_older_tok") {
        Some(Refusal::Fenced)
    } else {
        None
    }
}

/// One owner write: from the head the writer holds as its own and the event, to the [`Checked`] head or a refusal.
pub open spec fn step_owned_spec(pred: Head, ev: OwnedEvent) -> Result<Checked, Refusal> {
    match gate_spec(pred, ev_inc_o(ev)) {
        Some(r) => Err(r),
        None => match ev {
            OwnedEvent::Commit { held, manifest, content_stored, cut, keys, ahead_of_disk, .. } => commit_spec(pred, held, manifest, content_stored, cut, keys@, ahead_of_disk),
            OwnedEvent::Live { .. } => if pred.life != Life::Creating && !cfg!(feature = "mut_purging_reopens") {
                Err(Refusal::BadLife)
            } else {
                Ok(mk_checked(Head { ver: (pred.ver + 1) as u64, life: Life::Live, ..pred }, pred.ver))
            },
        },
    }
}

/// T7.2: must a commit be WRITTEN? False iff it is not a cut, the manifest it would write is the one `pred` (this writer's own version) already stores, and
/// the writer's token is the one `pred` already holds (`held == pred.tok`; a lower held token
/// is a refusal the writer must hear, a higher one moves the token). Then the write would change nothing but `ver` and `published`
/// ([`thm_an_elided_commit_changes_nothing_but_counters`]); a cut always commits (CE-11, `mut_cut_commit_elided`), and so does any head that is not `Live` (a `Creating` or `Purging` `V_own` is refused or
/// moved by the commit's life check, never elided: `mut_commit_elided_when_not_live`), and so does one that would newly mark the writer's files
/// behind the store (`commit_mark_spec`).
pub open spec fn commit_needed_spec(pred: Head, manifest_cid: u128, cut: bool, held: u128, ahead_of_disk: bool) -> bool {
    (cut && !cfg!(feature = "mut_cut_commit_elided"))
        || (pred.manifest != Manifest::Inline(manifest_cid) && !cfg!(feature = "mut_commit_elided_when_manifest_moved"))
        || held != pred.tok
        || (pred.life != Life::Live && !cfg!(feature = "mut_commit_elided_when_not_live"))
        || commit_mark_spec(pred.mark, ahead_of_disk) != pred.mark
}

/// One write on any read: seize, claim, resize. None owns the manifest or `published`.
pub open spec fn step_fresh_spec(pred: Head, ev: FreshEvent) -> Result<Checked, Refusal> {
    match gate_spec(pred, ev_inc_f(ev)) {
        Some(r) => Err(r),
        None => match ev {
            FreshEvent::Seize { tok, holder, class, mark, .. } => if pred.life != Life::Live {
                Err(Refusal::BadLife)
            } else if tok == TOK_MAX {
                Err(Refusal::BadToken)
            } else if tok < pred.tok && !cfg!(feature = "mut_seize_admits_lower") {
                Err(Refusal::NotHigher)
            } else if mark != 0 && pred.mark != 0 && mark != pred.mark && pred.mark != behind_mark_spec(mark) && !cfg!(feature = "mut_seize_overwrites_foreign_mark") {
                // Another attach's acknowledged writes are not published: only its owner (the same id) or a rollback moves the mark.
                Err(Refusal::MarkHeld)
            } else if tok == pred.tok && holder == pred.holder && class == pred.class && (mark == 0 || mark == pred.mark) && !cfg!(feature = "mut_seize_admits_lower") {
                // Nothing changes: an equal token from the same holder, with no new mark, writes nothing (T4.14 (b)).
                Err(Refusal::NotHigher)
            } else {
                Ok(mk_checked(Head {
                        inc: if cfg!(feature = "mut_step_changes_inc") { !pred.inc } else { pred.inc },
                        ver: (pred.ver + 1) as u64,
                        tok,
                        holder,
                        class,
                        mark: if mark == 0 { pred.mark } else { mark },
                        mark_since: if (mark != 0 || pred.mark != 0) && !(cfg!(feature = "mut_seize_keeps_mark_since") && (mark == 0 || mark == pred.mark)) { (pred.ver + 1) as u64 } else { pred.mark_since },
                        ..pred
                    }, pred.ver))
            },
            FreshEvent::Clear { held, .. } => match fence_spec(pred, held) {
                Some(r) => Err(r),
                None => Ok(mk_checked(Head {
                        ver: (pred.ver + 1) as u64,
                        mark: if cfg!(feature = "mut_clear_keeps_mark") { pred.mark } else { 0 },
                        mark_since: if cfg!(feature = "mut_clear_keeps_mark") { pred.mark_since } else { 0 },
                        ..pred
                    }, pred.ver)),
            },
            FreshEvent::Restamp { held, mark, since, .. } => match fence_spec(pred, held) {
                Some(r) => Err(r),
                None => if pred.mark == 0 {
                    Err(Refusal::NoMark)
                } else if mark != pred.mark || since != pred.mark_since {
                    Err(Refusal::MarkMoved)
                } else {
                    Ok(mk_checked(Head {
                            ver: (pred.ver + 1) as u64,
                            mark_since: if cfg!(feature = "mut_restamp_keeps_name") { pred.mark_since } else { (pred.ver + 1) as u64 },
                            ..pred
                        }, pred.ver))
                },
            },
            FreshEvent::Rollback { mark, since, .. } => if pred.life != Life::Live {
                Err(Refusal::BadLife)
            } else if pred.mark == 0 {
                Err(Refusal::NoMark)
            } else if (mark != pred.mark || since != pred.mark_since) && !cfg!(feature = "mut_rollback_ignores_name") {
                Err(Refusal::MarkMoved)
            } else if pred.rollbacks == u64::MAX {
                Err(Refusal::RollbacksFull)
            } else if pred.tok + 1 >= TOK_MAX && !cfg!(feature = "mut_rollback_no_fence") {
                Err(Refusal::BadToken)
            } else {
                Ok(mk_checked(Head {
                        ver: (pred.ver + 1) as u64,
                        // The fence: the token rises, so the writer that held `pred.tok` (live on any node) is `Fenced` at its next commit.
                        tok: if cfg!(feature = "mut_rollback_no_fence") { pred.tok } else { (pred.tok + 1) as u128 },
                        mark: if cfg!(feature = "mut_rollback_keeps_mark") { pred.mark } else { 0 },
                        mark_since: if cfg!(feature = "mut_rollback_keeps_mark") { pred.mark_since } else { 0 },
                        rollbacks: if cfg!(feature = "mut_rollback_not_counted") { pred.rollbacks } else { (pred.rollbacks + 1) as u64 },
                        ..pred
                    }, pred.ver))
            },
            FreshEvent::Claim { retired_def, .. } => if pred.life != Life::Live && !cfg!(feature = "mut_claim_admitted_on_creating") {
                Err(Refusal::BadLife)
            } else {
                let def = match retired_def { None => pred.def, Some(d) => d };
                Ok(mk_checked(Head { ver: (pred.ver + 1) as u64, tok: TOK_MAX, life: Life::Purging, def, ..pred }, pred.ver))
            },
            FreshEvent::Resize { held, def, .. } => match fence_spec(pred, held) {
                Some(r) => Err(r),
                None => Ok(mk_checked(Head {
                        ver: (pred.ver + 1) as u64,
                        tok: if cfg!(feature = "mut_resize_raises_token") { held } else { pred.tok },
                        def,
                        indexed: if cfg!(feature = "mut_step_takes_unowned_field_from_writer") { false } else { pred.indexed },
                        ..pred
                    }, pred.ver)),
            },
        },
    }
}

/// The create. The nonce is the create's own draw (D19). `caller_inc` is the incarnation the command carried (a redelivered command's is stale)
/// and is ignored. The CAS is create-only (`cond` 0).
pub open spec fn create_spec(vol: u128, draw: u128, caller_inc: u128, tok: u128, life: Life, def: u128, manifest: Manifest, holder: u128, class: Class, mark: u128) -> Result<Checked, Refusal> {
    if life == Life::Purging {
        Err(Refusal::BadLife)
    } else if tok == TOK_MAX {
        Err(Refusal::BadToken)
    } else {
        Ok(mk_checked(Head {
                fmt: FMT,
                vol,
                inc: if cfg!(feature = "mut_create_takes_caller_inc") { caller_inc } else { draw },
                ver: 1,
                tok,
                life,
                def,
                published: 0,
                cut_hw: 0,
                indexed: false,
                manifest,
                holder,
                class,
                mark: if cfg!(feature = "mut_create_births_no_mark") { 0 } else { mark },
                mark_since: if mark != 0 && !cfg!(feature = "mut_create_births_no_mark") { 1 } else { 0 },
                rollbacks: 0,
            }, 0))
    }
}

/// The conditional delete of the head (purge, last): for the incarnation the purge expected, conditioned on the version of the head it holds
/// (`Owned`: the version the claim wrote; `Fresh`: the fast path's read), only a head whose cleaning is done (`Purging`) or that has none
/// (`cut_hw == 0`, not indexed). A live head is deleted only by a token not below the stored one; a fresh predecessor is never `Purging`.
pub open spec fn delete_spec(pred: Head, expected_inc: u128, held: u128, fresh: bool) -> Result<u64, Refusal> {
    if pred.inc != expected_inc && !cfg!(feature = "mut_purge_ignores_inc") {
        Err(Refusal::WrongIncarnation)
    } else if (fresh && pred.life == Life::Purging) || !(pred.life == Life::Purging || (pred.cut_hw == 0 && !pred.indexed)) {
        Err(Refusal::NotClean)
    } else if pred.life != Life::Purging && held < pred.tok && !cfg!(feature = "mut_delete_ignores_fence") {
        Err(Refusal::Fenced)
    } else {
        Ok(pred.ver)
    }
}

// ---- the fence token ---------------------------------------------------------------------------------------------------------------

/// The fence token a holder writes with: the COMPOSITE of the placement generation and the lease revision (`fence_kernel::compose_token`), never
/// the generation alone, so a same-generation re-fork on the same node (which bumps only the lease revision) outranks its predecessor.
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

// ---- the codec ---------------------------------------------------------------------------------------------------------------------

/// The decoded scalars of an encoded head (the byte layout and CRC32C are the caller's).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Wire {
    pub fmt: u32,
    pub vol: u128,
    pub inc: u128,
    pub ver: u64,
    pub tok: u128,
    pub life_tag: u8,
    pub def: u128,
    pub published: u64,
    pub cut_hw: u64,
    pub indexed_tag: u8,
    pub man_tag: u8,
    pub man: u128,
    pub holder: u128,
    pub class_tag: u8,
    pub mark: u128,
    pub mark_since: u64,
    pub rollbacks: u64,
}

pub open spec fn encode_spec(h: Head) -> Wire {
    Wire {
        fmt: h.fmt,
        vol: h.vol,
        inc: h.inc,
        ver: h.ver,
        tok: h.tok,
        life_tag: match h.life {
            Life::Creating => 0u8,
            Life::Live => 1u8,
            Life::Purging => 2u8,
        },
        def: h.def,
        published: h.published,
        cut_hw: h.cut_hw,
        indexed_tag: if h.indexed { 1u8 } else { 0u8 },
        man_tag: match h.manifest {
            Manifest::Inline(_) => 0u8,
            Manifest::Spill(_) => 1u8,
        },
        man: match h.manifest {
            Manifest::Inline(x) => x,
            Manifest::Spill(x) => x,
        },
        holder: h.holder,
        class_tag: match h.class {
            Class::Instance => 0u8,
            Class::DataVolume => 1u8,
            Class::NodeScoped => 2u8,
        },
        mark: h.mark,
        mark_since: h.mark_since,
        rollbacks: h.rollbacks,
    }
}

/// What a node accepts: the exact encoded length (trailing bytes refused), a matching CRC, the current format, known tags, and `life`/`tok`
/// coherent (`Purging` exactly when the token is `MAX`).
pub open spec fn decode_spec(w: Wire, len: int, crc_ok: bool) -> Option<Head> {
    if !(len == WIRE_LEN as int || (cfg!(feature = "mut_head_trailing_bytes_accepted") && len > WIRE_LEN as int)) || !crc_ok || (w.fmt != FMT && !cfg!(feature = "mut_head_fmt_unchecked")) || w.life_tag > 2
        || w.indexed_tag > 1 || w.man_tag > 1 || w.class_tag > 2 || ((w.life_tag == 2) != (w.tok == TOK_MAX)) {
        None
    } else {
        Some(Head {
            fmt: w.fmt,
            vol: w.vol,
            inc: w.inc,
            ver: w.ver,
            tok: w.tok,
            life: if w.life_tag == 0 { Life::Creating } else if w.life_tag == 1 { Life::Live } else { Life::Purging },
            def: w.def,
            published: w.published,
            cut_hw: w.cut_hw,
            indexed: w.indexed_tag == 1,
            manifest: if w.man_tag == 0 { Manifest::Inline(w.man) } else { Manifest::Spill(w.man) },
            holder: w.holder,
            class: if w.class_tag == 0 { Class::Instance } else if w.class_tag == 1 { Class::DataVolume } else { Class::NodeScoped },
            mark: w.mark,
            mark_since: w.mark_since,
            rollbacks: w.rollbacks,
        })
    }
}

// ---- the writer's unanswered writes ----------------------------------------------------------------------------------------------------

/// Is `stored` a head this writer sent? `sent` holds every head the writer sent over `V_own` and has no answer for: each is conditioned on
/// `V_own`'s version, so at most one of them ever lands, at any time later, and whichever it is, it is this writer's own write and not a peer's.
/// The match is the whole head, so a peer's write at the same token is taken for ours only if it wrote exactly what this writer did
/// (`mut_only_last_sent_is_ours` remembers one of them).
pub open spec fn was_sent_spec(stored: Head, sent: Seq<Head>) -> bool {
    if cfg!(feature = "mut_only_last_sent_is_ours") {
        sent.len() > 0 && sent.last() == stored
    } else {
        sent.contains(stored)
    }
}

// ---- conflicts and re-reads ----------------------------------------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Conflict {
    /// The stored bytes are ours: the write landed. Adopt the stored version.
    Adopt,
    /// The head is absent, or another incarnation: a purge or a re-created name. Abandon.
    Gone,
    /// The held token is below the stored one: a newer holder. Abandon (the fence latch).
    Fenced,
    /// Held 0 below a stored token: today's Conflict, a halt.
    HaltConflict,
    /// Only `def`, `indexed` or `cut_hw` moved: adopt the stored version and re-run the step on it.
    Rebase,
    /// Exactly one foreign commit on `V_a`, this process having written nothing since its attach: a dead same-token predecessor's last in-flight
    /// CAS. Rebuild from the stored head, adopt, re-stage. At most once per attach (F1).
    SlotLost,
    /// Any other shape of equal-token move (a second foreign commit, or one after this process wrote): a LIVE second writer. Halt loudly: an error to
    /// the flush caller, a metric and an alert; no rebuild, no merge, nothing more made durable (F1).
    LivePeer,
}

/// The verdict on a re-read after a refused or ambiguous CAS (v5.1 s4.3), from the stored head, whether its bytes are the ones this writer wrote,
/// the incarnation this writer works on, its held token, `V_own` (the version it last wrote or adopted) and `V_a` (the version adopted at this attach,
/// never moved by its own later writes).
pub open spec fn on_conflict_spec(stored: Option<Head>, bytes_equal: bool, my_inc: u128, held: u128, v_own: Head, v_a: Head) -> Conflict {
    match stored {
        None => Conflict::Gone,
        Some(h) => if bytes_equal {
            Conflict::Adopt
        } else if h.inc != my_inc {
            Conflict::Gone
        } else if held < h.tok && (held != 0 || cfg!(feature = "mut_zero_held_below_is_fenced")) {
            Conflict::Fenced
        } else if held < h.tok {
            Conflict::HaltConflict
        } else if held != h.tok {
            Conflict::LivePeer
        } else if h.published == v_own.published && (h.manifest == v_own.manifest || cfg!(feature = "mut_rebase_when_manifest_moved")) {
            Conflict::Rebase
        } else if (v_own.ver == v_a.ver || cfg!(feature = "mut_slot_lost_ignores_v_own")) && h.ver as int == v_a.ver as int + 1
            && h.published as int == v_a.published as int + 1 {
            if cfg!(feature = "mut_slot_lost_abandons") { Conflict::Gone } else { Conflict::SlotLost }
        } else if cfg!(feature = "mut_second_slot_lost_merges") {
            Conflict::SlotLost
        } else {
            Conflict::LivePeer
        },
    }
}

/// The verdicts that adopt the stored head as this writer's own version.
pub open spec fn adopts(c: Conflict) -> bool {
    c is Adopt || c is Rebase || c is SlotLost
}

/// The head the verdict makes the writer's own, if any. Only an adoption mints one; a fresh read that is not adopted stays fresh.
pub open spec fn adopted_spec(stored: Option<Head>, c: Conflict) -> Option<Head> {
    match stored {
        None => None,
        Some(h) => if adopts(c) || cfg!(feature = "mut_commit_conditions_on_fresh_read") { Some(h) } else { None },
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reread {
    /// The store holds the incarnation the caller named: proceed on it.
    Proceed,
    /// The store holds another incarnation: the one the caller named is gone (`lineage_lost`).
    LineageLost,
    /// The store holds no head (`not_found`).
    NotFound,
}

pub open spec fn reread_spec(stored: Option<Head>, inc: u128) -> Reread {
    match stored {
        None => Reread::NotFound,
        Some(h) => if h.inc == inc { Reread::Proceed } else { Reread::LineageLost },
    }
}

/// The verdict and the version it adopts, if any.
#[derive(Debug, PartialEq, Eq)]
pub struct Verdict {
    pub conflict: Conflict,
    pub adopted: Option<Owned>,
}

pub open spec fn opt_fresh(o: Option<Head>) -> Option<Fresh> {
    match o {
        Some(h) => Some(mk_fresh(h)),
        None => None,
    }
}

pub open spec fn opt_owned(o: Option<Head>) -> Option<Owned> {
    match o {
        Some(h) => Some(mk_owned(h)),
        None => None,
    }
}

pub open spec fn opt_head(o: Option<Fresh>) -> Option<Head> {
    match o {
        Some(f) => Some(fr_head(f)),
        None => None,
    }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// The exec kernel
// ---------------------------------------------------------------------------------------------------------------------------------

impl Fresh {
    pub fn head(&self) -> (h: &Head)
        ensures
            *h == fr_head(*self),
    {
        &self.head
    }
}

impl Owned {
    pub fn head(&self) -> (h: &Head)
        ensures
            *h == ow_head(*self),
    {
        &self.head
    }
}

impl Checked {
    pub fn head(&self) -> (h: &Head)
        ensures
            *h == ch_head(*self),
    {
        &self.head
    }

    /// The version the store's CAS is conditioned on (0: the key must be absent).
    pub fn cond(&self) -> (c: u64)
        ensures
            c == ch_cond(*self),
    {
        self.cond
    }
}

#[allow(clippy::match_like_matches_macro)]
pub fn class_eq(a: Class, b: Class) -> (r: bool)
    ensures
        r == (a == b),
{
    match (a, b) {
        (Class::Instance, Class::Instance) => true,
        (Class::DataVolume, Class::DataVolume) => true,
        (Class::NodeScoped, Class::NodeScoped) => true,
        _ => false,
    }
}

#[allow(clippy::match_like_matches_macro)] // verus! code: the form the proof needs
fn life_eq(a: Life, b: Life) -> (r: bool)
    ensures
        r == (a == b),
{
    match (a, b) {
        (Life::Creating, Life::Creating) => true,
        (Life::Live, Life::Live) => true,
        (Life::Purging, Life::Purging) => true,
        _ => false,
    }
}

pub fn manifest_eq(a: &Manifest, b: &Manifest) -> (r: bool)
    ensures
        r == (*a == *b),
{
    match (a, b) {
        (Manifest::Inline(x), Manifest::Inline(y)) => *x == *y,
        (Manifest::Spill(x), Manifest::Spill(y)) => *x == *y,
        _ => false,
    }
}

#[allow(clippy::match_like_matches_macro)]
pub fn is_spill(m: &Manifest) -> (r: bool)
    ensures
        r == (*m is Spill),
{
    match m {
        Manifest::Spill(_) => true,
        _ => false,
    }
}

pub fn may_name(pred: &Head, held: u128, k: &PackKey) -> (r: bool)
    ensures
        r == may_name_spec(*pred, held, *k),
{
    k.vol == pred.vol && k.inc == pred.inc && (k.tok == held || cfg!(feature = "mut_may_name_ignores_tok"))
        && ((k.seq as u128) == (pred.published as u128) + 1 || (cfg!(feature = "mut_may_name_accepts_old_slot") && k.seq == pred.published))
}

#[allow(clippy::ptr_arg)]
pub fn all_may_name(pred: &Head, held: u128, keys: &Vec<PackKey>) -> (r: bool)
    ensures
        r == all_may_name_spec(*pred, held, keys@),
{
    let mut i: usize = 0;
    while i < keys.len()
        invariant
            0 <= i <= keys.len(),
            forall|j: int| 0 <= j < i ==> may_name_spec(*pred, held, #[trigger] keys@[j]),
        decreases keys.len() - i,
    {
        if !may_name(pred, held, &keys[i]) {
            assert(!may_name_spec(*pred, held, keys@[i as int]));
            return false;
        }
        i += 1;
    }
    true
}

pub fn is_pending(h: &Head, k: &PackKey) -> (r: bool)
    ensures
        r == pending_spec(*h, *k),
{
    k.vol == h.vol && (k.inc == h.inc || cfg!(feature = "mut_pending_ignores_inc"))
        && ((k.tok > h.tok && !cfg!(feature = "mut_higher_tok_reads_dead")) || (k.tok == h.tok && k.seq >= h.published))
}

fn gate(pred: &Head, inc: u128) -> (r: Option<Refusal>)
    ensures
        r == gate_spec(*pred, inc),
{
    if inc != pred.inc {
        Some(Refusal::WrongIncarnation)
    } else if life_eq(pred.life, Life::Purging) && !cfg!(feature = "mut_purging_reopens") {
        Some(Refusal::Purging)
    } else if pred.ver == u64::MAX {
        Some(Refusal::Exhausted)
    } else {
        None
    }
}

fn fence(pred: &Head, held: u128) -> (r: Option<Refusal>)
    ensures
        r == fence_spec(*pred, held),
{
    if !life_eq(pred.life, Life::Live) {
        Some(Refusal::BadLife)
    } else if held == TOK_MAX {
        Some(Refusal::BadToken)
    } else if held < pred.tok && !cfg!(feature = "mut_fence_admits_older_tok") {
        Some(Refusal::Fenced)
    } else {
        None
    }
}

fn commit(pred: &Head, held: u128, manifest: Manifest, stored: bool, cut: bool, keys: &Vec<PackKey>, ahead_of_disk: bool) -> (r: Result<Checked, Refusal>)
    requires
        pred.ver < u64::MAX,
    ensures
        r == commit_spec(*pred, held, manifest, stored, cut, keys@, ahead_of_disk),
{
    if !life_eq(pred.life, Life::Live) {
        Err(Refusal::BadLife)
    } else if held == TOK_MAX {
        Err(Refusal::BadToken)
    } else if held < pred.tok && !cfg!(feature = "mut_fence_admits_older_tok") {
        Err(Refusal::Fenced)
    } else if is_spill(&manifest) && !stored && !cfg!(feature = "mut_head_before_content") {
        Err(Refusal::NotStored)
    } else if pred.published == u64::MAX {
        Err(Refusal::Exhausted)
    } else if !all_may_name(pred, held, keys) {
        Err(Refusal::OutsideSlot)
    } else {
        let published = if cut && cfg!(feature = "mut_empty_cut_skips_commit") { pred.published } else { pred.published + 1 };
        let cut_hw = if cfg!(feature = "mut_rebase_overwrites_counters") {
            if cut { published } else { 0 }
        } else if cut && published > pred.cut_hw {
            published
        } else {
            pred.cut_hw
        };
        let mark = if ahead_of_disk && !cfg!(feature = "mut_publish_ahead_unmarked") { behind_mark(pred.mark) } else { pred.mark };
        Ok(Checked {
            head: Head {
                fmt: pred.fmt,
                holder: pred.holder,
                class: pred.class,
                vol: pred.vol,
                inc: pred.inc,
                ver: if cfg!(feature = "mut_ver_not_bumped") { pred.ver } else { pred.ver + 1 },
                tok: held,
                life: pred.life,
                def: pred.def,
                published,
                cut_hw,
                indexed: pred.indexed,
                manifest,
                mark,
                mark_since: pred.mark_since,
                rollbacks: pred.rollbacks,
            },
            cond: pred.ver,
        })
    }
}

/// T7.2: whether a commit must be written (`commit_needed_spec`). `HeadHandle::commit` writes nothing and answers the handle's own version when this is false.
pub fn commit_needed(v_own: &Owned, manifest_cid: u128, cut: bool, held: u128, ahead_of_disk: bool) -> (r: bool)
    ensures
        r == commit_needed_spec(ow_head(*v_own), manifest_cid, cut, held, ahead_of_disk),
{
    let h = v_own.head();
    (cut && !cfg!(feature = "mut_cut_commit_elided"))
        || (!manifest_eq(&h.manifest, &Manifest::Inline(manifest_cid)) && !cfg!(feature = "mut_commit_elided_when_manifest_moved"))
        || held != h.tok
        || (!life_eq(h.life, Life::Live) && !cfg!(feature = "mut_commit_elided_when_not_live"))
        || (ahead_of_disk && !cfg!(feature = "mut_publish_ahead_unmarked") && behind_mark(h.mark) != h.mark)
}

fn step_owned_head(pred: &Head, ev: &OwnedEvent) -> (r: Result<Checked, Refusal>)
    ensures
        r == step_owned_spec(*pred, *ev),
{
    match ev {
        OwnedEvent::Commit { inc, held, manifest, content_stored, cut, keys, ahead_of_disk } => match gate(pred, *inc) {
            Some(x) => Err(x),
            None => commit(pred, *held, *manifest, *content_stored, *cut, keys, *ahead_of_disk),
        },
        OwnedEvent::Live { inc } => match gate(pred, *inc) {
            Some(x) => Err(x),
            None => if !life_eq(pred.life, Life::Creating) && !cfg!(feature = "mut_purging_reopens") {
                Err(Refusal::BadLife)
            } else {
                Ok(Checked {
                    head: Head {
                        fmt: pred.fmt,
                        holder: pred.holder,
                        class: pred.class,
                        vol: pred.vol,
                        inc: pred.inc,
                        ver: pred.ver + 1,
                        tok: pred.tok,
                        life: Life::Live,
                        def: pred.def,
                        published: pred.published,
                        cut_hw: pred.cut_hw,
                        indexed: pred.indexed,
                        manifest: pred.manifest,
                        mark: pred.mark,
                        mark_since: pred.mark_since,
                        rollbacks: pred.rollbacks,
                    },
                    cond: pred.ver,
                })
            },
        },
    }
}

#[allow(clippy::if_same_then_else)] // verus! code: the form the proof needs
fn step_fresh_head(pred: &Head, ev: &FreshEvent) -> (r: Result<Checked, Refusal>)
    ensures
        r == step_fresh_spec(*pred, *ev),
{
    match ev {
        FreshEvent::Seize { inc, tok, holder, class, mark } => match gate(pred, *inc) {
            Some(x) => Err(x),
            None => if !life_eq(pred.life, Life::Live) {
                Err(Refusal::BadLife)
            } else if *tok == TOK_MAX {
                Err(Refusal::BadToken)
            } else if *tok < pred.tok && !cfg!(feature = "mut_seize_admits_lower") {
                Err(Refusal::NotHigher)
            } else if *mark != 0 && pred.mark != 0 && *mark != pred.mark && pred.mark != behind_mark(*mark) && !cfg!(feature = "mut_seize_overwrites_foreign_mark") {
                Err(Refusal::MarkHeld)
            } else if *tok == pred.tok && *holder == pred.holder && class_eq(*class, pred.class) && (*mark == 0 || *mark == pred.mark) && !cfg!(feature = "mut_seize_admits_lower") {
                Err(Refusal::NotHigher)
            } else {
                Ok(Checked {
                    head: Head {
                        fmt: pred.fmt,
                        holder: *holder,
                        class: *class,
                        vol: pred.vol,
                        inc: if cfg!(feature = "mut_step_changes_inc") { !pred.inc } else { pred.inc },
                        ver: pred.ver + 1,
                        tok: *tok,
                        life: pred.life,
                        def: pred.def,
                        published: pred.published,
                        cut_hw: pred.cut_hw,
                        indexed: pred.indexed,
                        manifest: pred.manifest,
                        mark: if *mark == 0 { pred.mark } else { *mark },
                        mark_since: if (*mark != 0 || pred.mark != 0) && !(cfg!(feature = "mut_seize_keeps_mark_since") && (*mark == 0 || *mark == pred.mark)) { pred.ver + 1 } else { pred.mark_since },
                        rollbacks: pred.rollbacks,
                    },
                    // `mut_seize_unconditioned`: the seize's CAS names no version, so it lands over a head that moved since the read.
                    cond: if cfg!(feature = "mut_seize_unconditioned") { 0 } else { pred.ver },
                })
            },
        },
        FreshEvent::Claim { inc, retired_def } => match gate(pred, if cfg!(feature = "mut_claim_ignores_inc") { pred.inc } else { *inc }) {
            Some(x) => Err(x),
            None => if !life_eq(pred.life, Life::Live) && !cfg!(feature = "mut_claim_admitted_on_creating") {
                Err(Refusal::BadLife)
            } else {
                Ok(Checked {
                    head: Head {
                        fmt: pred.fmt,
                        holder: pred.holder,
                        class: pred.class,
                        vol: pred.vol,
                        inc: pred.inc,
                        ver: pred.ver + 1,
                        tok: TOK_MAX,
                        life: Life::Purging,
                        def: match retired_def { None => pred.def, Some(d) => if cfg!(feature = "mut_claim_drops_retirement") { pred.def } else { *d } },
                        published: pred.published,
                        cut_hw: pred.cut_hw,
                        indexed: pred.indexed,
                        manifest: pred.manifest,
                        mark: pred.mark,
                        mark_since: pred.mark_since,
                        rollbacks: pred.rollbacks,
                    },
                    cond: pred.ver,
                })
            },
        },
        FreshEvent::Resize { inc, held, def } => match gate(pred, *inc) {
            Some(x) => Err(x),
            None => match fence(pred, *held) {
                Some(x) => Err(x),
                None => Ok(Checked {
                    head: Head {
                        fmt: pred.fmt,
                        holder: pred.holder,
                        class: pred.class,
                        vol: pred.vol,
                        inc: pred.inc,
                        ver: pred.ver + 1,
                        tok: if cfg!(feature = "mut_resize_raises_token") { *held } else { pred.tok },
                        life: pred.life,
                        def: *def,
                        published: pred.published,
                        cut_hw: pred.cut_hw,
                        indexed: if cfg!(feature = "mut_step_takes_unowned_field_from_writer") { false } else { pred.indexed },
                        manifest: pred.manifest,
                        mark: pred.mark,
                        mark_since: pred.mark_since,
                        rollbacks: pred.rollbacks,
                    },
                    cond: pred.ver,
                }),
            },
        },
        FreshEvent::Clear { inc, held } => match gate(pred, *inc) {
            Some(x) => Err(x),
            None => match fence(pred, *held) {
                Some(x) => Err(x),
                None => Ok(Checked {
                    head: Head {
                        fmt: pred.fmt,
                        holder: pred.holder,
                        class: pred.class,
                        vol: pred.vol,
                        inc: pred.inc,
                        ver: pred.ver + 1,
                        tok: pred.tok,
                        life: pred.life,
                        def: pred.def,
                        published: pred.published,
                        cut_hw: pred.cut_hw,
                        indexed: pred.indexed,
                        manifest: pred.manifest,
                        mark: if cfg!(feature = "mut_clear_keeps_mark") { pred.mark } else { 0 },
                        mark_since: if cfg!(feature = "mut_clear_keeps_mark") { pred.mark_since } else { 0 },
                        rollbacks: pred.rollbacks,
                    },
                    cond: pred.ver,
                }),
            },
        },
        FreshEvent::Restamp { inc, held, mark, since } => match gate(pred, *inc) {
            Some(x) => Err(x),
            None => match fence(pred, *held) {
                Some(x) => Err(x),
                None => if pred.mark == 0 {
                    Err(Refusal::NoMark)
                } else if *mark != pred.mark || *since != pred.mark_since {
                    Err(Refusal::MarkMoved)
                } else {
                    Ok(Checked {
                        head: Head {
                            fmt: pred.fmt,
                            holder: pred.holder,
                            class: pred.class,
                            vol: pred.vol,
                            inc: pred.inc,
                            ver: pred.ver + 1,
                            tok: pred.tok,
                            life: pred.life,
                            def: pred.def,
                            published: pred.published,
                            cut_hw: pred.cut_hw,
                            indexed: pred.indexed,
                            manifest: pred.manifest,
                            mark: pred.mark,
                            mark_since: if cfg!(feature = "mut_restamp_keeps_name") { pred.mark_since } else { pred.ver + 1 },
                            rollbacks: pred.rollbacks,
                        },
                        cond: pred.ver,
                    })
                },
            },
        },
        FreshEvent::Rollback { inc, mark, since } => match gate(pred, *inc) {
            Some(x) => Err(x),
            None => if !life_eq(pred.life, Life::Live) {
                Err(Refusal::BadLife)
            } else if pred.mark == 0 {
                Err(Refusal::NoMark)
            } else if (*mark != pred.mark || *since != pred.mark_since) && !cfg!(feature = "mut_rollback_ignores_name") {
                Err(Refusal::MarkMoved)
            } else if pred.rollbacks == u64::MAX {
                Err(Refusal::RollbacksFull)
            } else if pred.tok >= TOK_MAX - 1 && !cfg!(feature = "mut_rollback_no_fence") {
                Err(Refusal::BadToken)
            } else {
                Ok(Checked {
                    head: Head {
                        fmt: pred.fmt,
                        holder: pred.holder,
                        class: pred.class,
                        vol: pred.vol,
                        inc: pred.inc,
                        ver: pred.ver + 1,
                        tok: if cfg!(feature = "mut_rollback_no_fence") { pred.tok } else { pred.tok + 1 },
                        life: pred.life,
                        def: pred.def,
                        published: pred.published,
                        cut_hw: pred.cut_hw,
                        indexed: pred.indexed,
                        manifest: pred.manifest,
                        mark: if cfg!(feature = "mut_rollback_keeps_mark") { pred.mark } else { 0 },
                        mark_since: if cfg!(feature = "mut_rollback_keeps_mark") { pred.mark_since } else { 0 },
                        rollbacks: if cfg!(feature = "mut_rollback_not_counted") { pred.rollbacks } else { pred.rollbacks + 1 },
                    },
                    cond: pred.ver,
                })
            },
        },
    }
}

/// One write on any read (seize, claim, resize): none of them owns the manifest or `published`.
pub fn step_fresh(pred: &Fresh, ev: &FreshEvent) -> (r: Result<Checked, Refusal>)
    ensures
        r == step_fresh_spec(fr_head(*pred), *ev),
{
    step_fresh_head(&pred.head, ev)
}

/// The create. The incarnation is `draw`, minted here; `caller_inc` is never read.
#[allow(clippy::too_many_arguments)] // verus! code: the form the proof needs
pub fn create(vol: u128, draw: u128, caller_inc: u128, tok: u128, life: Life, def: u128, manifest: Manifest, holder: u128, class: Class, mark: u128) -> (r: Result<Checked, Refusal>)
    ensures
        r == create_spec(vol, draw, caller_inc, tok, life, def, manifest, holder, class, mark),
{
    if life_eq(life, Life::Purging) {
        Err(Refusal::BadLife)
    } else if tok == TOK_MAX {
        Err(Refusal::BadToken)
    } else {
        Ok(Checked {
            head: Head {
                fmt: FMT,
                vol,
                inc: if cfg!(feature = "mut_create_takes_caller_inc") { caller_inc } else { draw },
                ver: 1,
                tok,
                life,
                def,
                published: 0,
                cut_hw: 0,
                indexed: false,
                manifest,
                holder,
                class,
                mark: if cfg!(feature = "mut_create_births_no_mark") { 0 } else { mark },
                mark_since: if mark != 0 && !cfg!(feature = "mut_create_births_no_mark") { 1 } else { 0 },
                rollbacks: 0,
            },
            cond: 0,
        })
    }
}

fn delete_head(pred: &Head, expected_inc: u128, held: u128, fresh: bool) -> (r: Result<u64, Refusal>)
    ensures
        r == delete_spec(*pred, expected_inc, held, fresh),
{
    if pred.inc != expected_inc && !cfg!(feature = "mut_purge_ignores_inc") {
        Err(Refusal::WrongIncarnation)
    } else if (fresh && life_eq(pred.life, Life::Purging)) || !(life_eq(pred.life, Life::Purging) || (pred.cut_hw == 0 && !pred.indexed)) {
        Err(Refusal::NotClean)
    } else if !life_eq(pred.life, Life::Purging) && held < pred.tok && !cfg!(feature = "mut_delete_ignores_fence") {
        Err(Refusal::Fenced)
    } else {
        Ok(pred.ver)
    }
}

/// The delete of the head the purge itself wrote (its claim) or adopted: returns the version the conditional delete is conditioned on.
pub fn delete_owned(pred: &Owned, expected_inc: u128, held: u128) -> (r: Result<u64, Refusal>)
    ensures
        r == delete_spec(ow_head(*pred), expected_inc, held, false),
{
    delete_head(&pred.head, expected_inc, held, false)
}

/// The fast path's delete (nothing to clean) conditioned on the version it read: a delete names nothing, so a stale one is a refused CAS.
pub fn delete_fresh(pred: &Fresh, expected_inc: u128, held: u128) -> (r: Result<u64, Refusal>)
    ensures
        r == delete_spec(fr_head(*pred), expected_inc, held, true),
{
    delete_head(&pred.head, expected_inc, held, true)
}

fn conflict_of(h: &Head, bytes_equal: bool, my_inc: u128, held: u128, v_own: &Head, v_a: &Head) -> (r: Conflict)
    ensures
        r == on_conflict_spec(Some(*h), bytes_equal, my_inc, held, *v_own, *v_a),
{
    if bytes_equal {
        Conflict::Adopt
    } else if h.inc != my_inc {
        Conflict::Gone
    } else if held < h.tok && (held != 0 || cfg!(feature = "mut_zero_held_below_is_fenced")) {
        Conflict::Fenced
    } else if held < h.tok {
        Conflict::HaltConflict
    } else if held != h.tok {
        Conflict::LivePeer
    } else if h.published == v_own.published && (manifest_eq(&h.manifest, &v_own.manifest) || cfg!(feature = "mut_rebase_when_manifest_moved")) {
        Conflict::Rebase
    } else if (v_own.ver == v_a.ver || cfg!(feature = "mut_slot_lost_ignores_v_own")) && (h.ver as u128) == (v_a.ver as u128) + 1
        && (h.published as u128) == (v_a.published as u128) + 1 {
        if cfg!(feature = "mut_slot_lost_abandons") { Conflict::Gone } else { Conflict::SlotLost }
    } else if cfg!(feature = "mut_second_slot_lost_merges") {
        Conflict::SlotLost
    } else {
        Conflict::LivePeer
    }
}

fn head_eq(a: &Head, b: &Head) -> (r: bool)
    ensures
        r == (*a == *b),
{
    a.fmt == b.fmt && a.vol == b.vol && a.inc == b.inc && a.ver == b.ver && a.tok == b.tok && life_eq(a.life, b.life) && a.def == b.def
        && a.published == b.published && a.cut_hw == b.cut_hw && a.indexed == b.indexed && manifest_eq(&a.manifest, &b.manifest)
        && a.holder == b.holder && class_eq(a.class, b.class) && a.mark == b.mark && a.mark_since == b.mark_since && a.rollbacks == b.rollbacks
}

/// [`was_sent_spec`], executed: what [`on_conflict`]'s `bytes_equal` is, for a writer with more than one write it got no answer for.
#[allow(clippy::ptr_arg)]
pub fn was_sent(stored: &Head, sent: &Vec<Head>) -> (r: bool)
    ensures
        r == was_sent_spec(*stored, sent@),
{
    if cfg!(feature = "mut_only_last_sent_is_ours") {
        #[allow(clippy::len_zero)] // verus! code: the form the proof needs
        return sent.len() > 0 && head_eq(&sent[sent.len() - 1], stored);
    }
    let mut i: usize = 0;
    while i < sent.len()
        invariant
            0 <= i <= sent.len(),
            !cfg!(feature = "mut_only_last_sent_is_ours"),
            forall|j: int| 0 <= j < i ==> #[trigger] sent@[j] != *stored,
        decreases sent.len() - i,
    {
        if head_eq(&sent[i], stored) {
            assert(sent@[i as int] == *stored);
            return true;
        }
        i += 1;
    }
    false
}

/// The verdict on a re-read, and the version it adopts (only `Adopt`, `Rebase` and `SlotLost` make one).
pub fn on_conflict(stored: &Option<Fresh>, bytes_equal: bool, my_inc: u128, held: u128, v_own: &Owned, v_a: &Owned) -> (r: Verdict)
    ensures
        r.conflict == on_conflict_spec(opt_head(*stored), bytes_equal, my_inc, held, ow_head(*v_own), ow_head(*v_a)),
        r.adopted == opt_owned(adopted_spec(opt_head(*stored), r.conflict)),
{
    match stored {
        None => Verdict { conflict: Conflict::Gone, adopted: None },
        Some(f) => {
            let c = conflict_of(&f.head, bytes_equal, my_inc, held, &v_own.head, &v_a.head);
            let adopts = matches!(c, Conflict::Adopt | Conflict::Rebase | Conflict::SlotLost);
            let adopted = if adopts || cfg!(feature = "mut_commit_conditions_on_fresh_read") { Some(Owned { head: f.head }) } else { None };
            Verdict { conflict: c, adopted }
        },
    }
}

/// The decoder's decision over the decoded scalars and the encoded length. A `Fresh`: any decoded read.
pub fn decode(w: &Wire, len: usize, crc_ok: bool) -> (r: Option<Fresh>)
    ensures
        r == opt_fresh(decode_spec(*w, len as int, crc_ok)),
{
    let len_ok = len == WIRE_LEN || (cfg!(feature = "mut_head_trailing_bytes_accepted") && len > WIRE_LEN);
    if !len_ok || !crc_ok || (w.fmt != FMT && !cfg!(feature = "mut_head_fmt_unchecked")) || w.life_tag > 2 || w.indexed_tag > 1 || w.man_tag > 1 || w.class_tag > 2 || ((w.life_tag == 2) != (w.tok == TOK_MAX)) {
        None
    } else {
        Some(Fresh {
            head: Head {
                fmt: w.fmt,
                vol: w.vol,
                inc: w.inc,
                ver: w.ver,
                tok: w.tok,
                life: if w.life_tag == 0 { Life::Creating } else if w.life_tag == 1 { Life::Live } else { Life::Purging },
                def: w.def,
                published: w.published,
                cut_hw: w.cut_hw,
                indexed: w.indexed_tag == 1,
                manifest: if w.man_tag == 0 { Manifest::Inline(w.man) } else { Manifest::Spill(w.man) },
                holder: w.holder,
                class: if w.class_tag == 0 { Class::Instance } else if w.class_tag == 1 { Class::DataVolume } else { Class::NodeScoped },
                mark: w.mark,
                mark_since: w.mark_since,
                rollbacks: w.rollbacks,
            },
        })
    }
}

pub fn encode(h: &Head) -> (w: Wire)
    ensures
        w == encode_spec(*h),
{
    Wire {
        fmt: h.fmt,
        vol: h.vol,
        inc: h.inc,
        ver: h.ver,
        tok: h.tok,
        life_tag: match h.life {
            Life::Creating => 0u8,
            Life::Live => 1u8,
            Life::Purging => 2u8,
        },
        def: h.def,
        published: h.published,
        cut_hw: h.cut_hw,
        indexed_tag: if h.indexed { 1u8 } else { 0u8 },
        man_tag: match h.manifest {
            Manifest::Inline(_) => 0u8,
            Manifest::Spill(_) => 1u8,
        },
        man: match h.manifest {
            Manifest::Inline(x) => x,
            Manifest::Spill(x) => x,
        },
        holder: h.holder,
        class_tag: match h.class {
            Class::Instance => 0u8,
            Class::DataVolume => 1u8,
            Class::NodeScoped => 2u8,
        },
        mark: h.mark,
        mark_since: h.mark_since,
        rollbacks: h.rollbacks,
    }
}

pub fn reread(stored: &Option<Fresh>, inc: u128) -> (r: Reread)
    ensures
        r == reread_spec(opt_head(*stored), inc),
{
    match stored {
        None => Reread::NotFound,
        Some(f) => if f.head.inc == inc { Reread::Proceed } else { Reread::LineageLost },
    }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// Theorems
// ---------------------------------------------------------------------------------------------------------------------------------

/// The head a step made, if it did.
pub open spec fn made_o(pred: Head, ev: OwnedEvent) -> Head {
    ch_head(step_owned_spec(pred, ev)->Ok_0)
}

pub open spec fn made_f(pred: Head, ev: FreshEvent) -> Head {
    ch_head(step_fresh_spec(pred, ev)->Ok_0)
}

pub open spec fn mono(a: Head, b: Head) -> bool {
    b.inc == a.inc && b.vol == a.vol && b.ver >= a.ver && b.tok >= a.tok && b.published >= a.published && b.cut_hw >= a.cut_hw
}

/// Counters: every admitted owner write keeps the incarnation, raises `ver` by exactly 1, and never lowers `tok`, `published` or `cut_hw` (merge by
/// max). A commit raises `published` by exactly 1.
pub proof fn thm_head_counters_monotone(pred: Head, ev: OwnedEvent)
    requires
        step_owned_spec(pred, ev) is Ok,
    ensures
        mono(pred, made_o(pred, ev)),
        made_o(pred, ev).ver == pred.ver + 1,
        ev is Commit ==> made_o(pred, ev).published == pred.published + 1,
{
}

pub proof fn thm_head_counters_monotone_fresh(pred: Head, ev: FreshEvent)
    requires
        step_fresh_spec(pred, ev) is Ok,
    ensures
        mono(pred, made_f(pred, ev)),
        made_f(pred, ev).ver == pred.ver + 1,
{
}

/// The incarnation never changes under a write, and the event must name it.
pub proof fn thm_head_inc_is_fixed(pred: Head, ev: OwnedEvent)
    requires
        step_owned_spec(pred, ev) is Ok,
    ensures
        made_o(pred, ev).inc == pred.inc,
        ev_inc_o(ev) == pred.inc,
{
}

pub proof fn thm_head_inc_is_fixed_fresh(pred: Head, ev: FreshEvent)
    requires
        step_fresh_spec(pred, ev) is Ok,
    ensures
        made_f(pred, ev).inc == pred.inc,
        ev_inc_f(ev) == pred.inc,
{
}

/// A step keeps head validity (`Purging` exactly when the token is `MAX`, current format).
pub proof fn thm_step_preserves_validity(pred: Head, ev: OwnedEvent, ev2: FreshEvent)
    requires
        head_valid(pred),
    ensures
        step_owned_spec(pred, ev) is Ok ==> head_valid(made_o(pred, ev)),
        step_fresh_spec(pred, ev2) is Ok ==> head_valid(made_f(pred, ev2)),
{
}

/// CE-B: each writer changes only the fields it owns; every other field is copied from `pred`. The token moves only for a commit (held, after the
/// sync), a seize and a claim: a resize and a live never raise the fence.
pub proof fn thm_step_keeps_unowned_fields(pred: Head, ev: OwnedEvent)
    requires
        step_owned_spec(pred, ev) is Ok,
    ensures
        made_o(pred, ev).fmt == pred.fmt,
        made_o(pred, ev).vol == pred.vol,
        ev is Commit ==> made_o(pred, ev).def == pred.def && made_o(pred, ev).indexed == pred.indexed && made_o(pred, ev).life == pred.life
            && made_o(pred, ev).tok == ev_held_o(ev),
        ev is Live ==> made_o(pred, ev).published == pred.published && made_o(pred, ev).manifest == pred.manifest
            && made_o(pred, ev).cut_hw == pred.cut_hw && made_o(pred, ev).def == pred.def && made_o(pred, ev).indexed == pred.indexed
            && made_o(pred, ev).tok == pred.tok,
{
}

pub proof fn thm_step_keeps_unowned_fields_fresh(pred: Head, ev: FreshEvent)
    requires
        step_fresh_spec(pred, ev) is Ok,
    ensures
        made_f(pred, ev).fmt == pred.fmt,
        made_f(pred, ev).vol == pred.vol,
        !(ev is Claim) ==> made_f(pred, ev).life == pred.life,
        !(ev is Seize || ev is Claim || ev is Rollback) ==> made_f(pred, ev).tok == pred.tok,
        ev is Rollback ==> made_f(pred, ev).tok == pred.tok + 1,
        !(ev is Resize || (ev is Claim && ev->Claim_retired_def is Some)) ==> made_f(pred, ev).def == pred.def,
        ev is Claim && ev->Claim_retired_def is Some ==> made_f(pred, ev).def == ev->Claim_retired_def->Some_0,
        made_f(pred, ev).indexed == pred.indexed,
        ev is Seize ==> made_f(pred, ev).tok == ev_held_f(ev),
        ev is Claim ==> made_f(pred, ev).tok == TOK_MAX && made_f(pred, ev).life == Life::Purging,
{
}

/// F2 (CE-5), the rule: a write on a fresh read owns neither the manifest nor `published` nor `cut_hw`: whatever it writes, it keeps the chain of
/// commits it read, so a CAS conditioned on a fresh read can never unname a block (the worst case is a refused CAS). The types decide which events
/// a `Fresh` may take; this says what those events may do.
pub proof fn thm_a_fresh_predecessor_never_moves_the_chain(pred: Head, ev: FreshEvent)
    requires
        step_fresh_spec(pred, ev) is Ok,
    ensures
        made_f(pred, ev).published == pred.published,
        made_f(pred, ev).manifest == pred.manifest,
        made_f(pred, ev).cut_hw == pred.cut_hw,
{
}

/// F2 (CE-5), the mint: an `Owned` is made from a re-read only by an adoption (the bytes were ours, a rebase, or the one slot lost); every other
/// verdict (gone, fenced, halt, live peer) leaves the re-read fresh, and what is adopted is exactly the stored head.
pub proof fn thm_an_owned_head_is_minted_only_by_adoption(stored: Option<Head>, bytes_equal: bool, my_inc: u128, held: u128, v_own: Head, v_a: Head)
    ensures
        ({
            let c = on_conflict_spec(stored, bytes_equal, my_inc, held, v_own, v_a);
            &&& adopted_spec(stored, c) is Some ==> adopts(c) && stored is Some && adopted_spec(stored, c)->Some_0 == stored->Some_0
            &&& (c is Gone || c is Fenced || c is HaltConflict || c is LivePeer) ==> adopted_spec(stored, c) is None
        }),
{
}

/// An admitted write is conditioned on the version of the head it was built from, and its result is that version + 1.
pub proof fn thm_a_cas_is_conditioned_on_its_predecessors_version(pred: Head, ev: OwnedEvent, ev2: FreshEvent)
    ensures
        step_owned_spec(pred, ev) is Ok ==> ch_cond(step_owned_spec(pred, ev)->Ok_0) == pred.ver && made_o(pred, ev).ver == pred.ver + 1,
        step_fresh_spec(pred, ev2) is Ok ==> ch_cond(step_fresh_spec(pred, ev2)->Ok_0) == pred.ver && made_f(pred, ev2).ver == pred.ver + 1,
{
}

/// Purging is terminal: no write is admitted over a `Purging` head, so no write leaves it.
pub proof fn thm_purging_is_terminal(pred: Head, ev: OwnedEvent, ev2: FreshEvent)
    requires
        pred.life == Life::Purging,
    ensures
        step_owned_spec(pred, ev) is Err,
        step_fresh_spec(pred, ev2) is Err,
{
}

/// Life moves `Creating -> Live` (a live event) and `Live -> Purging` (a claim) only.
pub proof fn thm_life_moves_forward_only(pred: Head, ev: OwnedEvent, ev2: FreshEvent)
    ensures
        step_owned_spec(pred, ev) is Ok && made_o(pred, ev).life != pred.life ==> (ev is Live && pred.life == Life::Creating
            && made_o(pred, ev).life == Life::Live),
        step_fresh_spec(pred, ev2) is Ok && made_f(pred, ev2).life != pred.life ==> (ev2 is Claim && pred.life == Life::Live
            && made_f(pred, ev2).life == Life::Purging),
{
}

/// CE-11: every cut owns a distinct commit: a cut makes `published + 1` and its `cut_hw` is at least that slot, so a cut's `cut_hw` is never 0 and
/// never equals an earlier cut's.
pub proof fn thm_every_cut_has_its_own_commit(pred: Head, ev: OwnedEvent)
    requires
        ev is Commit,
        ev->Commit_cut,
        step_owned_spec(pred, ev) is Ok,
    ensures
        made_o(pred, ev).published == pred.published + 1,
        made_o(pred, ev).published >= 1,
        made_o(pred, ev).cut_hw >= made_o(pred, ev).published,
{
}

/// T7.2, why eliding is safe: a commit that is not needed is no cut, and the commit the kernel would admit changes no field of the head but `ver` and
/// `published`: the same manifest (so every block the manifest names is already named by `V_own`, the premise of eviction), the same token, definition,
/// `cut_hw`, `indexed` and life.
pub proof fn thm_an_elided_commit_changes_nothing_but_counters(pred: Head, held: u128, manifest_cid: u128, stored: bool, cut: bool, keys: Seq<PackKey>, ahead_of_disk: bool)
    requires
        !commit_needed_spec(pred, manifest_cid, cut, held, ahead_of_disk),
        commit_spec(pred, held, Manifest::Inline(manifest_cid), stored, cut, keys, ahead_of_disk) is Ok,
    ensures
        !cut,
        ch_head(commit_spec(pred, held, Manifest::Inline(manifest_cid), stored, cut, keys, ahead_of_disk)->Ok_0).mark == pred.mark,
        ch_head(commit_spec(pred, held, Manifest::Inline(manifest_cid), stored, cut, keys, ahead_of_disk)->Ok_0).manifest == pred.manifest,
        ch_head(commit_spec(pred, held, Manifest::Inline(manifest_cid), stored, cut, keys, ahead_of_disk)->Ok_0).tok == pred.tok,
        ch_head(commit_spec(pred, held, Manifest::Inline(manifest_cid), stored, cut, keys, ahead_of_disk)->Ok_0).def == pred.def,
        ch_head(commit_spec(pred, held, Manifest::Inline(manifest_cid), stored, cut, keys, ahead_of_disk)->Ok_0).cut_hw == pred.cut_hw,
        ch_head(commit_spec(pred, held, Manifest::Inline(manifest_cid), stored, cut, keys, ahead_of_disk)->Ok_0).indexed == pred.indexed,
        ch_head(commit_spec(pred, held, Manifest::Inline(manifest_cid), stored, cut, keys, ahead_of_disk)->Ok_0).life == pred.life,
{
}

/// T7.2: only a `Live` head's commit is elided. A `Creating` or `Purging` head always commits, so the kernel's life check (`BadLife`) answers it. Red
/// under `mut_commit_elided_when_not_live`.
pub proof fn thm_only_a_live_head_is_elided(pred: Head, held: u128, manifest_cid: u128, cut: bool, ahead_of_disk: bool)
    requires
        !commit_needed_spec(pred, manifest_cid, cut, held, ahead_of_disk),
    ensures
        pred.life == Life::Live,
{
}

/// The slot a cut names (DESIGN-v5.2-delta T2.2a): the `published` of its own W-cut commit and nothing else. The write counter of the local WAL
/// (`wal`) orders this node's writes and names no store object.
pub open spec fn cut_slot_spec(committed_published: u64, wal: u64) -> u64 {
    committed_published
}

/// What every object a cut names (owner marker, snapshot, ...) is keyed by: the commit's `published`, whatever the WAL counter reads.
#[cfg(not(feature = "mut_cut_names_by_wal_counter"))]
#[allow(unused_variables)] // verus! code: the form the proof needs
pub fn cut_slot(committed_published: u64, wal: u64) -> (r: u64)
    ensures
        r == cut_slot_spec(committed_published, wal),
{
    committed_published
}

/// Mutation: the cut is named by the WAL counter (a relocated volume's counter restarts below an earlier node's slots).
#[cfg(feature = "mut_cut_names_by_wal_counter")]
pub fn cut_slot(committed_published: u64, wal: u64) -> (r: u64)
    ensures
        r == cut_slot_spec(committed_published, wal),
{
    wal
}

/// T2.2a: a cut's slot is its commit's `published`, whatever any WAL counter holds, and sits above every earlier cut's (`cut_hw <= published`
/// holds of every head the chain makes).
pub proof fn thm_a_cuts_slot_is_its_commits_published(pred: Head, ev: OwnedEvent, wal: u64)
    requires
        ev is Commit,
        ev->Commit_cut,
        step_owned_spec(pred, ev) is Ok,
        pred.cut_hw <= pred.published,
    ensures
        cut_slot_spec(made_o(pred, ev).published, wal) == made_o(pred, ev).published,
        cut_slot_spec(made_o(pred, ev).published, wal) > pred.cut_hw,
        cut_slot_spec(made_o(pred, ev).published, wal) > pred.published,
{
}

/// Fence: a holder write whose held token is below the stored one is refused (a newer holder owns the volume) and writes nothing.
pub proof fn thm_a_superseded_holder_is_refused(pred: Head, ev: FreshEvent)
    requires
        fenced_write_f(ev),
        ev_inc_f(ev) == pred.inc,
        pred.life == Life::Live,
        pred.ver < u64::MAX,
        ev_held_f(ev) < pred.tok,
        ev_held_f(ev) != TOK_MAX,
    ensures
        step_fresh_spec(pred, ev) == Result::<Checked, Refusal>::Err(Refusal::Fenced),
{
}

pub proof fn thm_a_superseded_commit_is_refused(pred: Head, ev: OwnedEvent)
    requires
        ev is Commit,
        ev_inc_o(ev) == pred.inc,
        pred.life == Life::Live,
        pred.ver < u64::MAX,
        ev_held_o(ev) < pred.tok,
        ev_held_o(ev) != TOK_MAX,
    ensures
        step_owned_spec(pred, ev) == Result::<Checked, Refusal>::Err(Refusal::Fenced),
{
}

/// MAY_NAME is strict: a commit that names a key names it at the slot after the last commit, in its own volume and incarnation, under the held
/// token.
pub proof fn thm_may_name_is_strict(pred: Head, held: u128, k: PackKey)
    requires
        may_name_spec(pred, held, k),
    ensures
        k.vol == pred.vol,
        k.inc == pred.inc,
        k.tok == held,
        k.seq == pred.published + 1,
{
}

/// M1: every key an admitted commit names is pending against the head it was conditioned on (so no GC pass that read that head or a later one
/// deletes it before the commit lands), and it is at the new slot.
pub proof fn thm_a_commit_names_only_pending_keys(pred: Head, ev: OwnedEvent, i: int)
    requires
        ev is Commit,
        step_owned_spec(pred, ev) is Ok,
        0 <= i < ev->Commit_keys@.len(),
    ensures
        pending_spec(pred, ev->Commit_keys@[i]),
        ev->Commit_keys@[i].seq == made_o(pred, ev).published,
        ev->Commit_keys@[i].tok == made_o(pred, ev).tok,
{
    let keys = ev->Commit_keys@;
    assert(may_name_spec(pred, ev->Commit_held, keys[i]));
}

/// A key at a slot the head has passed (`seq <= published`) is never nameable: not by this head and, `published` only rising, by no later one.
pub proof fn thm_a_passed_slot_is_never_named(pred: Head, held: u128, k: PackKey)
    requires
        k.seq <= pred.published,
    ensures
        !may_name_spec(pred, held, k),
{
}

/// D15, pending fails closed: a key of the head's incarnation under a HIGHER token (a seize not yet read) is pending at any seq.
pub proof fn thm_a_higher_token_key_is_pending(h: Head, k: PackKey)
    requires
        k.vol == h.vol,
        k.inc == h.inc,
        k.tok > h.tok,
    ensures
        pending_spec(h, k),
{
}

/// A key under a lower token is never pending: its holder was superseded.
pub proof fn thm_a_lower_token_key_is_never_pending(h: Head, k: PackKey)
    requires
        k.tok < h.tok,
    ensures
        !pending_spec(h, k),
{
}

/// A key of another incarnation is never pending.
pub proof fn thm_a_foreign_incarnation_key_is_never_pending(h: Head, k: PackKey)
    requires
        k.inc != h.inc,
    ensures
        !pending_spec(h, k),
{
}

/// Chain: along any sequence of heads each of which is an admitted write from the one before, `tok`, `published`, `cut_hw` and `ver` only rise
/// and `inc` and `vol` stay.
pub open spec fn is_step(a: Head, b: Head) -> bool {
    (exists|ev: OwnedEvent| step_owned_spec(a, ev) is Ok && #[trigger] made_o(a, ev) == b)
        || (exists|ev: FreshEvent| step_fresh_spec(a, ev) is Ok && #[trigger] made_f(a, ev) == b)
}

/// A late PUT: after any admitted write, a key under a token below the new head's, or at a slot below `published` under its token, is not pending:
/// the fenced holder's keys are garbage on arrival.
pub proof fn thm_a_late_key_of_a_superseded_holder_is_not_pending(a: Head, b: Head, k: PackKey)
    requires
        is_step(a, b),
        k.tok < b.tok || (k.tok == b.tok && k.seq < b.published),
    ensures
        !pending_spec(b, k),
{
}

pub proof fn lemma_step_is_monotone(a: Head, b: Head)
    requires
        is_step(a, b),
    ensures
        mono(a, b),
{
    if exists|ev: OwnedEvent| step_owned_spec(a, ev) is Ok && #[trigger] made_o(a, ev) == b {
        let ev = choose|ev: OwnedEvent| step_owned_spec(a, ev) is Ok && #[trigger] made_o(a, ev) == b;
        thm_head_counters_monotone(a, ev);
    } else {
        let ev = choose|ev: FreshEvent| step_fresh_spec(a, ev) is Ok && #[trigger] made_f(a, ev) == b;
        thm_head_counters_monotone_fresh(a, ev);
    }
}

pub proof fn thm_counters_never_fall_along_any_chain(heads: Seq<Head>)
    requires
        heads.len() >= 1,
        forall|i: int| 0 <= i < heads.len() - 1 ==> #[trigger] is_step(heads[i], heads[i + 1]),
    ensures
        mono(heads[0], heads[heads.len() - 1]),
    decreases heads.len(),
{
    if heads.len() > 1 {
        let rest = heads.drop_first();
        assert forall|i: int| 0 <= i < rest.len() - 1 implies #[trigger] is_step(rest[i], rest[i + 1]) by {
            assert(rest[i] == heads[i + 1]);
            assert(rest[i + 1] == heads[i + 2]);
        }
        let z: int = 0;
        assert(is_step(heads[z], heads[z + 1]));
        assert(heads[z + 1] == heads[1]);
        lemma_step_is_monotone(heads[0], heads[1]);
        thm_counters_never_fall_along_any_chain(rest);
        assert(rest[rest.len() - 1] == heads[heads.len() - 1]);
        assert(rest[0] == heads[1]);
    }
}

/// Fence over every chain: once the stored token is above a writer's held token, it stays above it at every later head, so the writer's
/// holder writes are refused for good (until it seizes with a higher one).
pub proof fn thm_a_superseded_holder_is_refused_forever(heads: Seq<Head>, held: u128)
    requires
        heads.len() >= 1,
        forall|i: int| 0 <= i < heads.len() - 1 ==> #[trigger] is_step(heads[i], heads[i + 1]),
        held < heads[0].tok,
    ensures
        held < heads[heads.len() - 1].tok,
{
    thm_counters_never_fall_along_any_chain(heads);
}

/// CE-G: a purge destroys only its expected incarnation, and only the head it holds the version of; a head that still has index entries or
/// snapshots to clean is not deleted until the claim (`Purging`) is in; a live head is deleted only by a token not below the stored one.
pub proof fn thm_a_purge_destroys_only_its_expected_incarnation(pred: Head, expected: u128, held: u128, fresh: bool)
    requires
        delete_spec(pred, expected, held, fresh) is Ok,
    ensures
        pred.inc == expected,
        delete_spec(pred, expected, held, fresh)->Ok_0 == pred.ver,
        pred.life == Life::Purging || (pred.cut_hw == 0 && !pred.indexed && held >= pred.tok),
        fresh ==> pred.life != Life::Purging,
{
}

/// D19: the create mints the nonce itself. The head's inc is the create's own draw, whatever incarnation the command carried.
pub proof fn thm_create_mints_the_inc(vol: u128, draw: u128, a: u128, b: u128, tok: u128, life: Life, def: u128, man: Manifest, holder: u128, class: Class, mark: u128)
    ensures
        create_spec(vol, draw, a, tok, life, def, man, holder, class, mark) == create_spec(vol, draw, b, tok, life, def, man, holder, class, mark),
        create_spec(vol, draw, a, tok, life, def, man, holder, class, mark) is Ok ==> ch_head(create_spec(vol, draw, a, tok, life, def, man, holder, class, mark)->Ok_0).inc == draw,
{
}

/// Bug 23: the create's own CAS carries the writer mark, so the volume's first session is covered like every later one: the head is born holding
/// the attach id the creator persisted (and `mark_since` is the born version, 1), never a head with no mark that a lost first-session cache would
/// then attach over unrefused. Red under `mut_create_births_no_mark`.
pub proof fn thm_create_births_the_writer_mark(vol: u128, draw: u128, caller_inc: u128, tok: u128, life: Life, def: u128, man: Manifest, holder: u128, class: Class, mark: u128)
    requires
        create_spec(vol, draw, caller_inc, tok, life, def, man, holder, class, mark) is Ok,
    ensures
        ({
            let h = ch_head(create_spec(vol, draw, caller_inc, tok, life, def, man, holder, class, mark)->Ok_0);
            &&& h.mark == mark
            &&& h.mark_since == (if mark != 0 { 1u64 } else { 0u64 })
        }),
{
}

/// A created head is empty, valid, and its CAS is create-only.
pub proof fn thm_create_makes_an_empty_valid_head(vol: u128, draw: u128, caller_inc: u128, tok: u128, life: Life, def: u128, man: Manifest, holder: u128, class: Class, mark: u128)
    requires
        create_spec(vol, draw, caller_inc, tok, life, def, man, holder, class, mark) is Ok,
    ensures
        ({
            let c = create_spec(vol, draw, caller_inc, tok, life, def, man, holder, class, mark)->Ok_0;
            &&& head_valid(ch_head(c))
            &&& ch_head(c).ver == 1
            &&& ch_head(c).published == 0
            &&& ch_head(c).cut_hw == 0
            &&& !ch_head(c).indexed
            &&& ch_head(c).life != Life::Purging
            &&& ch_cond(c) == 0
        }),
{
}

/// The head is written after its content: an admitted commit that names a spill has the `m/` object stored.
pub proof fn thm_head_names_only_stored_content(pred: Head, ev: OwnedEvent)
    requires
        ev is Commit,
        step_owned_spec(pred, ev) is Ok,
    ensures
        made_o(pred, ev).manifest is Spill ==> ev->Commit_content_stored,
{
}

/// Codec: every valid head encodes to scalars that decode, at the exact length with a matching CRC, to itself.
pub proof fn thm_head_codec_roundtrip(h: Head)
    requires
        head_valid(h),
    ensures
        decode_spec(encode_spec(h), WIRE_LEN as int, true) == Some(h),
{
}

/// Codec: a head is decoded only if it is valid, of the exact length and with a matching CRC (trailing bytes are refused).
pub proof fn thm_decode_admits_only_valid_heads(w: Wire, len: int, crc_ok: bool)
    requires
        decode_spec(w, len, crc_ok) is Some,
    ensures
        head_valid(decode_spec(w, len, crc_ok)->Some_0),
        len == WIRE_LEN as int,
        crc_ok,
{
}

/// F1: `SlotLost` is exactly one foreign commit on the version adopted at the attach, with nothing written since: `V_own == V_a`, the stored head one
/// version and one commit past `V_a`.
pub proof fn thm_slot_lost_is_one_foreign_commit_on_the_attach_version(h: Head, bytes_equal: bool, my_inc: u128, held: u128, v_own: Head, v_a: Head)
    requires
        on_conflict_spec(Some(h), bytes_equal, my_inc, held, v_own, v_a) == Conflict::SlotLost,
    ensures
        v_own.ver == v_a.ver,
        h.ver == v_a.ver + 1,
        h.published == v_a.published + 1,
        h.inc == my_inc,
        held == h.tok,
{
}

/// F1: one `SlotLost` per attach. A `SlotLost` adopts the stored head (`ver = V_a.ver + 1`), so this writer's `V_own` is past `V_a` from then on, and
/// no later conflict of this attach, whatever the stored head, answers `SlotLost`: a second foreign commit is `LivePeer`.
pub proof fn thm_one_slot_lost_per_attach(h: Head, stored2: Option<Head>, bytes_equal: bool, my_inc: u128, held: u128, v_own: Head, v_a: Head)
    requires
        on_conflict_spec(Some(h), false, my_inc, held, v_own, v_a) == Conflict::SlotLost,
    ensures
        forall|b: bool, held2: u128| on_conflict_spec(stored2, b, my_inc, held2, h, v_a) != Conflict::SlotLost,
{
}

/// A rebase happens only when the stored head's `published` and manifest are the writer's own: the only things that moved are `def`, `indexed`
/// or `cut_hw`.
pub proof fn thm_rebase_only_if_the_commit_chain_is_unmoved(stored: Option<Head>, bytes_equal: bool, my_inc: u128, held: u128, v_own: Head, v_a: Head)
    requires
        on_conflict_spec(stored, bytes_equal, my_inc, held, v_own, v_a) == Conflict::Rebase,
    ensures
        stored is Some,
        stored->Some_0.published == v_own.published,
        stored->Some_0.manifest == v_own.manifest,
        stored->Some_0.inc == my_inc,
        held == stored->Some_0.tok,
{
}

/// D24: a holder with token 0 below a stored token is today's `Conflict`: it halts (it is neither fenced nor abandoned).
pub proof fn thm_a_zero_held_below_the_stored_token_halts(h: Head, my_inc: u128, v_own: Head, v_a: Head)
    requires
        h.inc == my_inc,
        h.tok > 0,
    ensures
        on_conflict_spec(Some(h), false, my_inc, 0, v_own, v_a) == Conflict::HaltConflict,
{
}

/// F1, the halt: every equal-token foreign move that is neither a rebase (the chain unmoved) nor the one commit on `V_a` the attach adopted (`SlotLost`)
/// is a `LivePeer`, and so is a held token ABOVE the stored one (the head went backwards): the writer halts loudly, adopting nothing. Nothing else
/// (gone, abandon, merge) is reachable from these shapes.
pub proof fn thm_any_other_equal_token_move_is_a_live_peer(h: Head, my_inc: u128, held: u128, v_own: Head, v_a: Head)
    requires
        h.inc == my_inc,
        held >= h.tok,
        held != h.tok || !(h.published == v_own.published && h.manifest == v_own.manifest),
        held != h.tok || !(v_own.ver == v_a.ver && h.ver as int == v_a.ver as int + 1 && h.published as int == v_a.published as int + 1),
    ensures
        on_conflict_spec(Some(h), false, my_inc, held, v_own, v_a) == Conflict::LivePeer,
{
}

/// The F2 mutant `mut_commit_accepts_fresh` loosens `step_owned`'s predecessor to a `Fresh` (a type fact in plain Rust below); this is its Verus-visible
/// face: the kernel declares that a commit takes an owned predecessor only.
pub open spec fn commit_takes_owned_only() -> bool {
    !cfg!(feature = "mut_commit_accepts_fresh")
}

pub proof fn thm_every_sent_head_is_adopted(sent: Seq<Head>, i: int, my_inc: u128, held: u128, v_own: Head, v_a: Head)
    requires
        0 <= i < sent.len(),
    ensures
        was_sent_spec(sent[i], sent),
        on_conflict_spec(Some(sent[i]), was_sent_spec(sent[i], sent), my_inc, held, v_own, v_a) == Conflict::Adopt,
{
    assert(sent.contains(sent[i]));
}

/// The other side: a head this writer did not send is never adopted as its own write.
pub proof fn thm_a_head_never_sent_is_not_adopted_as_ours(stored: Head, sent: Seq<Head>, my_inc: u128, held: u128, v_own: Head, v_a: Head)
    requires
        !sent.contains(stored),
    ensures
        !was_sent_spec(stored, sent),
        on_conflict_spec(Some(stored), was_sent_spec(stored, sent), my_inc, held, v_own, v_a) != Conflict::Adopt,
{
    if sent.len() > 0 {
        assert(sent.contains(sent.last()));
    }
}

pub proof fn thm_a_commit_takes_an_owned_predecessor_only()
    ensures
        commit_takes_owned_only(),
{
}

/// F1 liveness: a dead same-token predecessor's one in-flight commit on `V_a` (nothing written since the attach, the stored head one version and one
/// commit past `V_a`, the chain moved) is a `SlotLost`, which rebuilds and re-stages: it is neither abandoned nor halted.
pub proof fn lemma_a_dead_predecessors_one_commit_is_a_slot_lost(h: Head, my_inc: u128, held: u128, v_own: Head, v_a: Head)
    requires
        h.inc == my_inc,
        held == h.tok,
        v_own.ver == v_a.ver,
        h.ver as int == v_a.ver as int + 1,
        h.published as int == v_a.published as int + 1,
        h.published != v_own.published,
    ensures
        on_conflict_spec(Some(h), false, my_inc, held, v_own, v_a) == Conflict::SlotLost,
{
}

// ---------------------------------------------------------------------------------------------------------------------------------
// Liveness: every refusal has its cure
// ---------------------------------------------------------------------------------------------------------------------------------

/// A commit on a live head with room, with a token at least the stored one (and not `MAX`), naming keys at the next slot under it, with a stored
/// spill if it names one, is admitted.
pub proof fn lemma_a_correct_commit_is_admitted(pred: Head, ev: OwnedEvent)
    requires
        ev is Commit,
        ev_inc_o(ev) == pred.inc,
        pred.ver < u64::MAX,
        pred.published < u64::MAX,
        pred.life == Life::Live,
        ev_held_o(ev) >= pred.tok,
        ev_held_o(ev) != TOK_MAX,
        ev->Commit_manifest is Spill ==> ev->Commit_content_stored,
        all_may_name_spec(pred, ev_held_o(ev), ev->Commit_keys@),
    ensures
        step_owned_spec(pred, ev) is Ok,
{
}

/// NotStored / OutsideSlot cure: a writer whose commit was refused adopts the stored head (re-staging at its next slot) and commits on it: the same
/// lemma over the stored head. (`Stale` no longer exists: a fresh read is not a predecessor, so there is nothing to be stale about.)
pub proof fn lemma_a_stale_writer_adopts_and_commits(stored: Head, ev: OwnedEvent)
    requires
        ev is Commit,
        ev_inc_o(ev) == stored.inc,
        stored.ver < u64::MAX,
        stored.published < u64::MAX,
        stored.life == Life::Live,
        ev_held_o(ev) >= stored.tok,
        ev_held_o(ev) != TOK_MAX,
        ev->Commit_manifest is Spill ==> ev->Commit_content_stored,
        all_may_name_spec(stored, ev_held_o(ev), ev->Commit_keys@),
    ensures
        step_owned_spec(stored, ev) is Ok,
{
}

/// BadLife cure: a `Creating` head refuses a commit and goes `Live` by the create's own recheck, after which the same commit is admitted.
pub proof fn lemma_a_creating_head_goes_live_then_commits(pred: Head, held: u128, keys: Vec<PackKey>, man: Manifest)
    requires
        pred.life == Life::Creating,
        pred.ver < u64::MAX - 1,
        pred.published < u64::MAX,
        held >= pred.tok,
        held != TOK_MAX,
        !(man is Spill),
        all_may_name_spec(pred, held, keys@),
    ensures
        step_owned_spec(pred, OwnedEvent::Commit { inc: pred.inc, held, manifest: man, content_stored: true, cut: false, keys, ahead_of_disk: false })
            == Result::<Checked, Refusal>::Err(Refusal::BadLife),
        step_owned_spec(pred, OwnedEvent::Live { inc: pred.inc }) is Ok,
        step_owned_spec(
            made_o(pred, OwnedEvent::Live { inc: pred.inc }),
            OwnedEvent::Commit { inc: pred.inc, held, manifest: man, content_stored: true, cut: false, keys, ahead_of_disk: false },
        ) is Ok,
{
    let made = made_o(pred, OwnedEvent::Live { inc: pred.inc });
    assert forall|i: int| 0 <= i < keys@.len() implies #[trigger] may_name_spec(made, held, keys@[i]) by {
        assert(may_name_spec(pred, held, keys@[i]));
    }
}

/// NotHigher / BadToken / Fenced / the held-0 halt cure: a seize with a token above the stored one (and not `MAX`) is admitted, and then the seizing
/// writer's commit at that token is admitted (a re-attach is how a refused or halted writer is cured).
pub proof fn lemma_a_higher_seize_is_admitted(pred: Head, tok: u128, holder: u128, class: Class, keys: Vec<PackKey>, man: Manifest)
    requires
        pred.ver < u64::MAX - 1,
        pred.published < u64::MAX,
        pred.life == Life::Live,
        tok > pred.tok,
        tok != TOK_MAX,
        !(man is Spill),
        all_may_name_spec(pred, tok, keys@),
    ensures
        step_fresh_spec(pred, FreshEvent::Seize { inc: pred.inc, tok, holder, class, mark: 0 }) is Ok,
        step_owned_spec(
            made_f(pred, FreshEvent::Seize { inc: pred.inc, tok, holder, class, mark: 0 }),
            OwnedEvent::Commit { inc: pred.inc, held: tok, manifest: man, content_stored: true, cut: false, keys, ahead_of_disk: false },
        ) is Ok,
{
    let made = made_f(pred, FreshEvent::Seize { inc: pred.inc, tok, holder, class, mark: 0 });
    assert forall|i: int| 0 <= i < keys@.len() implies #[trigger] may_name_spec(made, tok, keys@[i]) by {
        assert(may_name_spec(pred, tok, keys@[i]));
    }
}

/// A same-generation re-fork on the same node (a higher lease revision) is a higher token: its seize is admitted and the old holder's commit is
/// refused `Fenced`.
pub proof fn lemma_a_same_generation_refork_is_fenced(pred: Head, generation: u64, l1: u64, l2: u64, holder: u128, class: Class, keys: Vec<PackKey>, man: Manifest)
    requires
        l1 < l2,
        pred.ver < u64::MAX - 1,
        pred.life == Life::Live,
        pred.tok as int == fence_token_spec(generation, l1),
        fence_token_spec(generation, l2) != TOK_MAX as int,
    ensures
        step_fresh_spec(pred, FreshEvent::Seize { inc: pred.inc, tok: fence_token_spec(generation, l2) as u128, holder, class, mark: 0 }) is Ok,
        step_owned_spec(
            made_f(pred, FreshEvent::Seize { inc: pred.inc, tok: fence_token_spec(generation, l2) as u128, holder, class, mark: 0 }),
            OwnedEvent::Commit { inc: pred.inc, held: pred.tok, manifest: man, content_stored: true, cut: false, keys, ahead_of_disk: false },
        ) == Result::<Checked, Refusal>::Err(Refusal::Fenced),
{
    fence_kernel::lemma_token_order(generation, l1, generation, l2);
    fence_kernel::lemma_token_injective(generation, l1, generation, l2);
}

/// Exhausted needs a full counter: the only head that refuses a write for room has `ver` or `published` at `u64::MAX`.
pub proof fn lemma_exhaustion_needs_a_full_counter(pred: Head, ev: OwnedEvent, ev2: FreshEvent)
    ensures
        step_owned_spec(pred, ev) == Result::<Checked, Refusal>::Err(Refusal::Exhausted) ==> pred.ver == u64::MAX || pred.published == u64::MAX,
        step_fresh_spec(pred, ev2) == Result::<Checked, Refusal>::Err(Refusal::Exhausted) ==> pred.ver == u64::MAX || pred.published == u64::MAX,
{
}

/// F1 liveness, held 0 included, no fairness premise: after a `SlotLost` the writer holds the stored head as `V_own`; its next commit, naming keys at
/// that head's next slot, is admitted; and any LATER equal-token conflict of the attach (`h2`, not the bytes it wrote) is a `Rebase` (only `def` or
/// `indexed` moved) or a `LivePeer` (halt): never a second `SlotLost`, never a silent abandon.
pub proof fn lemma_a_slot_lost_writer_commits_or_halts(stored: Head, v_a: Head, keys: Vec<PackKey>, man: Manifest, held: u128, h2: Head)
    requires
        stored.life == Life::Live,
        stored.ver as int == v_a.ver as int + 1,
        stored.ver < u64::MAX,
        stored.published < u64::MAX,
        held >= stored.tok,
        held != TOK_MAX,
        !(man is Spill),
        all_may_name_spec(stored, held, keys@),
        h2.inc == stored.inc,
        held >= h2.tok,
    ensures
        step_owned_spec(stored, OwnedEvent::Commit { inc: stored.inc, held, manifest: man, content_stored: true, cut: false, keys, ahead_of_disk: false }) is Ok,
        on_conflict_spec(Some(h2), false, stored.inc, held, stored, v_a) == Conflict::Rebase
            || on_conflict_spec(Some(h2), false, stored.inc, held, stored, v_a) == Conflict::LivePeer,
{
    if !(held == h2.tok && h2.published == stored.published && h2.manifest == stored.manifest) {
        thm_any_other_equal_token_move_is_a_live_peer(h2, stored.inc, held, stored, v_a);
    }
}

/// NotStored cure: once the `m/` object is stored, the same commit is admitted.
pub proof fn lemma_a_stored_spill_cures_not_stored(pred: Head, ev: OwnedEvent, ev2: OwnedEvent)
    requires
        ev is Commit,
        ev2 is Commit,
        ev->Commit_manifest is Spill,
        !ev->Commit_content_stored,
        ev2 == (OwnedEvent::Commit {
            inc: ev->Commit_inc,
            held: ev->Commit_held,
            manifest: ev->Commit_manifest,
            content_stored: true,
            cut: ev->Commit_cut,
            keys: ev->Commit_keys,
            ahead_of_disk: ev->Commit_ahead_of_disk,
        }),
        step_owned_spec(pred, ev) == Result::<Checked, Refusal>::Err(Refusal::NotStored),
        ev_inc_o(ev) == pred.inc,
        pred.ver < u64::MAX,
        pred.published < u64::MAX,
        pred.life == Life::Live,
        ev_held_o(ev) >= pred.tok,
        ev_held_o(ev) != TOK_MAX,
        all_may_name_spec(pred, ev_held_o(ev), ev->Commit_keys@),
    ensures
        step_owned_spec(pred, ev2) is Ok,
{
}

/// WrongIncarnation, for EVERY event kind: an event naming another incarnation than the head's is refused and writes nothing; the re-read answers
/// `LineageLost` (definite: the incarnation the caller named is gone) or, over no head, `NotFound`; and the event aimed at the head's incarnation is
/// not refused as `WrongIncarnation`.
pub proof fn lemma_a_reread_cures_wrong_incarnation(pred: Head, ev: OwnedEvent, ev2: FreshEvent)
    requires
        ev_inc_o(ev) != pred.inc,
        ev_inc_f(ev2) != pred.inc,
    ensures
        step_owned_spec(pred, ev) == Result::<Checked, Refusal>::Err(Refusal::WrongIncarnation),
        step_fresh_spec(pred, ev2) == Result::<Checked, Refusal>::Err(Refusal::WrongIncarnation),
        reread_spec(Some(pred), ev_inc_o(ev)) == Reread::LineageLost,
        reread_spec(Some(pred), ev_inc_f(ev2)) == Reread::LineageLost,
        reread_spec(Some(pred), pred.inc) == Reread::Proceed,
        reread_spec(None, ev_inc_o(ev)) == Reread::NotFound,
        step_owned_spec(pred, with_inc_o(ev, pred.inc)) != Result::<Checked, Refusal>::Err(Refusal::WrongIncarnation),
        step_fresh_spec(pred, with_inc_f(ev2, pred.inc)) != Result::<Checked, Refusal>::Err(Refusal::WrongIncarnation),
{
}

/// Purge: a claim on a live head is admitted and the delete at the version the claim wrote is then admitted: the head can always be removed. The fast
/// path (nothing to clean, a token not below the stored one) deletes a head it only read.
pub proof fn lemma_a_claim_then_delete_removes_the_head(pred: Head, held: u128)
    requires
        pred.ver < u64::MAX,
        pred.life == Life::Live,
    ensures
        step_fresh_spec(pred, FreshEvent::Claim { inc: pred.inc, retired_def: None }) is Ok,
        delete_spec(made_f(pred, FreshEvent::Claim { inc: pred.inc, retired_def: None }), pred.inc, held, false) is Ok,
        (pred.cut_hw == 0 && !pred.indexed && held >= pred.tok) ==> delete_spec(pred, pred.inc, held, true) is Ok,
{
}


// ---- the writer mark (bug 22) ---------------------------------------------------------------------------------------------------

/// A seize never overwrites another attach's mark: that writer's acknowledged writes are not published, and only its owner (the same id) or a rollback
/// may move the mark. Refused `MarkHeld`.
pub proof fn thm_a_seize_never_overwrites_a_foreign_mark(pred: Head, ev: FreshEvent)
    requires
        ev is Seize,
        ev->Seize_mark != 0,
        pred.mark != 0,
        ev->Seize_mark != pred.mark,
        pred.mark != behind_mark_spec(ev->Seize_mark),
        pred.life == Life::Live,
        ev_held_f(ev) != TOK_MAX,
        ev_held_f(ev) >= pred.tok,
        ev_inc_f(ev) == pred.inc,
        pred.ver < u64::MAX,
    ensures
        step_fresh_spec(pred, ev) == Err::<Checked, Refusal>(Refusal::MarkHeld),
{
}

/// A seize that is admitted sets the mark it carries (0 leaves the head's), and one that leaves a marked head stamps the version it wrote, a
/// replay of the same cache's included: every writer attach that writes the head has its own name.
pub proof fn thm_a_seize_sets_its_mark(pred: Head, ev: FreshEvent)
    requires
        ev is Seize,
        step_fresh_spec(pred, ev) is Ok,
    ensures
        made_f(pred, ev).mark == (if ev->Seize_mark == 0 { pred.mark } else { ev->Seize_mark }),
        ((ev->Seize_mark != 0 || pred.mark != 0) && pred.ver < u64::MAX) ==> made_f(pred, ev).mark_since == pred.ver + 1,
{
}

/// The head's `holder` is the last node that seized it: a seize sets its own, and no other write moves it.
pub proof fn thm_the_holder_is_the_last_seizers(pred: Head, ev: FreshEvent)
    requires
        step_fresh_spec(pred, ev) is Ok,
    ensures
        made_f(pred, ev).holder == (if ev is Seize { ev->Seize_holder } else { pred.holder }),
{
}

pub proof fn thm_an_owner_write_keeps_the_holder(pred: Head, ev: OwnedEvent)
    requires
        step_owned_spec(pred, ev) is Ok,
    ensures
        made_o(pred, ev).holder == pred.holder,
{
}

/// A drain that published everything clears the mark (and nothing else but `ver`): the head a `Clear` writes holds no mark.
pub proof fn thm_a_clear_leaves_no_mark(pred: Head, ev: FreshEvent)
    requires
        ev is Clear,
        step_fresh_spec(pred, ev) is Ok,
    ensures
        made_f(pred, ev).mark == 0,
        made_f(pred, ev).mark_since == 0,
        made_f(pred, ev).tok == pred.tok,
        made_f(pred, ev).published == pred.published,
        made_f(pred, ev).manifest == pred.manifest,
{
}

/// The mark moves only by a seize that carries one (to its own id, over a head with none, its own, or its own [`behind_mark`]) or by a drain or
/// rollback that clears it: a write on a head with no mark leaves it with none unless it is a `Seize` of a mark, and no write turns one writer's mark
/// into another's. An owner's commit moves it only to its own behind mark (`commit_mark_spec`).
pub proof fn thm_a_mark_rises_only_at_a_seize(pred: Head, ev: FreshEvent)
    requires
        step_fresh_spec(pred, ev) is Ok,
    ensures
        (pred.mark == 0 && made_f(pred, ev).mark != 0) ==> (ev is Seize && ev->Seize_mark != 0),
        (pred.mark != 0) ==> (made_f(pred, ev).mark == pred.mark || made_f(pred, ev).mark == 0
            || (ev is Seize && pred.mark == behind_mark_spec(made_f(pred, ev).mark))),
{
}

/// What an admitted write leaves of the head's identity and counters: the incarnation, `ver` up by exactly one, and (the fields a caller reasons about
/// the writer's standing from) the token and the life each event sets.
pub proof fn thm_an_admitted_write_keeps_the_incarnation_and_moves_the_token_by_its_event(pred: Head, ev: FreshEvent)
    requires
        step_fresh_spec(pred, ev) is Ok,
    ensures
        made_f(pred, ev).inc == pred.inc,
        made_f(pred, ev).ver == pred.ver + 1,
        ev is Seize ==> made_f(pred, ev).tok == ev->Seize_tok && made_f(pred, ev).life == pred.life,
        (ev is Clear || ev is Resize || ev is Restamp) ==> made_f(pred, ev).tok == pred.tok && made_f(pred, ev).life == pred.life,
        ev is Rollback ==> made_f(pred, ev).tok == pred.tok + 1 && made_f(pred, ev).life == pred.life,
        ev is Claim ==> made_f(pred, ev).life == Life::Purging,
{
}

/// The owner's writes: the incarnation kept, `ver` up by exactly one, a commit's token is the held one, a live makes the head `Live`.
pub proof fn thm_an_admitted_owner_write_keeps_the_incarnation_and_sets_its_token(pred: Head, ev: OwnedEvent)
    requires
        step_owned_spec(pred, ev) is Ok,
    ensures
        made_o(pred, ev).inc == pred.inc,
        made_o(pred, ev).ver == pred.ver + 1,
        ev is Commit ==> made_o(pred, ev).tok == ev->Commit_held && made_o(pred, ev).life == pred.life,
        ev is Live ==> made_o(pred, ev).tok == pred.tok && made_o(pred, ev).life == Life::Live,
{
}

pub proof fn thm_an_owner_write_keeps_the_mark(pred: Head, ev: OwnedEvent)
    requires
        step_owned_spec(pred, ev) is Ok,
    ensures
        made_o(pred, ev).mark == (if ev is Commit { commit_mark_spec(pred.mark, ev->Commit_ahead_of_disk) } else { pred.mark }),
{
}

/// The operator's rollback clears the mark and counts the acceptance, so a consumer that must not trust older state sees a new identity; it admits
/// no head without a mark (nothing to accept).
pub proof fn thm_a_rollback_clears_the_mark_and_is_counted(pred: Head, ev: FreshEvent)
    requires
        ev is Rollback,
        step_fresh_spec(pred, ev) is Ok,
    ensures
        pred.mark != 0,
        ev->Rollback_mark == pred.mark,
        ev->Rollback_since == pred.mark_since,
        made_f(pred, ev).mark == 0,
        made_f(pred, ev).rollbacks == pred.rollbacks + 1,
{
}

/// A rollback that lands late: it names a writer attach reported at or before `pred.ver`, and another attach (any node's, the same cache's
/// included) has seized since. It is refused `MarkMoved`, so that writer keeps its mark and its token.
pub proof fn thm_a_rollback_named_before_a_later_attach_is_refused(pred: Head, ev: FreshEvent, mark: u128, since: u64)
    requires
        ev is Seize,
        ev->Seize_mark != 0 || pred.mark != 0,
        step_fresh_spec(pred, ev) is Ok,
        since <= pred.ver,
        pred.ver + 1 < u64::MAX,
    ensures
        step_fresh_spec(made_f(pred, ev), FreshEvent::Rollback { inc: pred.inc, mark, since }) == Err::<Checked, Refusal>(Refusal::MarkMoved),
{
    thm_a_seize_sets_its_mark(pred, ev);
}

/// The rollback fences: the token rises, so the writer that held the head's token before (live on any node) fails its fence at its next commit, and
/// can never publish over the rollback.
pub proof fn thm_a_rollback_fences_the_prior_writer(pred: Head, ev: FreshEvent)
    requires
        ev is Rollback,
        step_fresh_spec(pred, ev) is Ok,
    ensures
        made_f(pred, ev).tok == pred.tok + 1,
        fence_spec(made_f(pred, ev), pred.tok) == Some(Refusal::Fenced),
{
}

/// Whether an open that found a writer's mark `(found_mark, found_since)` and now holds `(mark, since)` left that name standing, so it owes a
/// restamp. An open whose own seize wrote the head renamed it ([`thm_a_seize_sets_its_mark`]); one that found no mark, or set another, has no old
/// name to retire.
pub open spec fn owes_restamp_spec(found_mark: u128, found_since: u64, mark: u128, since: u64) -> bool {
    // `mut_reopen_owes_nothing`: the open that wrote nothing keeps the name (the hole this closes).
    !cfg!(feature = "mut_reopen_owes_nothing") && found_mark != 0 && mark == found_mark && since == found_since
}

pub fn owes_restamp(found_mark: u128, found_since: u64, mark: u128, since: u64) -> (r: bool)
    ensures
        r == owes_restamp_spec(found_mark, found_since, mark, since),
{
    !cfg!(feature = "mut_reopen_owes_nothing") && found_mark != 0 && mark == found_mark && since == found_since
}

/// An open that left the name it found standing owes its replacement, and one whose writer's name moved, or that found no mark, owes nothing.
pub proof fn thm_a_name_left_standing_is_owed(mark: u128, since: u64, now_mark: u128, now_since: u64)
    ensures
        mark != 0 && now_mark == mark && now_since == since ==> owes_restamp_spec(mark, since, now_mark, now_since),
        mark == 0 || now_mark != mark || now_since != since ==> !owes_restamp_spec(mark, since, now_mark, now_since),
{
}

/// A rollback that named the writer before its restamp is refused after it: the writer keeps its mark and its token.
pub proof fn thm_a_rollback_named_before_a_restamp_is_refused(pred: Head, held: u128)
    requires
        step_fresh_spec(pred, FreshEvent::Restamp { inc: pred.inc, held, mark: pred.mark, since: pred.mark_since }) is Ok,
        pred.mark_since <= pred.ver,
        pred.ver + 1 < u64::MAX,
    ensures
        step_fresh_spec(
            made_f(pred, FreshEvent::Restamp { inc: pred.inc, held, mark: pred.mark, since: pred.mark_since }),
            FreshEvent::Rollback { inc: pred.inc, mark: pred.mark, since: pred.mark_since },
        ) == Err::<Checked, Refusal>(Refusal::MarkMoved),
{
}

/// The writer's own next commit is not stale after a restamp: a commit conditioned on the head before it finds the head at its token, its
/// `published` and its manifest, and rebases; and a commit that lands first leaves the restamp admitted, or (one that turns the mark into the
/// writer's behind mark) has itself replaced the name, so nothing is owed.
pub proof fn thm_a_restamp_and_the_writers_commit_both_work(pred: Head, v_a: Head, commit: OwnedEvent, held: u128)
    requires
        held == pred.tok,
        pred.ver + 2 < u64::MAX,
    ensures
        ({
            let e = FreshEvent::Restamp { inc: pred.inc, held, mark: pred.mark, since: pred.mark_since };
            step_fresh_spec(pred, e) is Ok ==> on_conflict_spec(Some(made_f(pred, e)), false, pred.inc, held, pred, v_a) == Conflict::Rebase
        }),
        ({
            let e = FreshEvent::Restamp { inc: pred.inc, held, mark: pred.mark, since: pred.mark_since };
            commit is Commit && commit->Commit_held == held && step_owned_spec(pred, commit) is Ok && step_fresh_spec(pred, e) is Ok
                ==> step_fresh_spec(made_o(pred, commit), e) is Ok
                    || !owes_restamp_spec(pred.mark, pred.mark_since, made_o(pred, commit).mark, made_o(pred, commit).mark_since)
        }),
{
}

/// Liveness partner: an owed restamp is admitted on a `Live` head still holding the name the open found, under a token the fence admits, and after it
/// nothing is owed. Under the fairness axiom that the store answers one attempt, every owed restamp therefore settles: it lands here, or the step
/// refuses, and it refuses only when the head no longer holds that name or the fence refuses the writer.
pub proof fn lemma_an_owed_restamp_is_admitted(pred: Head, held: u128, mark: u128, since: u64)
    requires
        since <= pred.ver,
        pred.ver < u64::MAX,
    ensures
        ({
            let e = FreshEvent::Restamp { inc: pred.inc, held, mark, since };
            &&& step_fresh_spec(pred, e) is Ok <==> fence_spec(pred, held) is None && mark != 0 && pred.mark == mark && pred.mark_since == since
            &&& step_fresh_spec(pred, e) is Ok ==> !owes_restamp_spec(mark, since, made_f(pred, e).mark, made_f(pred, e).mark_since)
        }),
{
}

} // verus!

// ---------------------------------------------------------------------------------------------------------------------------------
// Plain Rust: who may hold an `Owned`
// ---------------------------------------------------------------------------------------------------------------------------------
//
// `Owned` has no public constructor. A caller gets one only from a `HeadStore` round trip run by this module: [`attach`] (a read the writer adopts: the
// attach/seize, the create's completion, the handoff successor's adopt), [`write`] (its own CAS applied, or an ambiguous one re-read as landed), or
// an [`on_conflict`] adoption. The store implementation supplies only a read and a CAS that answer with plain data; it never builds an `Owned`.

mod sealed {
    pub trait Sealed {}
}

/// A predecessor `step_owned` accepts: only an [`Owned`] (sealed: no other type can implement it).
pub trait OwnedPred: sealed::Sealed {
    fn pred_head(&self) -> &Head;
}

impl sealed::Sealed for Owned {}

impl OwnedPred for Owned {
    fn pred_head(&self) -> &Head {
        &self.head
    }
}

/// MUTANT `mut_commit_accepts_fresh`: a commit on a fresh read typechecks (the CE-5 bug F2 closes). `tests/ui/commit_on_a_read.rs` must then compile and
/// the trybuild test goes red.
#[cfg(feature = "mut_commit_accepts_fresh")]
impl sealed::Sealed for Fresh {}

#[cfg(feature = "mut_commit_accepts_fresh")]
impl OwnedPred for Fresh {
    fn pred_head(&self) -> &Head {
        &self.head
    }
}

/// One owner write (commit, cut, live): the store accepts only the [`Checked`] this returns, conditioned on its `cond`, the version of `pred`. Its
/// decision is `step_owned_spec` (`step_owned_head` is verified against it).
pub fn step_owned<P: OwnedPred>(pred: &P, ev: &OwnedEvent) -> Result<Checked, Refusal> {
    step_owned_head(pred.pred_head(), ev)
}

/// What a store's CAS answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cas {
    Applied,
    /// The stored version is not the one the CAS was conditioned on (or the key exists, for a create).
    Refused,
    /// A timeout or an unknown outcome: re-read to learn.
    Ambiguous,
}

/// The head store, as the kernel drives it: a read and a conditional write, answering with plain data.
#[allow(async_fn_in_trait)]
pub trait HeadStore {
    type Error;
    /// GET the head: `None` when absent.
    async fn read(&self) -> Result<Option<Fresh>, Self::Error>;
    /// The conditional write of `c.head()` at `c.cond()` (0: create-only).
    async fn cas(&self, c: &Checked) -> Result<Cas, Self::Error>;
}

/// The outcome of [`write`].
#[derive(Debug, PartialEq, Eq)]
pub enum Written {
    /// The head this writer sent is stored (applied, or an ambiguous write re-read as landed): its own version.
    Landed(Owned),
    /// Another head is stored (or none): the re-read, for [`on_conflict`].
    Refused(Option<Fresh>),
}

/// Read the head and adopt it as this writer's own (an attach, a seize's read, a create's completion, a handoff adopt).
pub async fn attach<S: HeadStore>(s: &S) -> Result<Option<Owned>, S::Error> {
    Ok(s.read().await?.map(|f| Owned { head: f.head }))
}

/// Run the store's CAS of `c`. An applied CAS, or an ambiguous one whose re-read is the head sent, is `Landed`; anything else is `Refused` with the re-read.
pub async fn write<S: HeadStore>(s: &S, c: &Checked) -> Result<Written, S::Error> {
    match s.cas(c).await? {
        Cas::Applied => Ok(Written::Landed(Owned { head: c.head })),
        Cas::Refused => Ok(Written::Refused(s.read().await?)),
        Cas::Ambiguous => {
            let stored = s.read().await?;
            match stored {
                Some(f) if f.head == c.head => Ok(Written::Landed(Owned { head: f.head })),
                other => Ok(Written::Refused(other)),
            }
        }
    }
}
