//! What an export's attach does when its local cache may have been lost (bug 22), as one pure function proven with Verus, called verbatim by the
//! router's attach (`block/router.rs`) and by the handoff model.
//!
//! An acknowledged FLUSH is durable on the local cache only; publication to the store is async. If the cache directory is lost (node or SSD
//! loss) and the export is attached again with an empty one, the open path would serve the last published head: the acknowledged writes are gone
//! and nothing says so. The head therefore carries a writer mark (`head_kernel::Head::mark`): the attach id of a writer that has not drained.
//! The attach sets it by the seize's own CAS; the detach teardown, which quiesces the export and drains it clean, clears it (`FreshEvent::Clear`; a drain of an export that stays writable does not, bug 29); the operator's rollback accepts
//! the loss and clears it (`FreshEvent::Rollback`).
//!
//! * [`attach_verdict`]: from the head's mark and the attach id the cache directory holds (`Local`), `Proceed` (no mark: a normal attach, which sets
//!   its own), `Replay` (the mark is ours: the cache holds the writes it stands for, the open replays them) or `CacheLost` (a mark the cache does
//!   not own: typed refusal, never an open).
//! * [`thm_an_empty_cache_never_proceeds_over_a_mark`]: no `Proceed` over a mark, and in particular none with an absent cache.
//! * [`thm_a_cache_replays_only_its_own_mark`]: `Replay` exactly when the mark is the cache's own id.
//! * [`AttachGo`] / [`attach_go`] (bug 26): the go-ahead every seize (`HeadRegister::attach_marked`) takes, minted only from the head's mark and the cache's own
//!   id (the verdict is decided inside, never handed in) and never for `CacheLost`, so no attach path can skip or choose the verdict.
//! * Liveness partners: [`lemma_a_cleared_mark_lets_a_fresh_attach_proceed`],
//!   [`lemma_a_delivered_drain_clears_the_mark_in_rank_steps`] and [`lemma_a_delivered_drain_lets_a_fresh_attach_proceed`] (the ranking [`drain_rank`], the
//!   writes up to the clear; `run_k` over the environment's write sequence; the named axiom DRAIN-DELIVERED, [`drain_delivered`], a `requires` on that
//!   sequence: the clear is in it and no write before it supersedes the writer; the bound `k >= drain_rank`; the kernel's `Clear` is derived `Ok`, not
//!   assumed), [`lemma_a_delivered_drain_ranks_the_head_down_and_a_fresh_attach_proceeds`] (the end state, under the extra premise of no marking write
//!   after the clear), [`lemma_a_rollback_lets_a_fresh_attach_proceed`] and [`lemma_an_attach_that_set_its_mark_replays_after_a_restart`].
//!
//! **A superseded cache.** The verdict above reads the mark alone, and a head another node attached, drained and detached holds none: a cache this
//! node kept across that would `Proceed` and serve, then publish, its old map over the other node's writes. [`superseded`] is the decision every
//! attach over a kept cache takes first: the head is gone or another incarnation, or another node attached since (the head's `holder` is not this
//! node, and the head does not hold this cache's own mark). A superseded cache is closed and its files removed; its dirty blocks can never be
//! published.
//! * [`lemma_another_nodes_attach_supersedes_the_cache`] and [`lemma_a_superseded_cache_stays_superseded`]: another node's attach supersedes, and
//!   no later write but this node's own seize undoes it.
//! * [`lemma_the_same_node_is_never_superseded`] (the liveness partner): with no other node's seize (a rollback, a drain's clear, a resize, commits
//!   and this node's own seizes included) the cache is never superseded.
//! * [`thm_a_cache_that_holds_its_own_mark_is_never_superseded`]: whatever the holder says.
//!
//! Mutation (`scripts/verify-kernels.sh --features mut_x` must go red): `mut_cache_loss_today` is main before this module: the open path reads no
//! mark (every verdict is `Proceed`) and sets none (`mark_to_set` is `0`, so no `.attach` is written and no head gains a mark).
//! `mut_attach_keeps_superseded_cache`: no cache is ever superseded (main before [`superseded`]: a kept cache goes on after another node's writes).
//! `mut_rollback_leaves_cache`, `mut_absent_head_makes_blank`, `mut_create_ignores_what_is_owed`, `mut_reread_not_judged`: see [`superseded`],
//! [`may_make_head`], [`map_still_current`]. `mut_recovery_makes_head`, `mut_resident_answers_any_create`: see [`may_make_head`], [`resident_on_create`].

#[cfg_attr(not(verus_only), allow(unused_imports))] // used inside `verus!` only: a build without Verus strips the proofs that name them
use crate::handoff_phase::WritesEnded;
use crate::head_kernel::{self as hk, FreshEvent, Head, OwnedEvent};
use crate::durability::Trust;
use vstd::prelude::*;

verus! {

/// The id an attach mints from a random `draw`: odd and above 1, so that clearing its low bit ([`hk::behind_mark`]) is no attach id and not `0`.
pub fn attach_id(draw: u128) -> (id: u128)
    ensures
        id % 2 == 1,
        id > 1,
{
    assert((draw | 3u128) % 2 == 1 && (draw | 3u128) > 1) by (bit_vector);
    draw | 3
}

/// Whether the head's mark says this directory's writer published bytes its files do not durably hold.
pub open spec fn is_behind_spec(mark: u128, local: Local) -> bool {
    local is Attached && mark != local->Attached_0 && mark == hk::behind_mark_spec(local->Attached_0)
}

pub fn is_behind(mark: u128, local: Local) -> (b: bool)
    ensures
        b == is_behind_spec(mark, local),
{
    matches!(local, Local::Attached(id) if mark != id && mark == hk::behind_mark(id))
}

/// The go-ahead to remove the files recovery would read, because the store has passed them: minted only by [`discard_go`] (an open over kept
/// files) or [`ClearGo::discard_go`] (a detach about to clear the writer's mark). The one fn that removes them takes it.
pub struct DiscardGo {
    #[allow(dead_code)]
    sealed: (),
}

/// Who opens a kept directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Opener {
    /// The directory's only holder.
    Sole,
    /// A handoff successor beside its live predecessor, which holds the files: it removes nothing.
    Successor,
}

/// The one rule of an open over kept files, from what the store holds (`mark`, the head's: `0` with no head) and what the directory says
/// (`local`, its attach id; `trust`, `durability::open_trust` over its boot record). A head read that fails is the open's error before this is
/// asked: nothing is replayed over a store that cannot be read.
///
/// A behind mark means a commit named bytes a failed local sync left in the page cache only. While that machine runs (`PageCacheSyncFailed`, or a
/// successor beside its predecessor) the page cache is newer than the store and is replayed. Otherwise the durable bytes are older than what was
/// published, and replaying them would put them back over it. Nothing acknowledged is lost by removing them: every FLUSH-acknowledged write was
/// in the publish that marked, and a cache with a failed sync acknowledges no other.
/// `mut_behind_files_replayed` is origin/main.
pub open spec fn discards_spec(mark: u128, local: Local, opener: Opener, trust: Trust) -> bool {
    is_behind_spec(mark, local) && opener == Opener::Sole && trust != Trust::PageCacheSyncFailed && !cfg!(feature = "mut_behind_files_replayed")
}

pub fn discard_go(mark: u128, local: Local, opener: Opener, trust: Trust) -> (r: Option<DiscardGo>)
    ensures
        r is Some <==> discards_spec(mark, local, opener, trust),
{
    if is_behind(mark, local) && matches!(opener, Opener::Sole) && !matches!(trust, Trust::PageCacheSyncFailed) && !cfg!(feature = "mut_behind_files_replayed") {
        Some(DiscardGo { sealed: () })
    } else {
        None
    }
}

/// After a commit that named bytes the writer's files may lose, no open by that writer once the failed sync is out of the page cache replays them,
/// however many commits follow; the same cache is still its owner (`Replay`, never `CacheLost`).
pub proof fn thm_files_the_store_passed_are_never_replayed(pred: Head, id: u128, later_ahead: bool, trust: Trust)
    requires
        id % 2 == 1,
        id > 1,
        pred.mark == id,
    ensures
        ({
            let marked = hk::commit_mark_spec(pred.mark, true);
            let after = hk::commit_mark_spec(marked, later_ahead);
            &&& trust != Trust::PageCacheSyncFailed ==> discards_spec(after, Local::Attached(id), Opener::Sole, trust)
            &&& verdict_spec(after, Local::Attached(id)) == Verdict::Replay
        }),
{
}

/// Liveness partner (completeness): a writer whose publishes were all from durable files replays them, whatever happened to the machine; and so
/// does every writer while its page cache holds a failed sync's bytes.
pub proof fn thm_files_the_store_has_not_passed_are_replayed(mark: u128, local: Local, opener: Opener, trust: Trust)
    requires
        local == Local::Attached(mark) || opener == Opener::Successor || trust == Trust::PageCacheSyncFailed,
    ensures
        !discards_spec(mark, local, opener, trust),
{
}

/// The writer attach that follows a discard takes its own mark again: the files it now writes hold nothing the store has passed. Without it a
/// second power loss would discard FLUSH-acknowledged writes (`mut_renewed_dir_stays_behind`).
pub proof fn thm_a_renewed_directory_owns_its_plain_mark(mark: u128, local: Local, id: u128)
    requires
        is_behind_spec(mark, local),
    ensures
        renewed_mark_spec(mark_to_set_spec(verdict_spec(mark, local), id), mark, local) == local->Attached_0,
{
}

pub open spec fn renewed_mark_spec(go: u128, mark: u128, local: Local) -> u128 {
    if is_behind_spec(mark, local) && !cfg!(feature = "mut_renewed_dir_stays_behind") { local->Attached_0 } else { go }
}

/// Whether a flush pass may be published. One that names bytes the local files do not hold marks them as passed, and the next open after a power
/// loss removes them: it holds every block it claimed (none skipped for its checksum), or a skipped block's flushed bytes are in neither.
/// `mut_ahead_publishes_past_skips` publishes the rest.
pub fn may_publish_pass(ahead_of_disk: bool, skipped: u64) -> (r: bool)
    ensures
        r <==> (!ahead_of_disk || skipped == 0),
{
    !ahead_of_disk || skipped == 0 || cfg!(feature = "mut_ahead_publishes_past_skips")
}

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
    if mark == 0 && !(cfg!(feature = "mut_cache_loss_cleared_refuses") && local == Local::Absent) {
        Verdict::Proceed
    } else if local == Local::Attached(mark) || is_behind_spec(mark, local) {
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
    if mark == 0 && !(cfg!(feature = "mut_cache_loss_cleared_refuses") && matches!(local, Local::Absent)) {
        Verdict::Proceed
    } else if matches!(local, Local::Attached(id) if id == mark) || is_behind(mark, local) {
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

/// When the drain's clear of the writer mark may run (bug 29). The mark says "a writer has acknowledged writes that may be unpublished". A drain
/// that leaves the export attached (`POST /drain`, a resize's drain, `drain_all`) leaves it writable, so a write acked after it is covered by no head
/// write: the mark must stand. The clear is allowed only by the teardown that has quiesced the export (`quiesced`: the handler is closed, nothing can
/// write) and then drained it clean: nothing dirty or syncing (`drained`), the manifest not ahead of the store (`manifest_ahead`), the drain not
/// skipped (a purge discards), the writer not superseded (`fenced_out`: the mark is the new owner's), and nothing still owed (`remaining`).
pub open spec fn may_clear_mark_spec(quiesced: bool, remaining: u64, skip_drain: bool, fenced_out: bool, drained: bool, manifest_ahead: bool) -> bool {
    // `mut_drain_alone_clears_mark`: a drain alone clears, whether or not the export is quiesced.
    (quiesced || cfg!(feature = "mut_drain_alone_clears_mark")) && remaining == 0 && !skip_drain && !fenced_out && drained && !manifest_ahead
}

pub fn may_clear_mark(quiesced: bool, remaining: u64, skip_drain: bool, fenced_out: bool, drained: bool, manifest_ahead: bool) -> (b: bool)
    ensures
        b == may_clear_mark_spec(quiesced, remaining, skip_drain, fenced_out, drained, manifest_ahead),
{
    (quiesced || cfg!(feature = "mut_drain_alone_clears_mark")) && remaining == 0 && !skip_drain && !fenced_out && drained && !manifest_ahead
}

/// Safety: no clear while the export can still write, however clean the drain was.
pub proof fn thm_a_drain_of_a_writable_export_never_clears(remaining: u64, skip_drain: bool, fenced_out: bool, drained: bool, manifest_ahead: bool)
    ensures
        !may_clear_mark_spec(false, remaining, skip_drain, fenced_out, drained, manifest_ahead),
{
}

/// Liveness (completeness of the validator): a quiesced export whose drain ended clean, not superseded and not purged, may clear, so the detach's clear
/// is never withheld for a reason this function does not name; with `lemma_a_cleared_mark_lets_a_fresh_attach_proceed` the next fresh attach proceeds.
pub proof fn lemma_a_quiesced_clean_drain_may_clear()
    ensures
        may_clear_mark_spec(true, 0, false, false, true, false),
{
}

/// When a failed create's unwind may clear the writer mark its attempt set (`Router::cleanup_failed_create`). The unwind has no drain and no manifest to stay
/// consistent with, so it clears only when nothing can be lost by it: the export is quiesced (its device is gone, nothing can write), the cache owes the store
/// nothing (`drained`: no dirty or syncing block), the manifest is not ahead of the store (`manifest_ahead`: an unpublished pack is covered only by the mark),
/// and the writer is not superseded (`fenced_out`: the mark is the new owner's).
pub open spec fn may_clear_failed_create_spec(quiesced: bool, drained: bool, fenced_out: bool, manifest_ahead: bool) -> bool {
    // `mut_failed_create_clears_ahead`: the unwind clears a mark the store's manifest does not yet cover.
    quiesced && drained && !fenced_out && (!manifest_ahead || cfg!(feature = "mut_failed_create_clears_ahead"))
}

pub fn may_clear_failed_create(quiesced: bool, drained: bool, fenced_out: bool, manifest_ahead: bool) -> (b: bool)
    ensures
        b == may_clear_failed_create_spec(quiesced, drained, fenced_out, manifest_ahead),
{
    quiesced && drained && !fenced_out && (!manifest_ahead || cfg!(feature = "mut_failed_create_clears_ahead"))
}

/// Safety: a failed create's unwind never clears while the cache owes the store a block, the manifest is ahead of the store, or the export can still write.
pub proof fn thm_a_failed_create_never_clears_an_unpublished_mark(quiesced: bool, drained: bool, fenced_out: bool, manifest_ahead: bool)
    ensures
        may_clear_failed_create_spec(quiesced, drained, fenced_out, manifest_ahead) ==> quiesced && drained && !fenced_out && !manifest_ahead,
{
}

/// Liveness (completeness of the validator): a quiesced, drained, unsuperseded unwind whose manifest the store holds may clear, so a retry of the create meets no mark
/// its emptied directory does not own (bug 22).
pub proof fn lemma_a_quiesced_clean_failed_create_may_clear()
    ensures
        may_clear_failed_create_spec(true, true, false, false),
{
}

/// Whether a failed create's unwind may remove the directory's local files: the files are the only proof that the head's writer mark is this directory's
/// own (`local`, the id in `{name}.attach`), so they go only when the head is KNOWN not to carry it. `head` is a head read AFTER the teardown (`None`:
/// the store did not answer, or no head is there, which a wrong bucket reads the same), `local` what the directory holds (`None`: it could not be read),
/// `inc` the incarnation the export was opened at. A directory with no id (`Absent`) proves no mark. Nothing else is asked: not what a clear answered,
/// nor whether this writer holds a head handle or is fenced, since a seize that landed and was never installed holds the mark under any of those.
///
/// The cache must also owe the store nothing (`drained`, `export_lifecycle::unwind_removes_local_files`), and a writer that is not superseded
/// (`fenced_out`) keeps a manifest ahead of the store (`manifest_ahead`).
pub open spec fn mark_not_ours_spec(head: Option<Head>, inc: u128, local: Option<Local>) -> bool {
    match local {
        None => false,
        Some(Local::Absent) => true,
        Some(Local::Attached(id)) => match head {
            // `mut_unwind_removes_unread`: a head that was not read is taken to hold no mark of ours.
            None => cfg!(feature = "mut_unwind_removes_unread"),
            // `mut_unwind_removes_own_mark`: the files go whatever the head's mark is.
            Some(h) => h.mark != id || h.inc != inc || cfg!(feature = "mut_unwind_removes_own_mark"),
        },
    }
}

pub open spec fn may_remove_failed_create_spec(drained: bool, fenced_out: bool, manifest_ahead: bool, head: Option<Head>, inc: u128, local: Option<Local>) -> bool {
    drained && (fenced_out || !manifest_ahead) && mark_not_ours_spec(head, inc, local)
}

pub fn may_remove_failed_create(drained: bool, fenced_out: bool, manifest_ahead: bool, head: Option<Head>, inc: u128, local: Option<Local>) -> (b: bool)
    ensures
        b == may_remove_failed_create_spec(drained, fenced_out, manifest_ahead, head, inc, local),
{
    let not_ours = match local {
        None => false,
        Some(Local::Absent) => true,
        Some(Local::Attached(id)) => match head {
            None => cfg!(feature = "mut_unwind_removes_unread"),
            Some(h) => h.mark != id || h.inc != inc || cfg!(feature = "mut_unwind_removes_own_mark"),
        },
    };
    drained && (fenced_out || !manifest_ahead) && not_ours
}

/// Safety: while a directory holds an id, its files go only over a head that was read and does not carry that id in that incarnation, and never
/// while a block is owed. An id that cannot be read keeps the files.
pub proof fn thm_the_proof_of_a_mark_is_never_deleted(drained: bool, fenced_out: bool, manifest_ahead: bool, head: Option<Head>, inc: u128, local: Option<Local>, id: u128)
    ensures
        may_remove_failed_create_spec(drained, fenced_out, manifest_ahead, head, inc, local) ==> drained && local is Some,
        local == Some(Local::Attached(id)) && may_remove_failed_create_spec(drained, fenced_out, manifest_ahead, head, inc, local)
            ==> head is Some && (head->Some_0.mark != id || head->Some_0.inc != inc),
{
}

/// Liveness (completeness of the validator): a drained unwind over a head that was read and holds no mark (its clear landed) or another writer's may
/// remove, so a failed create whose clear lands leaves no files.
pub proof fn lemma_a_head_without_our_mark_lets_the_files_go(h: Head, id: u128)
    requires
        h.mark != id,
    ensures
        may_remove_failed_create_spec(true, false, false, Some(h), h.inc, Some(Local::Attached(id))),
        may_remove_failed_create_spec(true, false, false, None, h.inc, Some(Local::Absent)),
{
}

/// The go-ahead to clear a head's writer mark: built only by [`clear_go`] (the detach teardown) or [`clear_go_failed_create`] (a failed create's unwind),
/// each from its own kernel decision. `WriteCache::clear_writer_mark`, the one fn that clears, takes one, so no path clears without having decided.
#[derive(Debug)]
pub struct ClearGo {
    #[allow(dead_code)] // the private field is what seals the type: only this module builds one
    sealed: (),
}

impl ClearGo {
    /// A teardown that may clear the mark has drained: everything its files hold is in the store.
    pub fn discard_go(&self) -> DiscardGo {
        DiscardGo { sealed: () }
    }
}

/// `Some` exactly when [`may_clear_mark`] allows the teardown's clear. The export is quiesced by proof: the [`WritesEnded`] of its write gate.
pub fn clear_go(_ended: &WritesEnded, remaining: u64, skip_drain: bool, fenced_out: bool, drained: bool, manifest_ahead: bool) -> (r: Option<ClearGo>)
    ensures
        r is Some <==> may_clear_mark_spec(true, remaining, skip_drain, fenced_out, drained, manifest_ahead),
{
    if may_clear_mark(true, remaining, skip_drain, fenced_out, drained, manifest_ahead) {
        Some(ClearGo { sealed: () })
    } else {
        None
    }
}

/// `Some` exactly when [`may_clear_failed_create`] allows a failed create's clear.
pub fn clear_go_failed_create(_ended: &WritesEnded, drained: bool, fenced_out: bool, manifest_ahead: bool) -> (r: Option<ClearGo>)
    ensures
        r is Some <==> may_clear_failed_create_spec(true, drained, fenced_out, manifest_ahead),
{
    if may_clear_failed_create(true, drained, fenced_out, manifest_ahead) {
        Some(ClearGo { sealed: () })
    } else {
        None
    }
}

/// The node identity a cache directory records (`.node-holder`), which a restart and a `DELETE` judge [`superseded`] by: `Some(id)` is the
/// identity to write, `None` keeps the file. A caller that names no holder never erases or replaces the recorded one.
#[allow(clippy::manual_filter)] // the match is what Verus proves
pub fn holder_to_record(kept: u128, caller: Option<u128>) -> (r: Option<u128>)
    ensures
        r is Some <==> caller is Some && caller->Some_0 != 0 && caller->Some_0 != kept,
        r is Some ==> r == caller,
{
    match caller {
        Some(id) => if id != 0 && id != kept {
            Some(id)
        } else {
            None
        },
        None => None,
    }
}

/// Whether the cache a node kept is no longer this volume's. `head` is a head that was READ: an absent one says nothing about who wrote (a wrong
/// bucket, prefix or pool reads the same), so it can supersede nothing, and the type leaves no way to ask. `inc` is the incarnation the cache was
/// opened at (`None`: a reopened directory, which records none), `local` the attach id the directory holds, `me` this node's holder identity
/// (`None`: not known yet, so the holder says nothing), `held` the composite token the directory holds.
///
/// * Another incarnation: purged and created again.
/// * The head holds this cache's own mark: nobody has attached or rolled back since this cache set it (another writer sets its own over a clear head,
///   and `attach_go` mints none for it over this one; a rollback clears it).
/// * Otherwise the head's `holder` is the last node that seized it: another node than this one has attached since, and may have written.
/// * Or its token is above the one this cache holds: a seize or a rollback this cache never saw. A rollback keeps the holder, so the token is what
///   says that this node's own cache was given up.
pub open spec fn superseded_spec(head: Head, inc: Option<u128>, local: Local, me: Option<u128>, held: u128) -> bool {
    // `mut_attach_keeps_superseded_cache`: main reads none of it. `mut_rollback_leaves_cache`: the token is not read, so a rollback is undone by the
    // node it rolled back.
    !cfg!(feature = "mut_attach_keeps_superseded_cache") && ((inc is Some && head.inc != inc->Some_0) || (verdict_spec(head.mark, local) != Verdict::Replay
        && ((me is Some && head.holder != me->Some_0) || (head.tok > held && !cfg!(feature = "mut_rollback_leaves_cache")))))
}

pub fn superseded(head: Head, inc: Option<u128>, local: Local, me: Option<u128>, held: u128) -> (b: bool)
    ensures
        b == superseded_spec(head, inc, local, me, held),
{
    if cfg!(feature = "mut_attach_keeps_superseded_cache") {
        return false;
    }
    let other_incarnation = match inc {
        Some(i) => head.inc != i,
        None => false,
    };
    let other_node = match me {
        Some(m) => head.holder != m,
        None => false,
    };
    let passed = head.tok > held && !cfg!(feature = "mut_rollback_leaves_cache");
    other_incarnation || (!matches!(attach_verdict(head.mark, local), Verdict::Replay) && (other_node || passed))
}

/// Whether another writer is recorded as the volume's, asked at a restart (which brings no token of its own) before it refuses a writer mark that
/// is not its directory's: the head's `holder` is another node, or its token is above the one the directory holds. Then the node was replaced,
/// which is `superseded`: the loss a `CacheLost` reports, and the rollback that accepts it, are the newer owner's business. With no token held and
/// the holder its own, nothing is newer: a node that lost its own cache is told so. `mut_replaced_says_cache_lost`: never asked.
pub open spec fn replaced_spec(head_holder: u128, me: Option<u128>, head_tok: u128, held: u128) -> bool {
    !cfg!(feature = "mut_replaced_says_cache_lost") && ((me is Some && head_holder != me->Some_0) || (held != 0 && head_tok > held))
}

pub fn replaced(head_holder: u128, me: Option<u128>, head_tok: u128, held: u128) -> (b: bool)
    ensures
        b == replaced_spec(head_holder, me, head_tok, held),
{
    if cfg!(feature = "mut_replaced_says_cache_lost") {
        return false;
    }
    let other_node = match me {
        Some(m) => head_holder != m,
        None => false,
    };
    other_node || (held != 0 && head_tok > held)
}

/// Liveness partner: a node that lost the whole directory of its own volume is not replaced, so it is told `cache_lost`.
pub proof fn lemma_a_node_that_lost_its_own_cache_is_not_replaced(me: u128, head_tok: u128)
    ensures
        !replaced_spec(me, Some(me), head_tok, 0),
{
}

/// Safety: whenever the head names another node than this one, a restart that does not own the mark is a replaced node's.
pub proof fn thm_a_volume_another_node_holds_is_a_replacement(head_holder: u128, me: u128, head_tok: u128, held: u128)
    requires
        head_holder != me,
    ensures
        replaced_spec(head_holder, Some(me), head_tok, held),
{
}

/// [`superseded`] where the answer does not turn on who this node is (`None`: it does). Its identity record may be damaged, and then only an
/// open that needs it is refused: a cache that holds its own mark is never superseded, and a head above the held token supersedes without it.
/// `mut_holder_always_read`: every judgement waits on the record.
pub fn superseded_whoever(head: Head, inc: Option<u128>, local: Local, held: u128) -> (r: Option<bool>)
    ensures
        r is Some ==> forall|me: Option<u128>| r->Some_0 == #[trigger] superseded_spec(head, inc, local, me, held),
        // It does not answer only where two identities disagree.
        r is None ==> exists|me: Option<u128>| superseded_spec(head, inc, local, None, held) != #[trigger] superseded_spec(head, inc, local, me, held),
{
    if cfg!(feature = "mut_holder_always_read") {
        return None;
    }
    let unknown = superseded(head, inc, local, None, held);
    // Any identity but the head's holder: the most a known identity could add.
    let other: u128 = if head.holder == 0 { 1 } else { 0 };
    let another = superseded(head, inc, local, Some(other), held);
    if unknown == another {
        Some(unknown)
    } else {
        assert(superseded_spec(head, inc, local, None, held) != superseded_spec(head, inc, local, Some(other), held));
        None
    }
}

/// Whether a purge has claimed the volume a resident writer holds: its head is `Purging`, which admits no write and is never left, so nothing the
/// writer owes can ever be published. A head that is gone says nothing here (a wrong bucket reads none too). `mut_purged_head_still_owes`: such a
/// writer keeps owing.
pub open spec fn purged_spec(life: hk::Life) -> bool {
    !cfg!(feature = "mut_purged_head_still_owes") && life == hk::Life::Purging
}

pub fn purged(life: hk::Life) -> (b: bool)
    ensures
        b == purged_spec(life),
{
    !cfg!(feature = "mut_purged_head_still_owes") && matches!(life, hk::Life::Purging)
}

/// Safety: a claimed head releases its writer.
pub proof fn thm_a_claimed_head_is_purged()
    ensures
        purged_spec(hk::Life::Purging),
{
}

/// What `purged` rests on: a claimed head refuses every write of every writer.
pub proof fn lemma_a_purged_head_admits_no_write(head: Head, inc: u128)
    requires
        purged_spec(head.life),
    ensures
        hk::gate_spec(head, inc) is Some,
{
}

/// Whether an open that read NO head may make one. `served`: this directory records that it has served an export of the name (`{name}.pool`,
/// written before the export is served and removed with its files). `recovery`: the open takes up a volume this process or an earlier one served (a
/// boot, its retry, a detach left unfinished, a resize's reopen, a handoff). `explicit_create`: the caller asked for a new volume (`intent=create`).
/// `owed`: the blocks recovery would count as unpublished in the directory, `None` when it cannot read them.
///
/// A recovery never makes a head: the volume it recovers had one, so none now is a purge (or a wrong store), and a head made from the definition it
/// kept is a blank disk under the name, which the next create would be answered by. The directory's record is not what says this: a superseded
/// open removes it.
///
/// No head is what a wrong bucket, prefix or pool reads too, so a directory that has served is left alone, except by an explicit create over one
/// that owes nothing: it holds no write that exists only here, and a create on any other node makes the same volume. The caller removes the
/// leftover files before it makes the head.
pub open spec fn may_make_head_spec(served: bool, recovery: bool, explicit_create: bool, owed: Option<u64>) -> bool {
    // `mut_absent_head_makes_blank`: any open makes one. `mut_create_ignores_what_is_owed`: an explicit create does, whatever is owed.
    // `mut_recovery_makes_head`: a recovery is judged by the directory's record alone.
    ((!recovery || cfg!(feature = "mut_recovery_makes_head")) && (!served || (explicit_create && (owed == Some(0u64)
        || cfg!(feature = "mut_create_ignores_what_is_owed"))))) || cfg!(feature = "mut_absent_head_makes_blank")
}

pub fn may_make_head(served: bool, recovery: bool, explicit_create: bool, owed: Option<u64>) -> (b: bool)
    ensures
        b == may_make_head_spec(served, recovery, explicit_create, owed),
{
    let nothing_owed = match owed {
        Some(n) => n == 0,
        None => false,
    };
    ((!recovery || cfg!(feature = "mut_recovery_makes_head")) && (!served || (explicit_create && (nothing_owed
        || cfg!(feature = "mut_create_ignores_what_is_owed"))))) || cfg!(feature = "mut_absent_head_makes_blank")
}

/// Safety: no head is made over a directory that has served by anything but an explicit create, and by no open at all while the directory owes a
/// block or cannot be read.
pub proof fn thm_no_head_is_made_over_a_directory_that_owes(recovery: bool, explicit_create: bool, owed: Option<u64>)
    ensures
        may_make_head_spec(true, recovery, explicit_create, owed) ==> explicit_create && owed == Some(0u64),
{
}

/// Safety: no recovery makes a head, whatever the directory records.
pub proof fn thm_a_recovery_makes_no_head(served: bool, explicit_create: bool, owed: Option<u64>)
    ensures
        !may_make_head_spec(served, true, explicit_create, owed),
{
}

/// Liveness (completeness of the validator): a directory that has served nothing (a new volume, or a create that crashed before its head) may, and
/// an explicit create over one that owes nothing may, whatever the node served before.
pub proof fn lemma_a_directory_that_owes_nothing_may_make_a_head(served: bool, explicit_create: bool, owed: Option<u64>)
    ensures
        may_make_head_spec(false, false, explicit_create, owed),
        may_make_head_spec(served, false, true, Some(0u64)),
{
}

/// What an explicit create does with an export of the name this node already serves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OnCreate {
    /// It is the volume the head names: the create is a repeat of the one that made it, or a collision, decided on that export.
    Answers,
    /// It is a volume that is gone: closed without a drain or a store write, and the create goes on as on a node that never had it.
    Close,
    /// No head, and writes that exist only here (or a wrong store reads the same): nothing is closed and nothing is created.
    Refuse,
}

/// `head`: the incarnation of the head at the export's pool as it is now, `None` when there is none. `resident`: the export's. `owed`: its
/// unpublished blocks. Another incarnation's head means the export's writes can never be published (`superseded`); no head is judged as for a
/// directory left behind ([`may_make_head`]).
pub open spec fn resident_on_create_spec(head: Option<u128>, resident: u128, owed: u64) -> OnCreate {
    // `mut_resident_answers_any_create`: the export answers, whatever the head says.
    if head == Some(resident) || cfg!(feature = "mut_resident_answers_any_create") {
        OnCreate::Answers
    } else if head is Some || may_make_head_spec(true, false, true, Some(owed)) {
        OnCreate::Close
    } else {
        OnCreate::Refuse
    }
}

pub fn resident_on_create(head: Option<u128>, resident: u128, owed: u64) -> (r: OnCreate)
    ensures
        r == resident_on_create_spec(head, resident, owed),
{
    if cfg!(feature = "mut_resident_answers_any_create") {
        return OnCreate::Answers;
    }
    match head {
        Some(h) if h == resident => OnCreate::Answers,
        Some(_) => OnCreate::Close,
        None => if may_make_head(true, false, true, Some(owed)) {
            OnCreate::Close
        } else {
            OnCreate::Refuse
        },
    }
}

/// Safety: a create is answered only by an export of the incarnation the head names.
pub proof fn thm_only_the_heads_incarnation_answers_a_create(head: Option<u128>, resident: u128, owed: u64)
    ensures
        resident_on_create_spec(head, resident, owed) == OnCreate::Answers ==> head == Some(resident),
{
}

/// Liveness (completeness): the head's own export answers, and a gone volume's export that owes nothing is closed.
pub proof fn lemma_a_create_is_answered_or_the_gone_export_closed(resident: u128, owed: u64)
    ensures
        resident_on_create_spec(Some(resident), resident, owed) == OnCreate::Answers,
        resident_on_create_spec(None, resident, 0) == OnCreate::Close,
{
}

/// Whether a head read for a seize still carries the volume the writer's map was read from (`basis`): the same incarnation, no commit, no other
/// holder, and no token raised. A read made after a lost CAS is judged by this, so no seize is conditioned on a head the map is older than.
pub open spec fn map_still_current_spec(basis: Head, head: Head) -> bool {
    // `mut_reread_not_judged`: the re-read is seized over whatever was written since.
    cfg!(feature = "mut_reread_not_judged") || (head.inc == basis.inc && head.published == basis.published && head.holder == basis.holder
        && head.tok == basis.tok)
}

pub fn map_still_current(basis: &Head, head: &Head) -> (b: bool)
    ensures
        b == map_still_current_spec(*basis, *head),
{
    cfg!(feature = "mut_reread_not_judged") || (head.inc == basis.inc && head.published == basis.published && head.holder == basis.holder
        && head.tok == basis.tok)
}

/// Safety: a commit, another node's seize and a rollback each leave a map read before them not current.
pub proof fn thm_a_write_under_the_map_is_seen(basis: Head, o: OwnedEvent, f: FreshEvent)
    ensures
        o is Commit && hk::step_owned_spec(basis, o) is Ok ==> !map_still_current_spec(basis, hk::made_o(basis, o)),
        f is Seize && f->Seize_holder != basis.holder && hk::step_fresh_spec(basis, f) is Ok ==> !map_still_current_spec(basis, hk::made_f(basis, f)),
        f is Rollback && hk::step_fresh_spec(basis, f) is Ok ==> !map_still_current_spec(basis, hk::made_f(basis, f)),
{
    if o is Commit && hk::step_owned_spec(basis, o) is Ok {
        hk::thm_head_counters_monotone(basis, o);
    }
    if hk::step_fresh_spec(basis, f) is Ok {
        hk::thm_the_holder_is_the_last_seizers(basis, f);
        hk::thm_an_admitted_write_keeps_the_incarnation_and_moves_the_token_by_its_event(basis, f);
    }
}

/// Liveness (completeness of the validator): a head nobody wrote is current.
pub proof fn lemma_an_unwritten_head_is_current(h: Head)
    ensures
        map_still_current_spec(h, h),
{
}

/// A cache whose own mark stands in the head of its incarnation is never superseded: it holds the writes the mark stands for.
pub proof fn thm_a_cache_that_holds_its_own_mark_is_never_superseded(h: Head, id: u128, me: Option<u128>, held: u128)
    requires
        id != 0,
        h.mark == id,
    ensures
        !superseded_spec(h, Some(h.inc), Local::Attached(id), me, held),
{
}

/// Safety: another node's admitted seize, carrying its own mark (or a clear head's none), supersedes this node's cache. A directory's id is its own
/// random draw and every id is odd ([`attach_id`]), so another's mark is neither this id nor its behind mark.
pub proof fn lemma_another_nodes_attach_supersedes_the_cache(pred: Head, tok: u128, holder: u128, class: hk::Class, mark: u128, id: u128, me: u128, held: u128)
    requires
        hk::step_fresh_spec(pred, FreshEvent::Seize { inc: pred.inc, tok, holder, class, mark }) is Ok,
        holder != me,
        id % 2 == 1,
        id > 1,
        mark != id,
        mark % 2 == 1 || mark == 0,
        mark != 0 || (pred.mark != id && pred.mark != hk::behind_mark_spec(id)),
    ensures
        superseded_spec(hk::made_f(pred, FreshEvent::Seize { inc: pred.inc, tok, holder, class, mark }), Some(pred.inc), Local::Attached(id), Some(me), held),
{
    let ev = FreshEvent::Seize { inc: pred.inc, tok, holder, class, mark };
    hk::thm_an_admitted_write_keeps_the_incarnation_and_moves_the_token_by_its_event(pred, ev);
    hk::thm_a_seize_sets_its_mark(pred, ev);
    hk::thm_the_holder_is_the_last_seizers(pred, ev);
}

/// Safety: an admitted rollback supersedes every cache attached before it, on its own node too: it clears the mark and raises the token above every
/// token a cache held the head at (`held <= pred.tok`), whether or not the node knows its own identity.
pub proof fn thm_a_rollback_supersedes_every_cache_attached_before_it(pred: Head, id: u128, me: Option<u128>, held: u128)
    requires
        hk::step_fresh_spec(pred, FreshEvent::Rollback { inc: pred.inc, mark: pred.mark, since: pred.mark_since }) is Ok,
        id != 0,
        held <= pred.tok,
    ensures
        superseded_spec(hk::made_f(pred, FreshEvent::Rollback { inc: pred.inc, mark: pred.mark, since: pred.mark_since }), Some(pred.inc), Local::Attached(id), me, held),
{
    let ev = FreshEvent::Rollback { inc: pred.inc, mark: pred.mark, since: pred.mark_since };
    hk::thm_an_admitted_write_keeps_the_incarnation_and_moves_the_token_by_its_event(pred, ev);
    hk::thm_a_rollback_clears_the_mark_and_is_counted(pred, ev);
}

/// A write that cannot hand the head back to the node `me` whose directory holds `id`: any write but a seize as `me` or one carrying `id` (or its
/// behind mark).
pub open spec fn not_taken_back(ev: TEv, me: u128, id: u128) -> bool {
    match ev {
        TEv::Fresh(FreshEvent::Seize { holder, mark, .. }) => holder != me && mark != id && mark != hk::behind_mark_spec(id),
        _ => true,
    }
}

/// Safety: once superseded, a cache stays superseded through every write of every writer, until its own node seizes again (which the attach only
/// does after it has closed the cache). So a drain's clear, a rollback or a resize after the other node's attach never makes the old cache good.
pub proof fn lemma_a_superseded_cache_stays_superseded(h: Head, evs: Seq<TEv>, id: u128, me: u128, held: u128)
    requires
        id % 2 == 1,
        id > 1,
        superseded_spec(h, None, Local::Attached(id), Some(me), held),
        forall|j: int| 0 <= j < evs.len() ==> not_taken_back(#[trigger] evs[j], me, id),
    ensures
        superseded_spec(run(h, evs), None, Local::Attached(id), Some(me), held),
    decreases evs.len(),
{
    if evs.len() > 0 {
        assert(not_taken_back(evs[0], me, id));
        let next = step_or_stay(h, evs[0]);
        assert(superseded_spec(next, None, Local::Attached(id), Some(me), held)) by {
            match evs[0] {
                TEv::Fresh(f) => {
                    if hk::step_fresh_spec(h, f) is Ok {
                        hk::thm_the_holder_is_the_last_seizers(h, f);
                        hk::thm_a_mark_rises_only_at_a_seize(h, f);
                        hk::thm_head_counters_monotone_fresh(h, f);
                        if f is Seize {
                            hk::thm_a_seize_sets_its_mark(h, f);
                        }
                    }
                },
                TEv::Owned(o) => {
                    if hk::step_owned_spec(h, o) is Ok {
                        hk::thm_an_owner_write_keeps_the_holder(h, o);
                        hk::thm_an_owner_write_keeps_the_mark(h, o);
                        hk::thm_head_counters_monotone(h, o);
                    }
                },
            }
        }
        let rest = evs.skip(1);
        assert forall|j: int| 0 <= j < rest.len() implies not_taken_back(#[trigger] rest[j], me, id) by {
            assert(rest[j] == evs[j + 1]);
        }
        lemma_a_superseded_cache_stays_superseded(next, rest, id, me, held);
    }
}

/// A write that is not another node's seize.
pub open spec fn not_another_nodes_seize(ev: TEv, me: u128) -> bool {
    match ev {
        TEv::Fresh(FreshEvent::Seize { holder, .. }) => holder == me,
        _ => true,
    }
}

/// Liveness (completeness of the validator): a head this node holds, after any writes that leave this writer standing (no rollback, no claim, no
/// token above the one it holds) with no other node's seize among them (its own re-attaches, a drain's clear, resizes and commits), never
/// supersedes this node's cache, whatever it holds.
pub proof fn lemma_the_same_node_is_never_superseded(h: Head, evs: Seq<TEv>, local: Local, me: u128, held: u128)
    requires
        h.holder == me,
        h.tok <= held,
        forall|j: int| 0 <= j < evs.len() ==> not_another_nodes_seize(#[trigger] evs[j], me) && leaves_the_writer_standing(evs[j], held),
    ensures
        !superseded_spec(run(h, evs), Some(h.inc), local, Some(me), held),
    decreases evs.len(),
{
    if evs.len() > 0 {
        assert(not_another_nodes_seize(evs[0], me) && leaves_the_writer_standing(evs[0], held));
        let next = step_or_stay(h, evs[0]);
        assert(next.holder == me && next.inc == h.inc && next.tok <= held) by {
            match evs[0] {
                TEv::Fresh(f) => {
                    if hk::step_fresh_spec(h, f) is Ok {
                        hk::thm_an_admitted_write_keeps_the_incarnation_and_moves_the_token_by_its_event(h, f);
                        hk::thm_the_holder_is_the_last_seizers(h, f);
                    }
                },
                TEv::Owned(o) => {
                    if hk::step_owned_spec(h, o) is Ok {
                        hk::thm_an_admitted_owner_write_keeps_the_incarnation_and_sets_its_token(h, o);
                        hk::thm_an_owner_write_keeps_the_holder(h, o);
                        hk::thm_step_keeps_unowned_fields(h, o);
                    }
                },
            }
        }
        let rest = evs.skip(1);
        assert forall|j: int| 0 <= j < rest.len() implies not_another_nodes_seize(#[trigger] rest[j], me) && leaves_the_writer_standing(rest[j], held) by {
            assert(rest[j] == evs[j + 1]);
        }
        lemma_the_same_node_is_never_superseded(next, rest, local, me, held);
    }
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

impl AttachGo {
    /// The go-ahead of an attach whose directory was emptied of everything the store had passed, over the head's `mark`: a behind mark becomes the
    /// directory's plain id again (`renewed_mark_spec`). Every other go-ahead is unchanged.
    pub fn renewed(self, mark: u128, local: Local) -> (r: AttachGo)
        ensures
            r.mark_of() == renewed_mark_spec(self.mark_of(), mark, local),
    {
        match local {
            Local::Attached(id) if is_behind(mark, local) && !cfg!(feature = "mut_renewed_dir_stays_behind") => AttachGo { mark: id },
            _ => self,
        }
    }
}

/// `Some` exactly when the verdict over the OBSERVED facts lets the attach seize (`Proceed` or `Replay`), carrying `mark_to_set`: the only way to an
/// [`AttachGo`] in production. It takes the head's mark and what the cache directory holds, never a [`Verdict`], so a caller cannot hand in a verdict
/// it chose: the decision ([`attach_verdict`]) is made here, over the read head and this cache's own id. A `CacheLost` verdict mints none.
pub fn attach_go(mark: u128, local: Local, id: u128) -> (r: Option<AttachGo>)
    ensures
        r is Some <==> verdict_spec(mark, local) != Verdict::CacheLost,
        r is Some ==> r->Some_0.mark_of() == mark_to_set_spec(verdict_spec(mark, local), id),
{
    let v = attach_verdict(mark, local);
    match v {
        Verdict::CacheLost => None,
        _ => Some(AttachGo { mark: mark_to_set(v, id) }),
    }
}

/// A test fixture's go-ahead: it keeps the head's mark (`mark_of() == 0`, what a `Replay` carries) and decides nothing. Compiled only with the
/// `test-utils` feature (never default, never on a non-dev dependency: `TESTUTILS-PROD`), so no production build can mint a go-ahead by literal.
#[cfg(feature = "test-utils")]
pub fn attach_go_keeping_the_mark() -> (r: AttachGo)
    ensures
        r.mark_of() == 0,
{
    AttachGo { mark: 0 }
}

/// The rule: a cache never proceeds over an undrained mark, whatever it holds, and in particular an absent one (a lost or fresh directory) never does.
pub proof fn thm_an_empty_cache_never_proceeds_over_a_mark(mark: u128, local: Local)
    ensures
        verdict_spec(mark, local) == Verdict::Proceed ==> mark == 0,
        mark != 0 && local == Local::Absent ==> verdict_spec(mark, local) == Verdict::CacheLost,
{
}

/// A cache replays only the writes of its own attach: `Replay` exactly when the mark is the id the directory persisted, or that id's behind mark.
pub proof fn thm_a_cache_replays_only_its_own_mark(mark: u128, local: Local)
    ensures
        verdict_spec(mark, local) == Verdict::Replay <==> (mark != 0 && (local == Local::Attached(mark) || is_behind_spec(mark, local))),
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
pub open spec fn mark_rank(h: Head) -> nat {
    if h.mark == 0 { 0nat } else { 1nat }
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
        TEv::Fresh(FreshEvent::Restamp { .. }) => true,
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

/// [`drain_delivered`] and, past the clear, a sequence with no write that sets a mark: the premise of the end-state corollary below, which asks the head the
/// WHOLE sequence ends on. The liveness partner is the bounded lemma on [`drain_delivered`] alone.
pub open spec fn drain_delivered_and_quiet(h: Head, evs: Seq<TEv>, held: u128) -> bool
    decreases evs.len(),
{
    evs.len() > 0 && if evs[0] == TEv::Fresh(FreshEvent::Clear { inc: h.inc, held }) {
        forall|j: int| 0 < j < evs.len() ==> !sets_a_mark(#[trigger] evs[j])
    } else {
        leaves_the_writer_standing(evs[0], held) && drain_delivered_and_quiet(step_or_stay(h, evs[0]), evs.skip(1), held)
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

/// END-STATE COROLLARY, not the liveness lemma (that is [`lemma_a_delivered_drain_clears_the_mark_in_rank_steps`], rank [`drain_rank`], bound `k`): under
/// [`drain_delivered_and_quiet`] (DRAIN-DELIVERED, and no write after the clear sets a mark) the head the WHOLE sequence ends on holds no mark.
/// WHY NO STRICTLY FALLING STATE RANK: `mark_rank(head)` is `1` while a mark stands and `0` otherwise, and a write BEFORE the clear can RAISE it (a
/// foreign attach `Seize`s with `mark != 0`, [`sets_a_mark`]; DRAIN-DELIVERED allows it, it asks only that the clear arrive and no write supersede the
/// writer). So `mark_rank` is not monotone per step before the clear, and the induction here is not on it. The measure that carries it is the remaining
/// sequence, `decreases evs.len()`, well-founded because a `Seq` is always finite (each step drops one event); the axiom's part is not termination but that the clear IS in the sequence, so the induction reaches the clear's case: each pre-clear step consumes one event (and
/// leaves the writer standing, `lemma_a_standing_writer_survives_a_write`), the clear lowers `mark_rank` to `0`
/// (`lemma_a_standing_writers_clear_lowers_the_rank`, derived from the kernel's own `Clear`), and past it the rank is held at `0` by
/// `lemma_no_marking_write_keeps_the_rank_at_zero` (`decreases evs.len()` again). Read as a lexicographic pair (phase: before / at-or-after the clear,
/// then `mark_rank`), the first component falls only AT the clear: no per-step state rank is claimed. `ver + len < 2^64` bounds the sequence (a head's
/// writes are counted).
pub proof fn lemma_a_delivered_drain_ranks_the_head_down_and_a_fresh_attach_proceeds(h: Head, evs: Seq<TEv>, held: u128, local: Local)
    requires
        standing(h, h.inc, held),
        held != hk::TOK_MAX,
        h.ver as int + evs.len() < u64::MAX as int,
        drain_delivered_and_quiet(h, evs, held),
    ensures
        mark_rank(run(h, evs)) == 0,
        h.mark != 0 ==> mark_rank(run(h, evs)) < mark_rank(h),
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

/// The write that is the drain's clear of the writer holding `held` on incarnation `inc` (`HeadHandle::clear_mark`).
pub open spec fn is_the_clear(ev: TEv, inc: u128, held: u128) -> bool {
    ev == TEv::Fresh(FreshEvent::Clear { inc, held })
}

/// FAIRNESS AXIOM DRAIN-DELIVERED, a predicate on the environment's write sequence `evs` alone (a `requires` of the lemma below, never a fact about its
/// result): the clear of the writer holding `held` on `inc` is in the sequence, and no write before it supersedes that writer
/// (`leaves_the_writer_standing`: no seize at a token above its own, no rollback, no purge claim, no commit under a higher one). The clear reaches the
/// head register because `HeadHandle::clear_mark` re-reads and retries a lost race (`Site::ManifestRebase`); the writer is not superseded because a
/// superseding write fences it and the mark is then the new owner's.
pub open spec fn drain_delivered(evs: Seq<TEv>, inc: u128, held: u128) -> bool
    decreases evs.len(),
{
    evs.len() > 0 && (is_the_clear(evs[0], inc, held) || (leaves_the_writer_standing(evs[0], held) && drain_delivered(evs.skip(1), inc, held)))
}

/// The rank of a drain: the writes the environment still has to deliver, up to and including the clear (all of them if the clear never comes).
pub open spec fn drain_rank(evs: Seq<TEv>, inc: u128, held: u128) -> nat
    decreases evs.len(),
{
    if evs.len() == 0 {
        0
    } else if is_the_clear(evs[0], inc, held) {
        1
    } else if cfg!(feature = "mut_drain_rank_flat") {
        // Mutation: a write before the clear does not count, so the bound `k` is too small for the writes the drain still needs.
        1
    } else {
        1 + drain_rank(evs.skip(1), inc, held)
    }
}

/// The head after `k` steps of the environment's sequence `evs` (a refused write changes nothing; the run ends with the sequence).
pub open spec fn run_k(h: Head, evs: Seq<TEv>, k: nat) -> Head
    decreases k,
{
    if k == 0 || evs.len() == 0 { h } else { run_k(step_or_stay(h, evs[0]), evs.skip(1), (k - 1) as nat) }
}

/// The head holds no mark at some step through `k`.
pub open spec fn mark_cleared_within(h: Head, evs: Seq<TEv>, k: nat) -> bool
    decreases k,
{
    mark_rank(h) == 0 || (k > 0 && evs.len() > 0 && mark_cleared_within(step_or_stay(h, evs[0]), evs.skip(1), (k - 1) as nat))
}

/// Every write that is not the clear lowers the drain's rank by exactly one; the clear is the last (rank `1`).
proof fn lemma_every_write_before_the_clear_lowers_the_drain_rank(evs: Seq<TEv>, inc: u128, held: u128)
    requires
        evs.len() > 0,
        !is_the_clear(evs[0], inc, held),
    ensures
        drain_rank(evs.skip(1), inc, held) + 1 == drain_rank(evs, inc, held),
{
}

/// A drain that is delivered has a rank of at least one (the clear itself), and at most the sequence's length.
proof fn lemma_a_delivered_drain_has_a_rank(evs: Seq<TEv>, inc: u128, held: u128)
    requires
        drain_delivered(evs, inc, held),
    ensures
        1 <= drain_rank(evs, inc, held) <= evs.len(),
    decreases evs.len(),
{
    if !is_the_clear(evs[0], inc, held) {
        lemma_a_delivered_drain_has_a_rank(evs.skip(1), inc, held);
    }
}

/// LIVENESS under the named axiom DRAIN-DELIVERED: from a head the writer still stands on, in `k >= drain_rank` steps of any other writers' sequence
/// (the bound `k` is the number of writes up to the clear, not a bound on how many other writers there are) the head holds no mark. Induction over `k`
/// with the template's three parts: the rank `drain_rank` falls by one at every write before the clear (`lemma_every_write_before_the_clear_lowers_the_drain_rank`),
/// every such write leaves the writer standing (`lemma_a_standing_writer_survives_a_write`), and at the clear the kernel admits `Clear` (derived,
/// `lemma_a_standing_writers_clear_lowers_the_rank`, not assumed) and the head it makes holds no mark. Nothing is assumed of the writes after the clear.
/// A `Clear` that left the mark (`mut_clear_keeps_mark`) breaks `lemma_a_standing_writers_clear_lowers_the_rank`, so this lemma goes red with it.
pub proof fn lemma_a_delivered_drain_clears_the_mark_in_rank_steps(h: Head, evs: Seq<TEv>, held: u128, k: nat)
    requires
        standing(h, h.inc, held),
        held != hk::TOK_MAX,
        h.ver as int + k < u64::MAX as int,
        drain_delivered(evs, h.inc, held),
        k >= drain_rank(evs, h.inc, held),
    ensures
        mark_cleared_within(h, evs, k),
    decreases k,
{
    lemma_a_delivered_drain_has_a_rank(evs, h.inc, held);
    let rest = evs.skip(1);
    if is_the_clear(evs[0], h.inc, held) {
        lemma_a_standing_writers_clear_lowers_the_rank(h, held);
        let next = step_or_stay(h, evs[0]);
        assert(next == hk::made_f(h, FreshEvent::Clear { inc: h.inc, held }));
        assert(mark_rank(next) == 0);
        assert(drain_rank(evs, h.inc, held) == 1);
        assert(k > 0 && evs.len() > 0);
        assert(mark_cleared_within(next, rest, (k - 1) as nat));
        reveal_with_fuel(mark_cleared_within, 2);
    } else {
        lemma_every_write_before_the_clear_lowers_the_drain_rank(evs, h.inc, held);
        lemma_a_standing_writer_survives_a_write(h, evs[0], h.inc, held);
        lemma_a_delivered_drain_clears_the_mark_in_rank_steps(step_or_stay(h, evs[0]), rest, held, (k - 1) as nat);
        assert(k > 0 && evs.len() > 0);
        reveal_with_fuel(mark_cleared_within, 2);
    }
}

/// The verdict a fresh attach gets once the clear has landed: at some step through `k` the head holds no mark, so an attach arriving then `Proceed`s
/// whatever its cache holds.
pub proof fn lemma_a_delivered_drain_lets_a_fresh_attach_proceed(h: Head, evs: Seq<TEv>, held: u128, k: nat, local: Local)
    requires
        standing(h, h.inc, held),
        held != hk::TOK_MAX,
        h.ver as int + k < u64::MAX as int,
        drain_delivered(evs, h.inc, held),
        k >= drain_rank(evs, h.inc, held),
    ensures
        exists|j: nat| j <= k && verdict_spec(#[trigger] run_k(h, evs, j).mark, local) == Verdict::Proceed,
{
    lemma_a_delivered_drain_clears_the_mark_in_rank_steps(h, evs, held, k);
    lemma_cleared_within_has_a_step(h, evs, k, local);
}

proof fn lemma_cleared_within_has_a_step(h: Head, evs: Seq<TEv>, k: nat, local: Local)
    requires
        mark_cleared_within(h, evs, k),
    ensures
        exists|j: nat| j <= k && verdict_spec(#[trigger] run_k(h, evs, j).mark, local) == Verdict::Proceed,
    decreases k,
{
    if mark_rank(h) == 0 {
        assert(run_k(h, evs, 0) == h);
        assert(verdict_spec(run_k(h, evs, 0).mark, local) == Verdict::Proceed);
    } else {
        let next = step_or_stay(h, evs[0]);
        let rest = evs.skip(1);
        lemma_cleared_within_has_a_step(next, rest, (k - 1) as nat, local);
        let j1 = choose|j: nat| j <= (k - 1) as nat && verdict_spec(#[trigger] run_k(next, rest, j).mark, local) == Verdict::Proceed;
        assert(run_k(h, evs, j1 + 1) == run_k(next, rest, j1));
        assert(verdict_spec(run_k(h, evs, (j1 + 1) as nat).mark, local) == Verdict::Proceed);
    }
}

/// Liveness: the operator's rollback of a marked head, naming the writer attach it reports, is admitted and lets a later attach proceed.
pub proof fn lemma_a_rollback_lets_a_fresh_attach_proceed(pred: Head, local: Local)
    requires
        pred.life == hk::Life::Live,
        pred.ver < u64::MAX,
        pred.mark != 0,
        pred.rollbacks < u64::MAX,
        pred.tok + 1 < hk::TOK_MAX,
    ensures
        hk::step_fresh_spec(pred, FreshEvent::Rollback { inc: pred.inc, mark: pred.mark, since: pred.mark_since }) is Ok,
        verdict_spec(hk::made_f(pred, FreshEvent::Rollback { inc: pred.inc, mark: pred.mark, since: pred.mark_since }).mark, local) == Verdict::Proceed,
{
    hk::thm_a_rollback_clears_the_mark_and_is_counted(pred, FreshEvent::Rollback { inc: pred.inc, mark: pred.mark, since: pred.mark_since });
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
