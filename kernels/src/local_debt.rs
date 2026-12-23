//! What this node still owes for a volume, after whatever happened to the process that held it: unpublished blocks, or a writer mark on the head.
//! One function answers, proven with Verus and called verbatim by the router's detach, boot, rollback and attach. It reads the cache directory and
//! the head, never memory, so the next process answers as this one did.
//!
//! The inputs of [`debt`], and what each is read from:
//! * `blocks`: the blocks whose only copy may be in the directory (`WriteCache::owed_blocks`: `{name}.meta`, `.wal`, `.flushing`). `None`: they
//!   could not be read.
//! * `local`: the attach id the directory holds (`{name}.attach`, persisted before the seize that sets it as the head's mark and removed by the
//!   teardown only once a clear of the mark is acknowledged). `None`: it could not be read.
//! * `head`: the volume's head at the pool the directory records (`{name}.pool`). [`HeadSeen::NotRead`] where [`needs_head`] is false or the read
//!   failed, [`HeadSeen::Absent`] where there is none.
//! * `inc` (`{name}.pool`), `me` (`.node-holder`), `held` (`{name}.token`): what `cache_loss::superseded` takes.
//!
//! The answers are four: [`Debt::Nothing`], [`Debt::Superseded`] (another writer or incarnation took the volume: nothing here can ever be
//! published), [`Debt::Owed`], and [`Debt::Unknown`] ("I cannot tell"), which is never taken for Nothing.
//!
//! * [`step`]: what a detach and a boot do with each. [`open_step`]: what an attach does with a directory of its name that records another pool.
//!   [`may_rollback`]: whether a cache loss may be accepted on this node.
//! * Safety: [`thm_done_only_when_nothing_is_owed`], [`thm_what_cannot_be_told_is_never_done`], [`thm_a_directory_that_owes_is_never_opened_as_another_volume`],
//!   [`thm_a_node_that_owes_takes_no_rollback`].
//! * Liveness: [`lemma_a_readable_directory_is_never_refused`] (a validator's completeness: what can be read is finished, dropped or taken up),
//!   [`thm_a_take_up_has_work_left_and_its_teardown_ends_it`] (the ranking `blocks + the id on disk` is positive while a detach is owed and zero
//!   once the teardown published and cleared, under the fairness axiom FA-store-answers: the store eventually takes the teardown's PUTs), and
//!   [`lemma_nothing_owed_reads_no_head`] (it costs no store request).
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` red, and `kernels/tests/local_debt.rs` red): `mut_debt_forgets_disk` (what the node no
//! longer holds in memory owes nothing), `mut_debt_ignores_mark` (a standing mark with no block owes nothing), `mut_debt_unknown_is_nothing`,
//! `mut_debt_never_taken_up` (liveness: an owed detach is refused), `mut_dir_opens_as_any_volume`, `mut_rollback_over_owed`, `mut_id_gone_unacked`, `mut_id_gone_unsent`.

use vstd::prelude::*;

#[cfg_attr(not(verus_only), allow(unused_imports))] // used inside `verus!` only: a build without Verus strips the proofs that name them
use crate::cache_loss::{Local, Verdict, attach_verdict, superseded};
#[cfg(verus_only)]
use crate::cache_loss::{superseded_spec, verdict_spec};
use crate::head_kernel::Head;

verus! {

/// What was read of the volume's head.
#[derive(Debug, Clone, Copy)]
pub enum HeadSeen {
    NotRead,
    Absent,
    Read(Head),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Debt {
    Nothing,
    Superseded,
    Owed,
    Unknown,
}

/// What a detach or a boot does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    /// Nothing is owed: a detach reports, and the id left on disk goes.
    Done,
    /// Superseded: the local files go, counted.
    Discard,
    /// Open the volume and let the teardown publish and clear.
    TakeUp,
    /// It cannot be told: a visible failure, retried.
    Refuse,
}

/// What an attach does with the directory of its name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Open {
    /// It records this volume's pool.
    AsItIs,
    /// Another volume's, owing nothing: removed, then opened as on a node that never had one.
    Afresh,
    /// Another volume's, and it owes, or that cannot be told.
    Refuse,
}

/// Whether the head has to be read at all: not for a directory with no unpublished block and no id, so no mark of its own.
pub open spec fn needs_head_spec(blocks: Option<u64>, local: Option<Local>) -> bool {
    !(blocks == Some(0u64) && local == Some(Local::Absent))
}

pub fn needs_head(blocks: Option<u64>, local: Option<Local>) -> (b: bool)
    ensures
        b == needs_head_spec(blocks, local),
{
    !(matches!(blocks, Some(0)) && matches!(local, Some(Local::Absent)))
}

pub open spec fn debt_spec(blocks: Option<u64>, local: Option<Local>, head: HeadSeen, inc: Option<u128>, me: Option<u128>, held: u128) -> Debt {
    if cfg!(feature = "mut_debt_forgets_disk") {
        Debt::Nothing
    } else if !needs_head_spec(blocks, local) {
        Debt::Nothing
    } else {
        match head {
            HeadSeen::NotRead => unknown_spec(),
            HeadSeen::Absent => if blocks == Some(0u64) { Debt::Nothing } else { unknown_spec() },
            HeadSeen::Read(h) => match local {
                None => unknown_spec(),
                Some(l) => if superseded_spec(h, inc, l, me, held) {
                    Debt::Superseded
                } else {
                    match blocks {
                        None => unknown_spec(),
                        Some(n) => if n > 0 || (verdict_spec(h.mark, l) == Verdict::Replay && !cfg!(feature = "mut_debt_ignores_mark")) {
                            Debt::Owed
                        } else {
                            Debt::Nothing
                        },
                    }
                },
            },
        }
    }
}

/// `mut_debt_unknown_is_nothing`: what cannot be read is taken to owe nothing.
pub open spec fn unknown_spec() -> Debt {
    if cfg!(feature = "mut_debt_unknown_is_nothing") { Debt::Nothing } else { Debt::Unknown }
}

fn unknown() -> (d: Debt)
    ensures
        d == unknown_spec(),
{
    if cfg!(feature = "mut_debt_unknown_is_nothing") { Debt::Nothing } else { Debt::Unknown }
}

/// What this node owes for the volume whose directory holds `blocks` and `local`, over the head as `head` saw it.
pub fn debt(blocks: Option<u64>, local: Option<Local>, head: HeadSeen, inc: Option<u128>, me: Option<u128>, held: u128) -> (d: Debt)
    ensures
        d == debt_spec(blocks, local, head, inc, me, held),
{
    if cfg!(feature = "mut_debt_forgets_disk") {
        return Debt::Nothing;
    }
    if !needs_head(blocks, local) {
        return Debt::Nothing;
    }
    match head {
        HeadSeen::NotRead => unknown(),
        HeadSeen::Absent => if matches!(blocks, Some(0)) { Debt::Nothing } else { unknown() },
        HeadSeen::Read(h) => match local {
            None => unknown(),
            Some(l) => if superseded(h, inc, l, me, held) {
                Debt::Superseded
            } else {
                match blocks {
                    None => unknown(),
                    Some(n) => if n > 0 || (matches!(attach_verdict(h.mark, l), Verdict::Replay) && !cfg!(feature = "mut_debt_ignores_mark")) {
                        Debt::Owed
                    } else {
                        Debt::Nothing
                    },
                }
            },
        },
    }
}

pub open spec fn step_spec(d: Debt) -> Step {
    match d {
        Debt::Nothing => Step::Done,
        Debt::Superseded => Step::Discard,
        Debt::Owed => if cfg!(feature = "mut_debt_never_taken_up") { Step::Refuse } else { Step::TakeUp },
        Debt::Unknown => Step::Refuse,
    }
}

pub fn step(d: Debt) -> (s: Step)
    ensures
        s == step_spec(d),
{
    match d {
        Debt::Nothing => Step::Done,
        Debt::Superseded => Step::Discard,
        Debt::Owed => if cfg!(feature = "mut_debt_never_taken_up") { Step::Refuse } else { Step::TakeUp },
        Debt::Unknown => Step::Refuse,
    }
}

/// The go-ahead to remove a directory's attach id: built only by [`id_done`] and [`id_cleared`].
#[derive(Debug)]
pub struct IdGone {
    #[allow(dead_code)] // the private field is what seals the type: only this module builds one
    sealed: (),
}

/// What became of the teardown's clear of the writer mark.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClearAnswer {
    /// The clear landed, or the head was seen to hold no mark.
    Acked,
    /// It was sent and no answer says where the mark is.
    Failed,
    /// No clear reached the head: this writer holds no handle on it (its open was fenced), or a newer token refused the clear. The mark may be
    /// this directory's own: an attach that seized the head and then failed to keep its token leaves exactly that.
    Unsent,
}

/// The id of a directory found to owe nothing goes: nothing later asks the store about it.
pub fn id_done(d: Debt) -> (r: Option<IdGone>)
    ensures
        r is Some <==> step_spec(d) == Step::Done,
{
    match step(d) {
        Step::Done => Some(IdGone { sealed: () }),
        _ => None,
    }
}

pub open spec fn id_may_go_after(a: ClearAnswer) -> bool {
    a == ClearAnswer::Acked || (a == ClearAnswer::Failed && cfg!(feature = "mut_id_gone_unacked"))
        || (a == ClearAnswer::Unsent && cfg!(feature = "mut_id_gone_unsent"))
}

/// The id of a teardown goes only once its clear is acknowledged: until then the mark may still stand.
pub fn id_cleared(a: ClearAnswer) -> (r: Option<IdGone>)
    ensures
        r is Some <==> id_may_go_after(a),
{
    match a {
        ClearAnswer::Acked => Some(IdGone { sealed: () }),
        ClearAnswer::Failed => if cfg!(feature = "mut_id_gone_unacked") { Some(IdGone { sealed: () }) } else { None },
        ClearAnswer::Unsent => if cfg!(feature = "mut_id_gone_unsent") { Some(IdGone { sealed: () }) } else { None },
    }
}

/// Safety: the id is never removed on an unanswered, refused or unsent clear, so a directory keeps the id of every mark that may still stand
/// and its next attach is that mark's owner (`cache_loss::attach_verdict`: `Replay`).
pub proof fn thm_the_id_goes_only_after_an_acknowledged_clear()
    ensures
        !id_may_go_after(ClearAnswer::Failed),
        !id_may_go_after(ClearAnswer::Unsent),
{
}

/// Liveness (completeness): an acknowledged clear lets the id go.
pub proof fn lemma_an_acknowledged_clear_lets_the_id_go()
    ensures
        id_may_go_after(ClearAnswer::Acked),
{
}

/// `same_pool`: the pool the directory records is the attach's (another incarnation in one pool is `superseded`'s, at the open).
pub open spec fn open_step_spec(same_pool: bool, d: Debt) -> Open {
    if same_pool || cfg!(feature = "mut_dir_opens_as_any_volume") {
        Open::AsItIs
    } else if d == Debt::Nothing || d == Debt::Superseded {
        Open::Afresh
    } else {
        Open::Refuse
    }
}

pub fn open_step(same_pool: bool, d: Debt) -> (o: Open)
    ensures
        o == open_step_spec(same_pool, d),
{
    if same_pool || cfg!(feature = "mut_dir_opens_as_any_volume") {
        Open::AsItIs
    } else if matches!(d, Debt::Nothing | Debt::Superseded) {
        Open::Afresh
    } else {
        Open::Refuse
    }
}

/// `unopenable`: the files here cannot be opened as they are (a file that does not check, or a recovery the open refuses), so this node cannot
/// publish them and the rollback is the documented way out.
pub open spec fn may_rollback_spec(d: Debt, unopenable: bool) -> bool {
    d == Debt::Nothing || d == Debt::Superseded || unopenable || (d == Debt::Owed && cfg!(feature = "mut_rollback_over_owed"))
}

pub fn may_rollback(d: Debt, unopenable: bool) -> (b: bool)
    ensures
        b == may_rollback_spec(d, unopenable),
{
    match d {
        Debt::Nothing | Debt::Superseded => true,
        Debt::Unknown => unopenable,
        Debt::Owed => unopenable || cfg!(feature = "mut_rollback_over_owed"),
    }
}

/// Safety: a detach is done only with no unpublished block, and no mark of this directory's standing on a head (or no head to stand on).
pub proof fn thm_done_only_when_nothing_is_owed(blocks: Option<u64>, local: Option<Local>, head: HeadSeen, inc: Option<u128>, me: Option<u128>, held: u128)
    ensures
        step_spec(debt_spec(blocks, local, head, inc, me, held)) == Step::Done ==> blocks == Some(0u64) && (local == Some(Local::Absent) || match head {
            HeadSeen::NotRead => false,
            HeadSeen::Absent => true,
            HeadSeen::Read(h) => local is Some && verdict_spec(h.mark, local->Some_0) != Verdict::Replay,
        }),
{
}

/// Safety: with anything unread that the answer depends on, a detach is never done.
pub proof fn thm_what_cannot_be_told_is_never_done(blocks: Option<u64>, local: Option<Local>, inc: Option<u128>, me: Option<u128>, held: u128, h: Head)
    ensures
        needs_head_spec(blocks, local) ==> step_spec(debt_spec(blocks, local, HeadSeen::NotRead, inc, me, held)) == Step::Refuse,
        local is None ==> step_spec(debt_spec(blocks, local, HeadSeen::Read(h), inc, me, held)) == Step::Refuse,
        blocks != Some(0u64) ==> step_spec(debt_spec(blocks, local, HeadSeen::Absent, inc, me, held)) == Step::Refuse,
{
}

/// Safety: a directory that records another pool is used as it is by no attach, and removed only when it owes nothing.
pub proof fn thm_a_directory_that_owes_is_never_opened_as_another_volume(d: Debt)
    ensures
        open_step_spec(false, d) != Open::AsItIs,
        d == Debt::Owed || d == Debt::Unknown ==> open_step_spec(false, d) == Open::Refuse,
{
}

/// Safety: a node that owes the volume, and can open it, accepts no loss of it. Liveness: one that cannot open it always may.
pub proof fn thm_a_node_that_owes_takes_no_rollback(d: Debt)
    ensures
        !may_rollback_spec(Debt::Owed, false),
        !may_rollback_spec(Debt::Unknown, false),
        may_rollback_spec(d, true),
{
}

/// Liveness (the validator's completeness): a readable directory over a head that was read is never refused.
pub proof fn lemma_a_readable_directory_is_never_refused(n: u64, l: Local, h: Head, inc: Option<u128>, me: Option<u128>, held: u128)
    ensures
        step_spec(debt_spec(Some(n), Some(l), HeadSeen::Read(h), inc, me, held)) != Step::Refuse,
{
}

/// What a taken-up detach still has to do: its blocks to publish, and the id on disk to clear.
pub open spec fn rank(blocks: u64, local: Local) -> nat {
    (blocks + if local is Attached { 1int } else { 0int }) as nat
}

/// Liveness: a detach is taken up only while something is left, and once its teardown (under FA-store-answers) has published every block and
/// removed the id after the clear, any process answers Done with no store request.
pub proof fn thm_a_take_up_has_work_left_and_its_teardown_ends_it(n: u64, l: Local, h: Head, inc: Option<u128>, me: Option<u128>, held: u128)
    ensures
        step_spec(debt_spec(Some(n), Some(l), HeadSeen::Read(h), inc, me, held)) == Step::TakeUp ==> rank(n, l) > 0,
        rank(0u64, Local::Absent) == 0,
        step_spec(debt_spec(Some(0u64), Some(Local::Absent), HeadSeen::NotRead, inc, me, held)) == Step::Done,
{
}

/// A clean detach costs no store request on any later process: no head is needed to say so.
pub proof fn lemma_nothing_owed_reads_no_head(head: HeadSeen, inc: Option<u128>, me: Option<u128>, held: u128)
    ensures
        !needs_head_spec(Some(0u64), Some(Local::Absent)),
        debt_spec(Some(0u64), Some(Local::Absent), head, inc, me, held) == Debt::Nothing,
{
}

} // verus!
