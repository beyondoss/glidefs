//! The `chunks/` collector's scan order, and why it is safe with no copy epoch (DESIGN-v5.1 s9.3, s9.5; v5.2 CT 3.5).
//!
//! A pass reads three classes of roots over time: the heads (`h/`), the snapshots (`s/`) and the manifests (`manifests/`: the bases a promote
//! lands, and the self-tags a detach publishes). It LISTs a class, then reads each listed object, one class after the other in [`scan_after`]'s
//! order. A pack moves between roots only by a copy, and a copy can evade a pass only if its destination Y was read in an EARLIER phase than its
//! source X (v5.1 s9.3): X was read after it dropped the pack, Y before the copy landed. With the order HEADS, SNAPSHOTS, MANIFESTS:
//!
//! * `head -> snapshot` (a cut): the head is read first. A head that did not name the pack when it was read never names it again (no writer
//!   publishes while a pass stands on the pack: Theorem G), and the cut landed its snapshot before the head's next commit (the head's flush lock;
//!   `cut_plan`), so the snapshot exists before the snapshot LIST. The copy epoch is not needed.
//! * `head -> manifest` (a self-tag): the head is read before the manifests; the same argument.
//! * `snapshot -> head` (a fork): the child head lands after the head LIST, so the pass does not read it, and the pass finds the pack in the
//!   source snapshot instead, if the snapshot is still there when the snapshot LIST and reads run. DEFERRED REMOVAL (v5.1 s9.4) keeps it there: a
//!   snapshot tombed after the pass began is not removed while the pass is open, and one tombed before cannot be forked from (`copy_verdict`:
//!   `tombed_spec`), so any child of it landed before the pass began and is in the head LIST.
//! * `snapshot -> manifest` (a promote): the base lands after the snapshot's recheck; the snapshot is read before the manifests.
//! * `manifest -> head` (a fork of a base): a base never drops (G9: no operator path deletes a base object a head or a snapshot still names),
//!   so it is read, naming the pack, whenever the pass reads the manifests.
//!
//! [`thm_no_named_pack_is_collected`] proves it over the events below, with no bound, one pass at a time: along every sequence of events, a
//! pass that has read every class and found the pack nowhere finds the pack named by NO root (no head, no snapshot, no base, no tag). Other
//! passes need no case of their own: a pass reads and changes nothing a pass reads.
//!
//! The model, exactly. One pack, one pass. Roots are counted, not named, by class: a root is *pending* (the pass listed it and has not read it) or
//! *unlisted* (it landed after its class was LISTed, or the class has not been LISTed yet and the LIST will take it). A pending root that names
//! the pack and is read sets `found`. A snapshot is `w` (cannot vanish while the pass runs: untombed, or tombed after the pass began) or `v`
//! (tombed before the pass began: removable at any time, and no source: `nu` counts the untombed ones, the only sources). Names only drop: no
//! writer publishes the pack into a head while a pass runs (Theorem G's marker and claim, `Pub` needs the pass not started). A copy lands its
//! destination atomically with the recheck that lets it commit (a cut under its head's flush lock; a fork's child is `Creating`, a root from its
//! PUT, and rolls back as a `Drop`). Not modelled: the claim and the markers (Theorem G), the second scan's repeat (it is this pass again), a
//! root that cannot be read (the pass is then incomplete and deletes nothing: `complete`), the time a pass takes, and any copy not in the list
//! above: a head-to-head copy and a copy from a tag are not events, because the code has none (CT 3.5; a fork of a tag's manifest was deleted
//! with the fork of a head). A new copy kind is a new event here first.
//!
//! Mutants: `mut_scan_heads_last` (the old order: snapshots, manifests, heads) is red in Verus on [`thm_no_named_pack_is_collected`], and
//! `kernels/tests/gc_scan.rs` replays the race it allows against [`scan_after`].

use crate::gc_pass::PutEnd;
use vstd::prelude::*;

verus! {

/// A class of roots the `chunks/` collector scans.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Class {
    Heads,
    Snapshots,
    Manifests,
}

/// The class a pass scans after `prev` (`None`: before any); a `None` result: the scans are done.
pub open spec fn scan_after_spec(prev: Option<Class>) -> Option<Class> {
    if cfg!(feature = "mut_scan_heads_last") {
        // The old order: a head is read last, after a cut has landed and the head has dropped the pack (the copy epoch's race).
        match prev {
            None => Some(Class::Snapshots),
            Some(Class::Snapshots) => Some(Class::Manifests),
            Some(Class::Manifests) => Some(Class::Heads),
            Some(Class::Heads) => None,
        }
    } else {
        match prev {
            None => Some(Class::Heads),
            Some(Class::Heads) => Some(Class::Snapshots),
            Some(Class::Snapshots) => Some(Class::Manifests),
            Some(Class::Manifests) => None,
        }
    }
}

pub fn scan_after(prev: Option<Class>) -> (r: Option<Class>)
    ensures
        r == scan_after_spec(prev),
{
    if cfg!(feature = "mut_scan_heads_last") {
        match prev {
            None => Some(Class::Snapshots),
            Some(Class::Snapshots) => Some(Class::Manifests),
            Some(Class::Manifests) => Some(Class::Heads),
            Some(Class::Heads) => None,
        }
    } else {
        match prev {
            None => Some(Class::Heads),
            Some(Class::Heads) => Some(Class::Snapshots),
            Some(Class::Snapshots) => Some(Class::Manifests),
            Some(Class::Manifests) => None,
        }
    }
}

/// How long a pool waits for the pools still working before the head listing it asked for starts without them (ms): a third of the collector
/// lease its claims stand under.
pub const LISTING_WAIT_MS: u64 = 5 * 60 * 1000;

/// Whether the `listing`th head listing of a run (from 1) may answer a pool that asked when `begun` had begun: only one that began after. An
/// earlier one lacks the volumes created since the pool listed its packs and claimed, which would read as purged and lose their packs. Red under
/// `mut_gc_listing_reused`.
pub open spec fn listing_answers_spec(begun: u64, listing: u64) -> bool {
    listing > begun || cfg!(feature = "mut_gc_listing_reused")
}

pub fn listing_answers(begun: u64, listing: u64) -> (r: bool)
    ensures
        r == listing_answers_spec(begun, listing),
{
    listing > begun || cfg!(feature = "mut_gc_listing_reused")
}

/// Safety: a listing answers only a pool that asked before it began. Liveness partner: the next listing to begin answers it.
pub proof fn thm_a_listing_answers_only_a_pool_that_asked_before_it(begun: u64, listing: u64)
    ensures
        listing <= begun ==> !listing_answers_spec(begun, listing),
        listing > begun ==> listing_answers_spec(begun, listing),
{
}

/// Whether a run starts another pool: the listed keys its pools hold in memory are under its budget. A pool keeps what it listed while it waits
/// for a head listing, so without a bound a run holds every pool's pack listing at once. Red under `mut_gc_pools_admitted_without_bound`.
pub open spec fn admits_spec(held: usize, budget: usize) -> bool {
    held < budget || cfg!(feature = "mut_gc_pools_admitted_without_bound")
}

pub fn admits(held: usize, budget: usize) -> (r: bool)
    ensures
        r == admits_spec(held, budget),
{
    held < budget || cfg!(feature = "mut_gc_pools_admitted_without_bound")
}

/// Bound: no pool starts at or over the budget. Liveness partner: a run that holds nothing starts one.
pub proof fn thm_a_pool_starts_only_under_the_budget(held: usize, budget: usize)
    ensures
        held >= budget ==> !admits_spec(held, budget),
        held == 0 && budget > 0 ==> admits_spec(held, budget),
{
}

/// Whether a started pool may hold more listed keys: under the budget, or as the one pool let past it (`over_is_free`: no other pool has that
/// place). So a pool larger than the budget is still collected, alone over it, and every other stops listing until room returns. Red under
/// `mut_gc_listing_grows_without_bound`.
pub open spec fn may_hold_spec(held: usize, budget: usize, is_over: bool, over_is_free: bool) -> bool {
    held < budget || is_over || over_is_free || cfg!(feature = "mut_gc_listing_grows_without_bound")
}

pub fn may_hold(held: usize, budget: usize, is_over: bool, over_is_free: bool) -> (r: bool)
    ensures
        r == may_hold_spec(held, budget, is_over, over_is_free),
{
    held < budget || is_over || over_is_free || cfg!(feature = "mut_gc_listing_grows_without_bound")
}

/// Bound: at or over the budget only the one pool in that place grows. Liveness partner: that place is taken by whoever asks while it is free,
/// so some pool can always finish.
pub proof fn thm_only_one_pool_grows_past_the_budget(held: usize, budget: usize, is_over: bool, over_is_free: bool)
    ensures
        held >= budget && !is_over && !over_is_free ==> !may_hold_spec(held, budget, is_over, over_is_free),
        over_is_free || is_over ==> may_hold_spec(held, budget, is_over, over_is_free),
{
}

/// Whether the next head listing starts: a pool waits for it, and either every pool still running does and no other is about to start
/// (`admitting`: one listing serves them all), or one has waited [`LISTING_WAIT_MS`]. Red under `mut_gc_listing_waits_for_every_pool` (a slow
/// pool holds the others' claims past their lease).
pub open spec fn listing_due_spec(live: usize, waiting: usize, waited_ms: u64, admitting: bool) -> bool {
    waiting > 0 && ((waiting >= live && !admitting) || (waited_ms >= LISTING_WAIT_MS && !cfg!(feature = "mut_gc_listing_waits_for_every_pool")))
}

pub fn listing_due(live: usize, waiting: usize, waited_ms: u64, admitting: bool) -> (r: bool)
    ensures
        r == listing_due_spec(live, waiting, waited_ms, admitting),
{
    waiting > 0 && ((waiting >= live && !admitting) || (waited_ms >= LISTING_WAIT_MS && !cfg!(feature = "mut_gc_listing_waits_for_every_pool")))
}

/// Liveness (axiom: the runtime wakes a waiting pool at its bound): a waiting pool's listing starts once every pool waits and none is about to
/// start, or at the bound.
pub proof fn lemma_a_waiting_pool_is_listed_for(live: usize, waiting: usize, waited_ms: u64, admitting: bool)
    requires
        waiting > 0,
        (waiting >= live && !admitting) || waited_ms >= LISTING_WAIT_MS,
    ensures
        listing_due_spec(live, waiting, waited_ms, admitting),
{
}

/// No listing starts that another pool, about to ask, would need again before the bound; none starts with no pool waiting.
pub proof fn thm_pools_still_working_are_waited_for(live: usize, waiting: usize, waited_ms: u64, admitting: bool)
    ensures
        waiting == 0 || ((waiting < live || admitting) && waited_ms < LISTING_WAIT_MS) ==> !listing_due_spec(live, waiting, waited_ms, admitting),
{
}

/// The world of one pack and one pass. See the module doc for what each count is.
pub struct St {
    pub started: bool,
    /// The last class the pass finished (`None`: none yet).
    pub prev: Option<Class>,
    pub lh: bool,
    pub ls: bool,
    pub lm: bool,
    /// The snapshots are read (the pass finished that class): deferred removal ends.
    pub ds: bool,
    pub found: bool,
    /// Heads naming the pack: pending (listed, unread) and unlisted.
    pub ph: nat,
    pub uh: nat,
    /// Snapshots naming the pack that cannot vanish during the pass (`w`), the untombed among them (`nu`, the only copy sources), the pending
    /// ones among `w` (`pw`); the ones tombed before the pass began (`v`) and the pending ones among them (`pv`).
    pub w: nat,
    pub nu: nat,
    pub pw: nat,
    pub v: nat,
    pub pv: nat,
    /// Bases naming the pack (never drop): pending and unlisted. Tags (self-tags) naming it: pending and unlisted; a tag drops when it is overwritten.
    pub pb: nat,
    pub ub: nat,
    pub pt: nat,
    pub ut: nat,
}

pub open spec fn init() -> St {
    St { started: false, prev: None, lh: false, ls: false, lm: false, ds: false, found: false, ph: 0, uh: 0, w: 0, nu: 0, pw: 0, v: 0, pv: 0, pb: 0, ub: 0, pt: 0, ut: 0 }
}

pub enum Ev {
    /// A writer publishes the pack into a head (Theorem G: only while no pass stands on the pack).
    Pub,
    /// A head stops naming the pack: a flush rewrote it, a purge, a rolled-back `Creating` child. `pending`: the one the pass listed.
    DropHead { pending: bool },
    /// A cut lands a snapshot naming the pack from a head that names it, under that head's flush lock.
    Cut,
    /// A fork lands a child head from an untombed snapshot (its recheck found the source).
    ForkSnap,
    /// A promote lands a base from an untombed snapshot.
    Promote,
    /// A fork of a base lands a child head.
    ForkBase,
    /// A self-tag lands (a copy of a head that names the pack, under its flush lock).
    SelfTag,
    /// A tag is overwritten or deleted.
    DropTag { pending: bool },
    /// A snapshot is tombed.
    Tomb,
    /// A tombed snapshot's object is removed: one tombed before the pass began (`v`) any time, one tombed after (`w`) only once the pass has read
    /// the snapshots (deferred removal).
    RemoveV { pending: bool },
    RemoveW,
    Start,
    List(Class),
    /// The pass reads one pending root that names the pack: `found`.
    ReadHead,
    ReadSnap { vanishable: bool },
    ReadBase,
    ReadTag,
    /// The pass has read every object it listed in the class: the class is done.
    Finish(Class),
}

pub open spec fn listed(s: St, c: Class) -> bool {
    match c {
        Class::Heads => s.lh,
        Class::Snapshots => s.ls,
        Class::Manifests => s.lm,
    }
}

pub open spec fn pending(s: St, c: Class) -> nat {
    match c {
        Class::Heads => s.ph,
        Class::Snapshots => s.pw + s.pv,
        Class::Manifests => s.pb + s.pt,
    }
}

/// The class the pass is on: the one after the last it finished.
pub open spec fn cur(s: St) -> Option<Class> {
    scan_after_spec(s.prev)
}

pub open spec fn step(s: St, e: Ev) -> St {
    match e {
        Ev::Pub => if !s.started { St { uh: s.uh + 1, ..s } } else { s },
        Ev::DropHead { pending } => if pending && s.ph > 0 {
            St { ph: (s.ph - 1) as nat, ..s }
        } else if !pending && s.uh > 0 {
            St { uh: (s.uh - 1) as nat, ..s }
        } else {
            s
        },
        Ev::Cut => if s.ph + s.uh > 0 { St { w: s.w + 1, nu: s.nu + 1, ..s } } else { s },
        Ev::ForkSnap => if s.nu > 0 { St { uh: s.uh + 1, ..s } } else { s },
        Ev::Promote => if s.nu > 0 { St { ub: s.ub + 1, ..s } } else { s },
        Ev::ForkBase => if s.pb + s.ub > 0 { St { uh: s.uh + 1, ..s } } else { s },
        Ev::SelfTag => if s.ph + s.uh > 0 { St { ut: s.ut + 1, ..s } } else { s },
        Ev::DropTag { pending } => if pending && s.pt > 0 {
            St { pt: (s.pt - 1) as nat, ..s }
        } else if !pending && s.ut > 0 {
            St { ut: (s.ut - 1) as nat, ..s }
        } else {
            s
        },
        Ev::Tomb => if s.nu > 0 { St { nu: (s.nu - 1) as nat, ..s } } else { s },
        Ev::RemoveV { pending } => if s.v > 0 && (pending == s.ls) && (!pending || s.pv > 0) {
            St { v: (s.v - 1) as nat, pv: if pending { (s.pv - 1) as nat } else { s.pv }, ..s }
        } else {
            s
        },
        Ev::RemoveW => if s.w > s.nu && (!s.started || s.ds) { St { w: (s.w - 1) as nat, ..s } } else { s },
        // The tombed snapshots at this instant are `v`: no source, and the pass does not rely on them.
        Ev::Start => if !s.started { St { started: true, v: (s.w - s.nu) as nat, w: s.nu, ..s } } else { s },
        Ev::List(c) => if s.started && cur(s) == Some(c) && !listed(s, c) {
            match c {
                Class::Heads => St { lh: true, ph: s.uh, uh: 0, ..s },
                Class::Snapshots => St { ls: true, pw: s.w, pv: s.v, ..s },
                Class::Manifests => St { lm: true, pb: s.ub, ub: 0, pt: s.ut, ut: 0, ..s },
            }
        } else {
            s
        },
        Ev::ReadHead => if s.lh && s.ph > 0 { St { found: true, ph: (s.ph - 1) as nat, ..s } } else { s },
        Ev::ReadSnap { vanishable } => if s.ls && vanishable && s.pv > 0 {
            St { found: true, pv: (s.pv - 1) as nat, ..s }
        } else if s.ls && !vanishable && s.pw > 0 {
            St { found: true, pw: (s.pw - 1) as nat, ..s }
        } else {
            s
        },
        Ev::ReadBase => if s.lm && s.pb > 0 { St { found: true, pb: (s.pb - 1) as nat, ..s } } else { s },
        Ev::ReadTag => if s.lm && s.pt > 0 { St { found: true, pt: (s.pt - 1) as nat, ..s } } else { s },
        Ev::Finish(c) => if s.started && cur(s) == Some(c) && listed(s, c) && pending(s, c) == 0 {
            St { prev: Some(c), ds: s.ds || c == Class::Snapshots, ..s }
        } else {
            s
        },
    }
}

/// The inductive invariant. Once the pass has found the pack nothing is claimed (`found` never goes false). Until then, by stage (the class the
/// pass last finished): every root that names the pack and that the pass will not read has, in a class read LATER, a root that names the pack,
/// cannot vanish before it is read, and that the pass will read.
pub open spec fn inv(s: St) -> bool {
    s.found || (
        s.nu <= s.w && s.pw <= s.w
        && (s.ls ==> s.v == s.pv)
        && (!s.ls ==> s.pw == 0 && s.pv == 0)
        && (!s.lh ==> s.ph == 0)
        && (!s.lm ==> s.pb == 0 && s.pt == 0)
        && (s.ds <==> (s.prev == Some(Class::Snapshots) || s.prev == Some(Class::Manifests)))
        && (!s.started ==> !s.lh && !s.ls && !s.lm && s.prev == None::<Class> && s.v == 0)
        // Stage 0: nothing finished, the heads are being read. An unlisted head has a snapshot or base that cannot vanish.
        && (s.prev == None::<Class> ==> !s.ls && !s.lm && ((s.lh && s.uh > 0) ==> (s.w > 0 || s.ub > 0)))
        // Stage 1: the heads are read and none named the pack. A head or a snapshot the snapshot LIST will miss has a witness.
        && (s.prev == Some(Class::Heads) ==> s.started && s.lh && s.ph == 0 && !s.lm
            && ((s.uh > 0 || (s.ls && s.w > s.pw)) ==> ((if s.ls { s.pw > 0 } else { s.w > 0 }) || s.ub > 0)))
        // Stage 2: the snapshots are read too. Anything that names the pack has a base.
        && (s.prev == Some(Class::Snapshots) ==> s.started && s.lh && s.ph == 0 && s.ls && s.pw == 0 && s.pv == 0 && s.v == 0
            && ((s.uh > 0 || s.w > 0 || (s.lm && (s.ub > 0 || s.ut > 0))) ==> (if s.lm { s.pb > 0 } else { s.ub > 0 })))
        // Stage 3: every class is read: nothing names the pack.
        && (s.prev == Some(Class::Manifests) ==> s.ph == 0 && s.uh == 0 && s.w == 0 && s.v == 0 && s.pw == 0 && s.pv == 0
            && s.pb == 0 && s.ub == 0 && s.pt == 0 && s.ut == 0 && s.nu == 0)
    )
}

pub proof fn lemma_init_in_inv()
    ensures
        inv(init()),
{
}

pub proof fn lemma_step_preserves_inv(s: St, e: Ev)
    requires
        inv(s),
    ensures
        inv(step(s, e)),
{
}

pub open spec fn run(s: St, evs: Seq<Ev>) -> St
    decreases evs.len(),
{
    if evs.len() == 0 {
        s
    } else {
        run(step(s, evs[0]), evs.subrange(1, evs.len() as int))
    }
}

pub proof fn lemma_run_preserves_inv(s: St, evs: Seq<Ev>)
    requires
        inv(s),
    ensures
        inv(run(s, evs)),
    decreases evs.len(),
{
    if evs.len() > 0 {
        lemma_step_preserves_inv(s, evs[0]);
        lemma_run_preserves_inv(step(s, evs[0]), evs.subrange(1, evs.len() as int));
    }
}

/// The order the proof needs: the heads, then the snapshots, then the manifests.
pub proof fn lemma_the_heads_are_read_first()
    ensures
        scan_after_spec(None) == Some(Class::Heads),
        scan_after_spec(Some(Class::Heads)) == Some(Class::Snapshots),
        scan_after_spec(Some(Class::Snapshots)) == Some(Class::Manifests),
        scan_after_spec(Some(Class::Manifests)) == None::<Class>,
{
}

/// Liveness partner of the delete's refusal on a root that names the pack: a pass over a pack nothing names, with no copy landing, reads every
/// class and finishes with `found` false, so it deletes (the scan never refuses by itself; the copy epoch's refusal is gone).
pub proof fn lemma_a_pass_over_an_unnamed_pack_completes()
    ensures
        ({
            let s = step(step(step(step(step(step(step(init(), Ev::Start), Ev::List(Class::Heads)), Ev::Finish(Class::Heads)), Ev::List(Class::Snapshots)), Ev::Finish(Class::Snapshots)), Ev::List(Class::Manifests)), Ev::Finish(Class::Manifests));
            s.prev == Some(Class::Manifests) && !s.found
        }),
{
}

/// No root names the pack.
pub open spec fn named_none(s: St) -> bool {
    s.ph == 0 && s.uh == 0 && s.w == 0 && s.v == 0 && s.pb == 0 && s.ub == 0 && s.pt == 0 && s.ut == 0
}

/// Safety, with no bound: along every sequence of events, a pass that has finished every class and read no root naming the pack finds the pack
/// named by no root. A pack a head names when the pass reads the heads (phase 1) is `found` the moment it is read and is never collected.
pub proof fn thm_no_named_pack_is_collected(evs: Seq<Ev>)
    ensures
        run(init(), evs).prev == Some(Class::Manifests) && !run(init(), evs).found ==> named_none(run(init(), evs)),
{
    lemma_init_in_inv();
    lemma_run_preserves_inv(init(), evs);
}

/// What the read-back of the pass's own record showed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadBack {
    Found,
    Gone,
    Unreadable,
}

/// The pass record (O1: the same `P/gc.pass/{collector}/{boot}/{pass}` record `gc_pass` writes, whose open set defers a snapshot's removal, s9.4). The
/// scans begin only when it is in the store: the create-only PUT applied, or its answer was lost and the read-back found it. Anything else
/// (it exists already, the store refused it, the read-back found nothing or failed) begins nothing and deletes nothing: `gc_pass::on_put_rec`.
pub open spec fn record_begins_spec(end: PutEnd, back: ReadBack) -> bool {
    end == PutEnd::Applied || (end == PutEnd::Ambiguous && back == ReadBack::Found)
}

#[allow(clippy::match_like_matches_macro)] // verus! code: the form the proof needs
pub fn record_begins(end: PutEnd, back: ReadBack) -> (r: bool)
    ensures
        r == record_begins_spec(end, back),
{
    match end {
        PutEnd::Applied => true,
        PutEnd::Ambiguous => match back {
            ReadBack::Found => true,
            _ => false,
        },
        _ => false,
    }
}

/// The recheck before any delete (`gc_pass`'s F5): a delete follows a read of the own record that found it. A record that is gone (reaped by
/// another process of this collector's id) or cannot be read keeps every pack.
pub open spec fn record_stands_spec(back: ReadBack) -> bool {
    back == ReadBack::Found
}

#[allow(clippy::match_like_matches_macro)] // verus! code: the form the proof needs
pub fn record_stands(back: ReadBack) -> (r: bool)
    ensures
        r == record_stands_spec(back),
{
    match back {
        ReadBack::Found => true,
        _ => false,
    }
}

/// Liveness partner of both refusals: a record whose PUT applied begins the pass, and one the recheck found lets it delete.
pub proof fn lemma_a_standing_record_lets_the_pass_run()
    ensures
        record_begins_spec(PutEnd::Applied, ReadBack::Gone),
        record_begins_spec(PutEnd::Ambiguous, ReadBack::Found),
        record_stands_spec(ReadBack::Found),
{
}

} // verus!
