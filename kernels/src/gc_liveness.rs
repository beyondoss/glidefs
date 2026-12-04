//! Theorem G: no pack is deleted while any reachable manifest, snapshot, fork or in-flight publish names it; and a pack no root names is
//! reclaimed within its grace. The decisions are kernel fns called verbatim by the collector (`cli::gc::reconcile_prefix`) and by the pack
//! upload (`ContentStore::stream_chunk_pack`) and the fork (`ExportRouter::create_export`); the model below calls their specs.
//!
//! The protocol (one pack, the objects it concerns):
//!
//! * **The slot.** `{pack}.pack.gc` is an arbitration object created only if absent (`PutMode::Create`). A writer whose upload finds the pack
//!   already stored (`AlreadyExists`, or any multipart upload) creates it `Live`; the collector creates it `Claimed` before it deletes the pack.
//!   Whoever creates it first wins: a collector that loses leaves the pack, a writer that finds `Claimed` retries its flush
//!   ([`dedup_verdict`]). A writer that created the slot (or found it `Live`) publishes safely: the collector never claims a pack whose slot
//!   exists, it clears the slot and restarts the pack's grace ([`gc_action`] `Restart`).
//! * **The grace.** A pack no root names gets a dead mark; it is ripe once the mark is older than the grace *as of the pass's start* and the
//!   mark is of the pack's current object (a re-created pack's mark is void). The axiom `publish_within_grace`: a flush's publish completes
//!   before a mark that began after its upload ripens (the `GraceElapsed` event is enabled only with no flush in flight).
//! * **The scan order.** A pass lists the packs, scans every snapshot, then every manifest ([`scan_after`]), then decides. A fork reads its
//!   source, PUTs the child manifest, and re-reads the source; it commits only if the source is still found at the version it read
//!   ([`fork_verdict`]), else rolls the child back. Snapshots first, manifests last: a child committed before the manifest scan is seen by
//!   it; a source gone before the snapshot scan was gone before the recheck, so the fork rolled back.
//! * **Fail closed.** A root that cannot be read makes the scan incomplete and the pass keeps every pack ([`gc_action`] `Hold`).
//!
//! * [`gc_action`]: the collector's verdict for one pack: `Hold`, `Keep` (named), `Mark`, `Wait`, `Restart`, `Claim`.
//! * [`dedup_verdict`], [`fork_verdict`], [`scan_after`], [`revive`], [`delete_gate`]: the other decisions.
//! * [`thm_g_no_named_pack_is_deleted`]: along every sequence of events, every pack a manifest, a snapshot, a committed fork or an in-flight
//!   publish names is in the store.
//! * [`lemma_a_quiescent_unnamed_pack_is_reclaimed`]: a pack no root names, with no writer, is deleted within three collector passes.
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red): `mut_g1_today` (a dedup hit proceeds whatever the slot says),
//! `mut_g2_today` (only a manifest revives a dead mark), `mut_g3_no_recheck` (a fork commits without re-reading its source),
//! `mut_g3_manifests_first` (the manifests are scanned before the snapshots), `mut_g4_skip_unreadable` (an unreadable root names nothing).

#[cfg(verus_only)]
use crate::pack_liveness::verdict_spec;
use crate::pack_liveness::{pack_verdict, Verdict};
use vstd::prelude::*;

verus! {

/// The arbitration object of a pack.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Slot {
    Free,
    /// A writer's upload found the pack stored (or is uploading it) and will publish a manifest naming it.
    Live,
    /// The collector decided to delete the pack.
    Claimed,
}

/// A class of roots a pass scans.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Root {
    Snapshots,
    Manifests,
}

/// The collector's verdict for one listed pack.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GcAction {
    /// A root could not be read: keep every pack, change nothing.
    Hold,
    /// A manifest or snapshot names it: clear its slot, void its dead mark.
    Keep,
    /// Named by nothing, never marked: mark it dead now.
    Mark,
    /// Named by nothing, marked, grace not elapsed.
    Wait,
    /// Named by nothing but a writer's (or an earlier pass's) slot exists: clear the slot and restart the grace from now.
    Restart,
    /// Named by nothing, ripe, slot free: create the slot `Claimed`, delete only if that create won.
    Claim,
}

/// What the collector's create of the slot returned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimOutcome {
    Won,
    Lost,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DedupVerdict {
    /// The slot is ours or `Live`: the pack stays until our manifest names it.
    Proceed,
    /// The collector claimed the pack: fail the flush; the retry finds no pack and uploads it afresh.
    Retry,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForkVerdict {
    Commit,
    /// The source changed or vanished between the fork's read and its child's PUT: delete the child, fail the fork.
    Rollback,
}

// ---- The decisions ----

/// The class a pass scans after `prev` (`None`: before any); `None` result: the scans are done, decide.
pub open spec fn scan_after_spec(prev: Option<Root>) -> Option<Root> {
    if cfg!(feature = "mut_g3_manifests_first") {
        match prev {
            None => Some(Root::Manifests),
            Some(Root::Manifests) => Some(Root::Snapshots),
            Some(Root::Snapshots) => None,
        }
    } else {
        match prev {
            None => Some(Root::Snapshots),
            Some(Root::Snapshots) => Some(Root::Manifests),
            Some(Root::Manifests) => None,
        }
    }
}

pub fn scan_after(prev: Option<Root>) -> (r: Option<Root>)
    ensures
        r == scan_after_spec(prev),
{
    if cfg!(feature = "mut_g3_manifests_first") {
        match prev {
            None => Some(Root::Manifests),
            Some(Root::Manifests) => Some(Root::Snapshots),
            Some(Root::Snapshots) => None,
        }
    } else {
        match prev {
            None => Some(Root::Snapshots),
            Some(Root::Snapshots) => Some(Root::Manifests),
            Some(Root::Manifests) => None,
        }
    }
}

/// `complete`: every root of both classes was read. `slot`: the pack's slot as the pass listed it. `marked`: a dead mark of the pack's
/// current object exists. `grace_elapsed`: that mark was older than the grace at the pass's start.
pub open spec fn action_spec(in_manifest: bool, in_snapshot: bool, complete: bool, slot: Slot, marked: bool, grace_elapsed: bool) -> GcAction {
    if !complete && !cfg!(feature = "mut_g4_skip_unreadable") {
        GcAction::Hold
    } else {
        match verdict_spec(in_manifest, in_snapshot, grace_elapsed) {
            Verdict::Keep => GcAction::Keep,
            Verdict::Wait => if slot != Slot::Free {
                GcAction::Restart
            } else if marked {
                GcAction::Wait
            } else {
                GcAction::Mark
            },
            Verdict::Reclaim => if slot != Slot::Free {
                GcAction::Restart
            } else {
                GcAction::Claim
            },
        }
    }
}

/// The collector's whole decision for a listed pack; the three booleans of [`pack_verdict`] are its inputs.
pub fn gc_action(in_manifest: bool, in_snapshot: bool, complete: bool, slot: Slot, marked: bool, grace_elapsed: bool) -> (a: GcAction)
    ensures
        a == action_spec(in_manifest, in_snapshot, complete, slot, marked, grace_elapsed),
{
    let slotted = match slot {
        Slot::Free => false,
        _ => true,
    };
    if !complete && !cfg!(feature = "mut_g4_skip_unreadable") {
        GcAction::Hold
    } else {
        match pack_verdict(in_manifest, in_snapshot, grace_elapsed) {
            Verdict::Keep => GcAction::Keep,
            Verdict::Wait => if slotted {
                GcAction::Restart
            } else if marked {
                GcAction::Wait
            } else {
                GcAction::Mark
            },
            Verdict::Reclaim => if slotted {
                GcAction::Restart
            } else {
                GcAction::Claim
            },
        }
    }
}

/// A kept pack's dead mark is void: any root (manifest or snapshot) that names it restarts its grace.
pub open spec fn revive_spec(in_manifest: bool, in_snapshot: bool, marked: bool) -> bool {
    marked && (in_manifest || (in_snapshot && !cfg!(feature = "mut_g2_today")))
}

pub fn revive(in_manifest: bool, in_snapshot: bool, marked: bool) -> (r: bool)
    ensures
        r == revive_spec(in_manifest, in_snapshot, marked),
{
    marked && (in_manifest || (in_snapshot && !cfg!(feature = "mut_g2_today")))
}

/// The pack is deleted only after the collector's create of the slot won.
pub open spec fn delete_gate_spec(a: GcAction, o: ClaimOutcome) -> bool {
    match (a, o) {
        (GcAction::Claim, ClaimOutcome::Won) => true,
        _ => false,
    }
}

pub fn delete_gate(a: GcAction, o: ClaimOutcome) -> (r: bool)
    ensures
        r == delete_gate_spec(a, o),
{
    match (a, o) {
        (GcAction::Claim, ClaimOutcome::Won) => true,
        _ => false,
    }
}

/// A writer's upload found the pack stored (or is uploading over it). `won`: its create of the slot succeeded; `observed`: the slot's
/// content when it did not.
pub open spec fn dedup_verdict_spec(won: bool, observed: Option<Slot>) -> DedupVerdict {
    if won || observed == Some(Slot::Live) || cfg!(feature = "mut_g1_today") {
        DedupVerdict::Proceed
    } else {
        DedupVerdict::Retry
    }
}

pub fn dedup_verdict(won: bool, observed: Option<Slot>) -> (v: DedupVerdict)
    ensures
        v == dedup_verdict_spec(won, observed),
{
    let live = match observed {
        Some(Slot::Live) => true,
        _ => false,
    };
    if won || live || cfg!(feature = "mut_g1_today") {
        DedupVerdict::Proceed
    } else {
        DedupVerdict::Retry
    }
}

/// After the child manifest is PUT: the source object was found, at the version the fork read.
pub open spec fn fork_verdict_spec(found: bool, same_version: bool) -> ForkVerdict {
    if (found && same_version) || cfg!(feature = "mut_g3_no_recheck") {
        ForkVerdict::Commit
    } else {
        ForkVerdict::Rollback
    }
}

pub fn fork_verdict(found: bool, same_version: bool) -> (v: ForkVerdict)
    ensures
        v == fork_verdict_spec(found, same_version),
{
    if (found && same_version) || cfg!(feature = "mut_g3_no_recheck") {
        ForkVerdict::Commit
    } else {
        ForkVerdict::Rollback
    }
}

// ---- The model: one pack, the roots that may name it, one fork, one collector, writers ----

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mark {
    Unmarked,
    Running,
    Elapsed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForkSt {
    Idle,
    /// The fork has read the source.
    Read,
    /// The child manifest is PUT, the source not yet re-read.
    Put,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Gp {
    Idle,
    /// Scanning: the class scanned last.
    Scan(Option<Root>),
    /// Decided `Claim`, the slot create not yet issued.
    Deciding,
    /// The slot is ours (`Claimed`), the pack not yet deleted.
    Claimed,
    /// The pack is deleted, the slot not yet cleared.
    Deleted,
}

pub struct PS {
    pub exists: bool,
    pub slot: Slot,
    /// The dead mark of the pack's current object.
    pub mark: Mark,
    /// A live manifest (a writer's, published) names it.
    pub mnf: bool,
    /// The fork's source object names it; `src_snap`: the source is a snapshot (else a manifest).
    pub src: bool,
    pub src_snap: bool,
    pub fork: ForkSt,
    /// A committed fork child's manifest names it.
    pub child: bool,
    /// A fresh upload (the pack did not exist) is in flight: its manifest is not yet published.
    pub pubf: bool,
    /// A dedup hit (the pack existed) is in flight.
    pub pubd: bool,
    pub gp: Gp,
    pub slot_seen: Slot,
    pub ge: bool,
    pub os: bool,
    pub om: bool,
    pub complete: bool,
    pub act: GcAction,
}

pub enum Ev {
    WFresh,
    WDedup { large: bool },
    WPublish,
    WUnname,
    SrcDrop,
    ForkRead,
    ForkPut,
    ForkRecheck,
    ChildDrop,
    GraceElapsed,
    GStart,
    GObs { readable: bool },
    GDecide,
    GClaim,
    GDelete,
    GClear,
    GCrash,
}

pub open spec fn init_state(src_snap: bool) -> PS {
    PS {
        exists: false,
        slot: Slot::Free,
        mark: Mark::Unmarked,
        mnf: false,
        src: false,
        src_snap,
        fork: ForkSt::Idle,
        child: false,
        pubf: false,
        pubd: false,
        gp: Gp::Idle,
        slot_seen: Slot::Free,
        ge: false,
        os: false,
        om: false,
        complete: true,
        act: GcAction::Hold,
    }
}

pub open spec fn step(s: PS, e: Ev) -> PS {
    match e {
        // A fresh upload: the create won, so the pack did not exist; it is a new object, its old mark void.
        Ev::WFresh => if !s.exists {
            PS { exists: true, pubf: true, mark: Mark::Unmarked, ..s }
        } else {
            s
        },
        // The upload found the pack stored (small), or is multipart (large: always): the slot protocol first.
        Ev::WDedup { large } => if s.exists || large {
            let won = s.slot == Slot::Free;
            let observed = if won { None } else { Some(s.slot) };
            if dedup_verdict_spec(won, observed) == DedupVerdict::Proceed {
                PS {
                    slot: if won { Slot::Live } else { s.slot },
                    exists: true,
                    pubd: true,
                    mark: if s.exists { s.mark } else { Mark::Unmarked },
                    ..s
                }
            } else {
                s
            }
        } else {
            s
        },
        Ev::WPublish => if (s.pubf || s.pubd) && s.exists {
            PS { mnf: true, pubf: false, pubd: false, ..s }
        } else {
            s
        },
        Ev::WUnname => PS { mnf: false, ..s },
        Ev::SrcDrop => PS { src: false, ..s },
        Ev::ForkRead => if s.src && s.fork == ForkSt::Idle {
            PS { fork: ForkSt::Read, ..s }
        } else {
            s
        },
        Ev::ForkPut => if s.fork == ForkSt::Read {
            PS { fork: ForkSt::Put, ..s }
        } else {
            s
        },
        Ev::ForkRecheck => if s.fork == ForkSt::Put {
            if fork_verdict_spec(s.src, s.src) == ForkVerdict::Commit {
                PS { child: true, fork: ForkSt::Idle, ..s }
            } else {
                PS { fork: ForkSt::Idle, ..s }
            }
        } else {
            s
        },
        Ev::ChildDrop => PS { child: false, ..s },
        // The axiom publish_within_grace: a mark ripens only with no flush in flight.
        Ev::GraceElapsed => if s.mark == Mark::Running && !s.pubf && !s.pubd {
            PS { mark: Mark::Elapsed, ..s }
        } else {
            s
        },
        Ev::GStart => if s.gp == Gp::Idle && s.exists {
            PS {
                gp: Gp::Scan(None),
                slot_seen: s.slot,
                ge: s.mark == Mark::Elapsed,
                os: false,
                om: false,
                complete: true,
                ..s
            }
        } else {
            s
        },
        Ev::GObs { readable } => match s.gp {
            Gp::Scan(prev) => match scan_after_spec(prev) {
                Some(r) => PS {
                    gp: Gp::Scan(Some(r)),
                    os: if r == Root::Snapshots { readable && s.src && s.src_snap } else { s.os },
                    om: if r == Root::Manifests {
                        readable && (s.mnf || s.child || s.fork == ForkSt::Put || (s.src && !s.src_snap))
                    } else {
                        s.om
                    },
                    complete: s.complete && readable,
                    ..s
                },
                None => s,
            },
            _ => s,
        },
        Ev::GDecide => match s.gp {
            Gp::Scan(prev) => if scan_after_spec(prev) == None::<Root> {
                let a = action_spec(s.om, s.os, s.complete, s.slot_seen, s.mark != Mark::Unmarked, s.ge);
                match a {
                    GcAction::Hold => PS { gp: Gp::Idle, ..s },
                    GcAction::Wait => PS { gp: Gp::Idle, ..s },
                    GcAction::Keep => PS {
                        gp: Gp::Idle,
                        slot: if s.slot_seen != Slot::Free { Slot::Free } else { s.slot },
                        mark: if revive_spec(s.om, s.os, s.mark != Mark::Unmarked) { Mark::Unmarked } else { s.mark },
                        ..s
                    },
                    GcAction::Mark => PS { gp: Gp::Idle, mark: Mark::Running, ..s },
                    GcAction::Restart => PS { gp: Gp::Idle, slot: Slot::Free, mark: Mark::Running, ..s },
                    GcAction::Claim => PS { gp: Gp::Deciding, act: GcAction::Claim, ..s },
                }
            } else {
                s
            },
            _ => s,
        },
        Ev::GClaim => if s.gp == Gp::Deciding {
            if s.slot == Slot::Free {
                PS { slot: Slot::Claimed, gp: Gp::Claimed, ..s }
            } else {
                PS { gp: Gp::Idle, ..s }
            }
        } else {
            s
        },
        Ev::GDelete => if s.gp == Gp::Claimed && delete_gate_spec(s.act, ClaimOutcome::Won) {
            PS { exists: false, mark: Mark::Unmarked, gp: Gp::Deleted, ..s }
        } else {
            s
        },
        Ev::GClear => if s.gp == Gp::Deleted {
            PS { slot: Slot::Free, gp: Gp::Idle, ..s }
        } else {
            s
        },
        // The collector dies: the slot stays; a mark of a deleted pack is still on file, void for any pack uploaded since.
        Ev::GCrash => PS {
            gp: Gp::Idle,
            mark: if s.gp == Gp::Deleted && !s.exists { Mark::Elapsed } else if s.gp == Gp::Deleted { Mark::Unmarked } else { s.mark },
            ..s
        },
    }
}

/// Every pack a manifest, snapshot, committed fork child or in-flight publish names is in the store.
pub open spec fn no_named_pack_missing(s: PS) -> bool {
    (s.mnf || s.child || s.src || s.pubf || s.pubd) ==> s.exists
}

pub open spec fn pass(s: PS) -> bool {
    match s.gp {
        Gp::Scan(_) => true,
        Gp::Deciding => true,
        _ => false,
    }
}

pub open spec fn scanned_snapshots(s: PS) -> bool {
    match s.gp {
        Gp::Scan(p) => p == Some(Root::Snapshots) || p == Some(Root::Manifests),
        Gp::Deciding => true,
        _ => false,
    }
}

pub open spec fn scanned_manifests(s: PS) -> bool {
    match s.gp {
        Gp::Scan(p) => p == Some(Root::Manifests),
        Gp::Deciding => true,
        _ => false,
    }
}

pub open spec fn inv(s: PS) -> bool {
    // Safety: the roots' packs are stored; a fork whose child is PUT either has its pack or will roll back.
    no_named_pack_missing(s)
    && (s.fork == ForkSt::Put ==> (s.exists || !s.src))
    // The marks: a ripe mark has no fresh flush in flight, and a dedup flush in flight under it holds the slot.
    && (s.mark == Mark::Elapsed ==> !s.pubf)
    && (s.mark == Mark::Elapsed && s.pubd ==> s.slot == Slot::Live)
    // A pass: its listed pack is stored, its ripeness is the mark's, its slot reading is current for what only it changes.
    && (pass(s) ==> s.exists)
    && (pass(s) && s.ge ==> s.mark == Mark::Elapsed)
    && (pass(s) && s.slot_seen != Slot::Free ==> s.slot == s.slot_seen)
    && (pass(s) && s.slot_seen == Slot::Free ==> s.slot != Slot::Claimed)
    // What a scanned class that read clean and found nothing says about the source, and (manifests scanned) the child and publishes.
    && (scanned_snapshots(s) && s.complete && !s.os ==> !(s.src && s.src_snap))
    && (scanned_manifests(s) && s.complete && !s.om ==> !(s.src && !s.src_snap))
    && (scanned_manifests(s) && s.complete && !s.om && !s.os ==> !s.child)
    && (scanned_manifests(s) && s.complete && !s.om && s.ge ==> (s.mnf ==> s.slot == Slot::Live))
    // A claim decision rests on a complete, clean scan and a ripe, slot-free pack.
    && (s.gp == Gp::Deciding ==> (s.act == GcAction::Claim && s.complete && !s.os && !s.om && s.ge && s.slot_seen == Slot::Free))
    // The slot is ours; nothing names the pack (so deleting it is safe).
    && (s.gp == Gp::Claimed ==> (s.exists && s.slot == Slot::Claimed && s.act == GcAction::Claim && !s.mnf && !s.child && !s.src && !s.pubf && !s.pubd))
    && (s.gp == Gp::Deleted ==> (s.slot == Slot::Claimed && s.mark == Mark::Unmarked))
}

pub open spec fn run(s: PS, t: Seq<Ev>) -> PS
    decreases t.len(),
{
    if t.len() == 0 {
        s
    } else {
        run(step(s, t[0]), t.subrange(1, t.len() as int))
    }
}

pub proof fn lemma_every_event_keeps_the_invariant(s: PS, e: Ev)
    requires
        inv(s),
    ensures
        inv(step(s, e)),
{
    match e {
        Ev::WFresh => { assert(inv(step(s, e))); },
        Ev::WDedup { large } => { assert(inv(step(s, e))); },
        Ev::WPublish => { assert(inv(step(s, e))); },
        Ev::WUnname => { assert(inv(step(s, e))); },
        Ev::SrcDrop => { assert(inv(step(s, e))); },
        Ev::ForkRead => { assert(inv(step(s, e))); },
        Ev::ForkPut => { assert(inv(step(s, e))); },
        Ev::ForkRecheck => { assert(inv(step(s, e))); },
        Ev::ChildDrop => { assert(inv(step(s, e))); },
        Ev::GraceElapsed => { assert(inv(step(s, e))); },
        Ev::GStart => { assert(inv(step(s, e))); },
        Ev::GObs { readable } => { assert(inv(step(s, e))); },
        Ev::GDecide => { assert(inv(step(s, e))); },
        Ev::GClaim => { assert(inv(step(s, e))); },
        Ev::GDelete => { assert(inv(step(s, e))); },
        Ev::GClear => { assert(inv(step(s, e))); },
        Ev::GCrash => { assert(inv(step(s, e))); },
    }
}

pub proof fn lemma_the_initial_state_is_in_the_invariant(src_snap: bool)
    ensures
        inv(init_state(src_snap)),
{
}

/// G: along every sequence of events from the initial state, whatever a manifest, a snapshot, a committed fork child or an in-flight
/// publish names is in the store: no pack is deleted while named.
pub proof fn thm_g_no_named_pack_is_deleted(s: PS, t: Seq<Ev>)
    requires
        inv(s),
    ensures
        inv(run(s, t)),
        no_named_pack_missing(run(s, t)),
    decreases t.len(),
{
    if t.len() > 0 {
        lemma_every_event_keeps_the_invariant(s, t[0]);
        thm_g_no_named_pack_is_deleted(step(s, t[0]), t.subrange(1, t.len() as int));
    }
}

pub proof fn thm_g_from_the_empty_store(src_snap: bool, t: Seq<Ev>)
    ensures
        no_named_pack_missing(run(init_state(src_snap), t)),
{
    lemma_the_initial_state_is_in_the_invariant(src_snap);
    thm_g_no_named_pack_is_deleted(init_state(src_snap), t);
}

// ---- Liveness: every refusal has a partner ----

/// The scan order the proof needs.
pub proof fn lemma_scan_visits_snapshots_before_manifests()
    ensures
        scan_after_spec(None) == Some(Root::Snapshots),
        scan_after_spec(Some(Root::Snapshots)) == Some(Root::Manifests),
        scan_after_spec(Some(Root::Manifests)) == None::<Root>,
{
}

/// Fairness axiom `grace_and_collector_fair`: a Running mark with no flush in flight eventually ripens (`GraceElapsed`), and the collector
/// completes a pass (every root read) between any two ripenings. The ranking: a slot costs 4, an unmarked pack 2, a running mark 1.
pub open spec fn rank(slot: Slot, mark: Mark) -> int {
    (if slot != Slot::Free { 4int } else { 0int }) + (match mark {
        Mark::Unmarked => 2int,
        Mark::Running => 1int,
        Mark::Elapsed => 0int,
    })
}

/// The pack's slot and mark after a pass over a quiescent pack nothing names, then the fair grace step.
pub open spec fn after_quiescent_pass(slot: Slot, mark: Mark) -> (Slot, Mark) {
    match action_spec(false, false, true, slot, mark != Mark::Unmarked, mark == Mark::Elapsed) {
        GcAction::Restart => (Slot::Free, Mark::Running),
        GcAction::Mark => (slot, Mark::Running),
        // Wait: a Running mark ripens, fairly.
        GcAction::Wait => (slot, Mark::Elapsed),
        _ => (slot, mark),
    }
}

/// Liveness partner of `Wait`, `Mark`, `Restart` (and of the writer-side `Retry` and the collector's lost claim, which are a slot): a
/// pack no root names, no writer, is claimed within three passes: each pass lowers the rank until the rank is 0 and the action is `Claim`.
pub proof fn lemma_a_quiescent_unnamed_pack_is_reclaimed(slot: Slot, mark: Mark)
    ensures
        ({
            let a = action_spec(false, false, true, slot, mark != Mark::Unmarked, mark == Mark::Elapsed);
            let (s2, m2) = after_quiescent_pass(slot, mark);
            (rank(slot, mark) == 0 && a == GcAction::Claim) || rank(s2, m2) < rank(slot, mark)
        }),
{
}

/// Liveness partner of `Hold`: with every root read, an unnamed pack's verdict is never `Hold` or `Keep`.
pub proof fn lemma_a_complete_scan_never_holds(in_manifest: bool, in_snapshot: bool, slot: Slot, marked: bool, grace_elapsed: bool)
    ensures
        action_spec(in_manifest, in_snapshot, true, slot, marked, grace_elapsed) != GcAction::Hold,
        !in_manifest && !in_snapshot ==> action_spec(in_manifest, in_snapshot, true, slot, marked, grace_elapsed) != GcAction::Keep,
{
}

/// Liveness partner of a slot refusal: a pack with a slot gets it cleared by the next complete pass, named or not.
pub proof fn lemma_a_slot_is_cleared_by_the_next_pass(in_manifest: bool, in_snapshot: bool, slot: Slot, marked: bool, grace_elapsed: bool)
    requires
        slot != Slot::Free,
    ensures
        action_spec(in_manifest, in_snapshot, true, slot, marked, grace_elapsed) == GcAction::Keep
            || action_spec(in_manifest, in_snapshot, true, slot, marked, grace_elapsed) == GcAction::Restart,
{
}

/// Liveness partner of `Retry`: a writer that created the slot, or finds it `Live`, proceeds.
pub proof fn lemma_a_writer_without_a_claim_proceeds()
    ensures
        dedup_verdict_spec(true, None) == DedupVerdict::Proceed,
        dedup_verdict_spec(false, Some(Slot::Live)) == DedupVerdict::Proceed,
{
}

/// Liveness partner of `Rollback` (a validator's completeness): a fork whose source is found at the version it read commits.
pub proof fn lemma_a_fork_of_an_unchanged_source_commits()
    ensures
        fork_verdict_spec(true, true) == ForkVerdict::Commit,
{
}

/// Liveness partner of a lost claim: a collector whose create of the slot won deletes.
pub proof fn lemma_a_won_claim_deletes()
    ensures
        delete_gate_spec(GcAction::Claim, ClaimOutcome::Won),
        !delete_gate_spec(GcAction::Claim, ClaimOutcome::Lost),
{
}

} // verus!
