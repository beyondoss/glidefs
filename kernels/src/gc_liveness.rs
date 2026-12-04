//! Theorem G: no pack is deleted while any reachable manifest, snapshot, fork or in-flight publish names it; and a pack no root names is
//! reclaimed. No clock: grace is a tuning input only (`--grace-period 0` is proven too). The decisions are kernel fns called verbatim by the
//! collector (`cli::gc::reconcile_prefix`), the pack upload (`ContentStore::stream_chunk_pack`) and the fork (`ExportRouter::create_export`);
//! the model below calls their specs.
//!
//! The protocol (one pack, the objects it concerns):
//!
//! * **The pending-publish marker** `{pack}.pack.{volume}@{gen}.{lease}.mk`. A writer creates it BEFORE it uploads the pack (fresh,
//!   dedup hit or multipart alike) and removes it only after the volume manifest naming the pack is published. A pack with a marker is not
//!   deleted. A dead writer's marker is reclaimed only when its holder cannot publish any more: the volume's manifest carries a newer fence
//!   token, or the volume is gone ([`marker_reclaimable`]); no time. Axiom `E-fence`: a publisher superseded by a newer holder, or whose
//!   volume is purged, cannot publish a manifest.
//! * **The claim** `{pack}.pack.claim`, created only if absent. The collector creates it before it looks at the markers; a writer that
//!   finds the pack already stored (`AlreadyExists`, and every multipart upload) reads it after its marker is down: `Claimed` and it
//!   retries its flush ([`upload_verdict`]). Marker down, then claim read; claim down, then markers listed: one of the two sees the other.
//! * **The order of a pass.** List the packs; scan every snapshot, then every manifest ([`scan_after`]) to pick the unnamed ones
//!   ([`gc_action`]); claim each; list its markers; scan the snapshots then the manifests AGAIN; delete only if the claim was won, no
//!   marker blocks, nothing names the pack and every root was read ([`delete_decision`]); then drop the claim. The first scan only chooses
//!   what to claim; safety rests on the second, which starts after the claim and the marker listing.
//! * **Forks.** A fork reads its source, PUTs the child manifest, and re-reads the source; it commits only if the source is still found at
//!   the version it read ([`fork_verdict`]), else rolls the child back. Snapshots scanned first, manifests last: a child committed before
//!   the manifest scan is seen by it; a source gone before the snapshot scan was gone before the recheck.
//! * **Fail closed.** A root that cannot be read makes the scan incomplete: nothing is deleted.
//!
//! * [`thm_g_no_named_pack_is_deleted`]: along every sequence of events, every pack a manifest, a snapshot, a committed fork child or an
//!   in-flight publish names is in the store.
//! * Liveness (leaks are in scope): a marker whose holder is superseded or gone is reclaimed ([`lemma_a_superseded_marker_is_reclaimable`]);
//!   a pack no root names with no blocking marker is deleted within three passes
//!   ([`lemma_an_unnamed_pack_is_reclaimed_within_three_passes`], under `grace_fairness`); a stale claim is cleared by the next pass.
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red): `mut_g1_today` (a dedup hit proceeds whatever the claim says),
//! `mut_delete_ignores_marker`, `mut_g2_today` (only a manifest voids a dead mark; exec body only, the spec is fixed), `mut_delete_without_claim`, `mut_delete_ignores_snapshots`, `mut_never_claims`, `mut_g3_no_recheck`, `mut_g3_manifests_first`,
//! `mut_g4_skip_unreadable` (an unreadable root names nothing).

#[cfg(verus_only)]
use crate::pack_liveness::verdict_spec;
use crate::pack_liveness::{pack_verdict, Verdict};
use vstd::prelude::*;

verus! {

/// The collector's claim on a pack.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Slot {
    Free,
    Claimed,
}

/// A class of roots a pass scans.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Root {
    Snapshots,
    Manifests,
}

/// The collector's verdict for one listed pack, from the first scan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GcAction {
    /// A root could not be read: change nothing.
    Hold,
    /// A manifest or snapshot names it: void its dead mark.
    Keep,
    /// Named by nothing, never marked: mark it dead now.
    Mark,
    /// Named by nothing and marked (or blocked by a marker), grace not elapsed.
    Wait,
    /// A claim from an earlier pass is still there: delete it.
    Unclaim,
    /// Named by nothing, grace elapsed, no blocking marker: claim it.
    Claim,
}

/// What the collector's create of the claim returned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimOutcome {
    Won,
    Lost,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DedupVerdict {
    /// The pack stays until our manifest names it.
    Proceed,
    /// The collector claimed the pack: remove our marker and fail the flush; the retry finds the pack gone and uploads it afresh.
    Retry,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForkVerdict {
    Commit,
    /// The source changed or vanished between the fork's read and its child's PUT: delete the child, fail the fork.
    Rollback,
}

/// The second look, after the claim and the marker listing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FinalAction {
    Delete,
    /// Drop the claim, delete nothing.
    Release,
}

// ---- The decisions ----

/// The class a pass scans after `prev` (`None`: before any); `None` result: the scans are done.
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

/// `complete`: every root was read. `blocked`: a marker that is not reclaimable names the pack. `claim`: the pack's claim as listed.
/// `marked`: a dead mark exists. `grace_elapsed`: the mark is older than the grace (a tuning input: safety does not depend on it).
pub open spec fn action_spec(in_manifest: bool, in_snapshot: bool, complete: bool, blocked: bool, claim: Slot, marked: bool, grace_elapsed: bool) -> GcAction {
    if !complete && !cfg!(feature = "mut_g4_skip_unreadable") {
        GcAction::Hold
    } else {
        match verdict_spec(in_manifest, in_snapshot, grace_elapsed) {
            Verdict::Keep => GcAction::Keep,
            Verdict::Wait => if claim != Slot::Free {
                GcAction::Unclaim
            } else if marked {
                GcAction::Wait
            } else {
                GcAction::Mark
            },
            Verdict::Reclaim => if claim != Slot::Free {
                GcAction::Unclaim
            } else if blocked || cfg!(feature = "mut_never_claims") {
                GcAction::Wait
            } else {
                GcAction::Claim
            },
        }
    }
}

/// The collector's whole first-scan decision for a listed pack; the three booleans of [`pack_verdict`] are its inputs.
#[allow(clippy::match_like_matches_macro)]
pub fn gc_action(in_manifest: bool, in_snapshot: bool, complete: bool, blocked: bool, claim: Slot, marked: bool, grace_elapsed: bool) -> (a: GcAction)
    ensures
        a == action_spec(in_manifest, in_snapshot, complete, blocked, claim, marked, grace_elapsed),
{
    let claimed = match claim {
        Slot::Free => false,
        _ => true,
    };
    if !complete && !cfg!(feature = "mut_g4_skip_unreadable") {
        GcAction::Hold
    } else {
        match pack_verdict(in_manifest, in_snapshot, grace_elapsed) {
            Verdict::Keep => GcAction::Keep,
            Verdict::Wait => if claimed {
                GcAction::Unclaim
            } else if marked {
                GcAction::Wait
            } else {
                GcAction::Mark
            },
            Verdict::Reclaim => if claimed {
                GcAction::Unclaim
            } else if blocked || cfg!(feature = "mut_never_claims") {
                GcAction::Wait
            } else {
                GcAction::Claim
            },
        }
    }
}

/// The delete decision, after the claim, the marker listing and the second scan.
pub open spec fn delete_decision_spec(o: ClaimOutcome, blocking: bool, in_manifest: bool, in_snapshot: bool, complete: bool, lease_ours: bool) -> FinalAction {
    if (o == ClaimOutcome::Won || cfg!(feature = "mut_delete_without_claim")) && (lease_ours || cfg!(feature = "mut_delete_ignores_lease")) && (!blocking || cfg!(feature = "mut_delete_ignores_marker"))
        && !in_manifest && (!in_snapshot || cfg!(feature = "mut_delete_ignores_snapshots"))
        && (complete || cfg!(feature = "mut_g4_skip_unreadable")) {
        FinalAction::Delete
    } else {
        FinalAction::Release
    }
}

#[allow(clippy::match_like_matches_macro)]
pub fn delete_decision(o: ClaimOutcome, blocking: bool, in_manifest: bool, in_snapshot: bool, complete: bool, lease_ours: bool) -> (r: FinalAction)
    ensures
        r == delete_decision_spec(o, blocking, in_manifest, in_snapshot, complete, lease_ours),
{
    let won = match o {
        ClaimOutcome::Won => true,
        _ => false,
    };
    if (won || cfg!(feature = "mut_delete_without_claim")) && (lease_ours || cfg!(feature = "mut_delete_ignores_lease")) && (!blocking || cfg!(feature = "mut_delete_ignores_marker"))
        && !in_manifest && (!in_snapshot || cfg!(feature = "mut_delete_ignores_snapshots"))
        && (complete || cfg!(feature = "mut_g4_skip_unreadable")) {
        FinalAction::Delete
    } else {
        FinalAction::Release
    }
}

/// A kept pack's dead mark is void: any root (manifest or snapshot) that names it restarts its grace.
pub open spec fn revive_spec(in_manifest: bool, in_snapshot: bool, marked: bool) -> bool {
    marked && (in_manifest || in_snapshot)
}

pub fn revive(in_manifest: bool, in_snapshot: bool, marked: bool) -> (r: bool)
    ensures
        r == revive_spec(in_manifest, in_snapshot, marked),
{
    marked && (in_manifest || (in_snapshot && !cfg!(feature = "mut_g2_today")))
}

/// A writer's upload of a pack, its marker down. `created`: its create of the pack won (the pack was not there). Otherwise (the pack
/// existed, or the upload is multipart) the collector's claim, read after the marker, decides.
pub open spec fn upload_verdict_spec(created: bool, claim: Slot) -> DedupVerdict {
    if created || claim == Slot::Free || cfg!(feature = "mut_g1_today") {
        DedupVerdict::Proceed
    } else {
        DedupVerdict::Retry
    }
}

#[allow(clippy::match_like_matches_macro)]
pub fn upload_verdict(created: bool, claim: Slot) -> (v: DedupVerdict)
    ensures
        v == upload_verdict_spec(created, claim),
{
    let free = match claim {
        Slot::Free => true,
        _ => false,
    };
    if created || free || cfg!(feature = "mut_g1_today") {
        DedupVerdict::Proceed
    } else {
        DedupVerdict::Retry
    }
}

/// A marker whose holder cannot publish: `stamp`: the (generation, lease) the volume's manifest carries now (`None`: no manifest);
/// `definition_found`: the volume's definition exists; `token`: the (generation, lease) the marker was made under.
/// Newer holder, or the volume gone (no manifest and no definition).
pub open spec fn marker_reclaimable_spec(stamp: Option<(u64, u64)>, definition_found: bool, token: (u64, u64)) -> bool {
    if cfg!(feature = "mut_marker_never_reclaimed") {
        false
    } else {
    match stamp {
        Some(s) => s.0 > token.0 || (s.0 == token.0 && s.1 > token.1),
        None => !definition_found,
    }
    }
}

pub fn marker_reclaimable(stamp: Option<(u64, u64)>, definition_found: bool, token: (u64, u64)) -> (r: bool)
    ensures
        r == marker_reclaimable_spec(stamp, definition_found, token),
{
    if cfg!(feature = "mut_marker_never_reclaimed") {
        false
    } else {
        match stamp {
            Some(s) => s.0 > token.0 || (s.0 == token.0 && s.1 > token.1),
            None => !definition_found,
        }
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

// ---- The model: one pack, the roots that may name it, markers, one fork, one collector, writers ----

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForkSt {
    Idle,
    Read,
    Put,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Gp {
    Idle,
    /// The claim is ours, the markers not yet listed.
    Claimed,
    /// Scanning (after the marker listing): the class scanned last.
    Scan(Option<Root>),
    /// The pack is deleted, the claim not yet dropped.
    Deleted,
}

/// Where a writer is, for the events that move one writer out of its place.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ph {
    /// Marker down, pack not yet uploaded and checked.
    Pm,
    /// Pack uploaded, manifest not yet published.
    Pub,
    /// Manifest published, marker not yet removed.
    Rel,
    /// Dead: its marker stands.
    Dm,
}

pub struct PS {
    pub exists: bool,
    pub claim: Slot,
    pub mnf: bool,
    pub src: bool,
    pub src_snap: bool,
    /// The fork's source object exists; its version now (`sv`), and the version the fork read (`rv`).
    pub sfound: bool,
    pub sv: int,
    pub rv: int,
    /// Some snapshot (not the fork's source) names it.
    pub snp: bool,
    pub fork: ForkSt,
    pub child: bool,
    /// Writers by place; each has exactly one marker. `rm`: markers of writers that cannot publish, not yet reclaimed.
    pub pm: int,
    pub pb: int,
    pub rl: int,
    pub dm: int,
    pub rm: int,
    pub gp: Gp,
    /// What our create of the claim returned; `c2`: another collector holds the claim.
    pub oc: ClaimOutcome,
    pub c2: bool,
    /// The collector lease token now held in the store (`lease`) and the one this pass acquired (`ot`): a delete is refused once a newer
    /// token holds the lease (axiom `E-delete-fence`: the check and the delete are one conditional request).
    pub lease: int,
    pub ot: int,
    pub blk: bool,
    pub os: bool,
    pub om: bool,
    pub complete: bool,
}

pub enum Ev {
    WMark,
    WCheck { large: bool },
    WPublish,
    WRelease,
    WAbandon { from: Ph },
    WFence { from: Ph, stamp: Option<(u64, u64)>, def: bool, token: (u64, u64) },
    WUnname,
    SrcDrop,
    /// The source object is rewritten (a new version), still naming the pack or not.
    SrcRewrite { keep: bool },
    SnapDrop,
    GClaim2,
    C2Release,
    /// Another collector acquires the lease (a newer token).
    C2Takeover,
    /// A newer collector drops a claim of an older token.
    C2Unclaim,
    /// This collector acquires the lease at the start of its pass.
    GAcquire,
    ForkRead,
    ForkPut,
    ForkRecheck,
    ChildDrop,
    GClaim,
    GUnclaim,
    GList,
    GObs { readable: bool },
    GFinal,
    GClear,
    GCrash,
}

pub open spec fn init_state(src_snap: bool) -> PS {
    PS {
        exists: false,
        claim: Slot::Free,
        mnf: false,
        src: false,
        src_snap,
        sfound: false,
        sv: 0,
        rv: 0,
        snp: false,
        fork: ForkSt::Idle,
        child: false,
        pm: 0,
        pb: 0,
        rl: 0,
        dm: 0,
        rm: 0,
        gp: Gp::Idle,
        oc: ClaimOutcome::Lost,
        c2: false,
        lease: 0,
        ot: 0,
        blk: false,
        os: false,
        om: false,
        complete: true,
    }
}

pub open spec fn count(s: PS, from: Ph) -> int {
    match from {
        Ph::Pm => s.pm,
        Ph::Pub => s.pb,
        Ph::Rel => s.rl,
        Ph::Dm => s.dm,
    }
}

pub open spec fn take(s: PS, from: Ph) -> PS {
    match from {
        Ph::Pm => PS { pm: s.pm - 1, ..s },
        Ph::Pub => PS { pb: s.pb - 1, ..s },
        Ph::Rel => PS { rl: s.rl - 1, ..s },
        Ph::Dm => PS { dm: s.dm - 1, ..s },
    }
}

pub open spec fn step(s: PS, e: Ev) -> PS {
    match e {
        Ev::WMark => PS { pm: s.pm + 1, ..s },
        Ev::WCheck { large } => if s.pm > 0 {
            let created = !s.exists && !large;
            if upload_verdict_spec(created, s.claim) == DedupVerdict::Proceed {
                PS { pm: s.pm - 1, pb: s.pb + 1, exists: true, ..s }
            } else {
                PS { pm: s.pm - 1, ..s }
            }
        } else {
            s
        },
        Ev::WPublish => if s.pb > 0 && s.exists {
            PS { pb: s.pb - 1, rl: s.rl + 1, mnf: true, ..s }
        } else {
            s
        },
        Ev::WRelease => if s.rl > 0 {
            PS { rl: s.rl - 1, ..s }
        } else {
            s
        },
        Ev::WAbandon { from } => if from != Ph::Dm && count(s, from) > 0 {
            PS { dm: take(s, from).dm + 1, ..take(s, from) }
        } else {
            s
        },
        Ev::WFence { from, stamp, def, token } => if marker_reclaimable_spec(stamp, def, token) && count(s, from) > 0 {
            PS { rm: s.rm + 1, ..take(s, from) }
        } else {
            s
        },
        Ev::WUnname => PS { mnf: false, ..s },
        Ev::SrcDrop => PS { src: false, sfound: false, ..s },
        Ev::SrcRewrite { keep } => PS { src: s.src && keep, sv: s.sv + 1, ..s },
        Ev::SnapDrop => PS { snp: false, ..s },
        Ev::C2Takeover => PS { lease: s.lease + 1, ..s },
        Ev::C2Unclaim => if s.claim == Slot::Claimed && !s.c2 && s.lease > s.ot {
            PS { claim: Slot::Free, ..s }
        } else {
            s
        },
        Ev::GAcquire => if s.gp == Gp::Idle {
            PS { lease: s.lease + 1, ot: s.lease + 1, ..s }
        } else {
            s
        },
        Ev::GClaim2 => if s.claim == Slot::Free && !s.c2 {
            PS { claim: Slot::Claimed, c2: true, ..s }
        } else {
            s
        },
        Ev::C2Release => if s.c2 {
            PS { claim: Slot::Free, c2: false, ..s }
        } else {
            s
        },
        Ev::ForkRead => if s.src && s.fork == ForkSt::Idle {
            PS { fork: ForkSt::Read, rv: s.sv, ..s }
        } else {
            s
        },
        Ev::ForkPut => if s.fork == ForkSt::Read {
            PS { fork: ForkSt::Put, ..s }
        } else {
            s
        },
        Ev::ForkRecheck => if s.fork == ForkSt::Put {
            if fork_verdict_spec(s.sfound, s.sv == s.rv) == ForkVerdict::Commit {
                PS { child: true, fork: ForkSt::Idle, ..s }
            } else {
                PS { fork: ForkSt::Idle, ..s }
            }
        } else {
            s
        },
        Ev::ChildDrop => PS { child: false, ..s },
        // The first scan chose this pack; safety does not depend on why.
        Ev::GClaim => if s.gp == Gp::Idle && s.exists {
            if s.claim == Slot::Free {
                PS { claim: Slot::Claimed, oc: ClaimOutcome::Won, gp: Gp::Claimed, ..s }
            } else {
                PS { oc: ClaimOutcome::Lost, gp: Gp::Claimed, ..s }
            }
        } else {
            s
        },
        Ev::GUnclaim => if s.gp == Gp::Idle && s.claim == Slot::Claimed && !s.c2 {
            PS { claim: Slot::Free, ..s }
        } else {
            s
        },
        // The markers, listed after the claim; the reclaimable ones removed.
        Ev::GList => if s.gp == Gp::Claimed {
            PS { gp: Gp::Scan(None), blk: s.pm + s.pb + s.rl + s.dm > 0, rm: 0, os: false, om: false, complete: true, ..s }
        } else {
            s
        },
        Ev::GObs { readable } => match s.gp {
            Gp::Scan(prev) => match scan_after_spec(prev) {
                Some(r) => PS {
                    gp: Gp::Scan(Some(r)),
                    os: if r == Root::Snapshots { readable && (s.snp || (s.src && s.src_snap)) } else { s.os },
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
        Ev::GFinal => match s.gp {
            Gp::Scan(prev) => if scan_after_spec(prev) == None::<Root> {
                match delete_decision_spec(s.oc, s.blk, s.om, s.os, s.complete, s.lease == s.ot) {
                    FinalAction::Delete => PS { exists: false, gp: Gp::Deleted, ..s },
                    FinalAction::Release => PS { claim: if s.oc == ClaimOutcome::Won && s.lease == s.ot { Slot::Free } else { s.claim }, gp: Gp::Idle, ..s },
                }
            } else {
                s
            },
            _ => s,
        },
        Ev::GClear => if s.gp == Gp::Deleted {
            PS { claim: if s.lease == s.ot { Slot::Free } else { s.claim }, gp: Gp::Idle, ..s }
        } else {
            s
        },
        // The collector dies: its claim stays.
        Ev::GCrash => PS { gp: Gp::Idle, ..s },
    }
}

/// Every pack a manifest, snapshot, committed fork child or in-flight publish names is in the store.
pub open spec fn no_named_pack_missing(s: PS) -> bool {
    (s.mnf || s.child || s.src || s.snp || s.pb > 0) ==> s.exists
}

pub open spec fn pass(s: PS) -> bool {
    match s.gp {
        Gp::Claimed => true,
        Gp::Scan(_) => true,
        _ => false,
    }
}

pub open spec fn scanning(s: PS) -> bool {
    match s.gp {
        Gp::Scan(_) => true,
        _ => false,
    }
}

pub open spec fn scanned_snapshots(s: PS) -> bool {
    match s.gp {
        Gp::Scan(p) => p == Some(Root::Snapshots) || p == Some(Root::Manifests),
        _ => false,
    }
}

pub open spec fn scanned_manifests(s: PS) -> bool {
    match s.gp {
        Gp::Scan(p) => p == Some(Root::Manifests),
        _ => false,
    }
}

pub open spec fn inv(s: PS) -> bool {
    no_named_pack_missing(s)
    && (s.snp ==> s.exists) && (s.src ==> s.sfound) && s.rv <= s.sv && (s.c2 ==> s.claim == Slot::Claimed)
    && (s.fork != ForkSt::Idle && s.sfound && s.sv == s.rv ==> s.src)
    && (s.fork == ForkSt::Put ==> (s.exists || !s.src))
    && s.pm >= 0 && s.pb >= 0 && s.rl >= 0 && s.dm >= 0 && s.rm >= 0
    // Once the collector holds the claim, no writer gets past its check, so no new pack upload goes in flight.
    && (pass(s) ==> s.exists)
    && s.ot <= s.lease
    && (pass(s) && s.oc == ClaimOutcome::Won && s.lease == s.ot ==> s.claim == Slot::Claimed && !s.c2)
    // The marker listing found none: nothing is in flight, and nothing in flight can start.
    && (scanning(s) && s.oc == ClaimOutcome::Won && s.lease == s.ot && !s.blk ==> s.pb == 0 && s.rl == 0)
    // What a scanned class that read clean and found nothing says.
    && (scanned_snapshots(s) && s.complete && !s.os ==> !(s.src && s.src_snap) && !s.snp)
    && (scanned_manifests(s) && s.complete && !s.om ==> !(s.src && !s.src_snap))
    && (scanned_manifests(s) && s.complete && !s.om && !s.os ==> !s.child)
    && (scanned_manifests(s) && s.oc == ClaimOutcome::Won && s.lease == s.ot && s.complete && !s.om && !s.blk ==> !s.mnf)
    && (s.gp == Gp::Deleted ==> s.oc == ClaimOutcome::Won)
    && (s.gp == Gp::Deleted && s.lease == s.ot ==> s.claim == Slot::Claimed && !s.c2)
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

proof fn ev_wmark(s: PS)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::WMark)),
{
}

proof fn ev_wcheck(s: PS, large: bool)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::WCheck { large })),
{
}

proof fn ev_wpublish(s: PS)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::WPublish)),
{
}

proof fn ev_wrelease(s: PS)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::WRelease)),
{
}

proof fn ev_wabandon(s: PS, from: Ph)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::WAbandon { from })),
{
}

proof fn ev_wfence(s: PS, from: Ph, stamp: Option<(u64, u64)>, def: bool, token: (u64, u64))
    requires
        inv(s),
    ensures
        inv(step(s, Ev::WFence { from, stamp, def, token })),
{
}

proof fn ev_wunname(s: PS)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::WUnname)),
{
}

proof fn ev_srcdrop(s: PS)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::SrcDrop)),
{
}

proof fn ev_srcrewrite(s: PS, keep: bool)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::SrcRewrite { keep })),
{
}

proof fn ev_snapdrop(s: PS)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::SnapDrop)),
{
}

proof fn ev_c2takeover(s: PS)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::C2Takeover)),
{
}

proof fn ev_c2unclaim(s: PS)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::C2Unclaim)),
{
}

proof fn ev_gacquire(s: PS)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::GAcquire)),
{
}

proof fn ev_gclaim2(s: PS)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::GClaim2)),
{
}

proof fn ev_c2release(s: PS)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::C2Release)),
{
}

proof fn ev_forkread(s: PS)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::ForkRead)),
{
}

proof fn ev_forkput(s: PS)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::ForkPut)),
{
}

proof fn ev_forkrecheck(s: PS)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::ForkRecheck)),
{
}

proof fn ev_childdrop(s: PS)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::ChildDrop)),
{
}

proof fn ev_gclaim(s: PS)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::GClaim)),
{
}

proof fn ev_gunclaim(s: PS)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::GUnclaim)),
{
}

proof fn ev_glist(s: PS)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::GList)),
{
}

proof fn ev_gobs(s: PS, readable: bool)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::GObs { readable })),
{
}

proof fn ev_gfinal(s: PS)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::GFinal)),
{
}

proof fn ev_gclear(s: PS)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::GClear)),
{
}

proof fn ev_gcrash(s: PS)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::GCrash)),
{
}

pub proof fn lemma_every_event_keeps_the_invariant(s: PS, e: Ev)
    requires
        inv(s),
    ensures
        inv(step(s, e)),
{
    match e {
        Ev::WMark => ev_wmark(s),
        Ev::WCheck { large } => ev_wcheck(s, large),
        Ev::WPublish => ev_wpublish(s),
        Ev::WRelease => ev_wrelease(s),
        Ev::WAbandon { from } => ev_wabandon(s, from),
        Ev::WFence { from, stamp, def, token } => ev_wfence(s, from, stamp, def, token),
        Ev::WUnname => ev_wunname(s),
        Ev::SrcDrop => ev_srcdrop(s),
        Ev::SrcRewrite { keep } => ev_srcrewrite(s, keep),
        Ev::SnapDrop => ev_snapdrop(s),
        Ev::GClaim2 => ev_gclaim2(s),
        Ev::C2Release => ev_c2release(s),
        Ev::C2Takeover => ev_c2takeover(s),
        Ev::C2Unclaim => ev_c2unclaim(s),
        Ev::GAcquire => ev_gacquire(s),
        Ev::ForkRead => ev_forkread(s),
        Ev::ForkPut => ev_forkput(s),
        Ev::ForkRecheck => ev_forkrecheck(s),
        Ev::ChildDrop => ev_childdrop(s),
        Ev::GClaim => ev_gclaim(s),
        Ev::GUnclaim => ev_gunclaim(s),
        Ev::GList => ev_glist(s),
        Ev::GObs { readable } => ev_gobs(s, readable),
        Ev::GFinal => ev_gfinal(s),
        Ev::GClear => ev_gclear(s),
        Ev::GCrash => ev_gcrash(s),
    }
}

pub proof fn lemma_the_initial_state_is_in_the_invariant(src_snap: bool)
    ensures
        inv(init_state(src_snap)),
{
}

/// G: along every sequence of events from the initial state, whatever a manifest, a snapshot, a committed fork child or an in-flight
/// publish names is in the store: no pack is deleted while named. No grace, no clock.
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

/// Liveness partner of `Hold` and of the delete's refusal on an unreadable root: with every root read, an unnamed pack is never held.
pub proof fn lemma_a_complete_scan_never_holds(in_manifest: bool, in_snapshot: bool, blocked: bool, claim: Slot, marked: bool, grace_elapsed: bool)
    ensures
        action_spec(in_manifest, in_snapshot, true, blocked, claim, marked, grace_elapsed) != GcAction::Hold,
        !in_manifest && !in_snapshot ==> action_spec(in_manifest, in_snapshot, true, blocked, claim, marked, grace_elapsed) != GcAction::Keep,
        delete_decision_spec(ClaimOutcome::Won, false, false, false, true, true) == FinalAction::Delete,
{
}

/// Liveness partner of `Wait` (a blocked pack) and of the delete's refusal on a marker: a marker whose holder is superseded, or whose
/// volume is gone, is reclaimable: the next claim's listing removes it and does not block.
pub proof fn lemma_a_superseded_marker_is_reclaimable(sgen: u64, slease: u64, tgen: u64, tlease: u64, def: bool)
    ensures
        sgen > tgen ==> marker_reclaimable_spec(Some((sgen, slease)), def, (tgen, tlease)),
        sgen == tgen && slease > tlease ==> marker_reclaimable_spec(Some((sgen, slease)), def, (tgen, tlease)),
        marker_reclaimable_spec(None, false, (tgen, tlease)),
        !marker_reclaimable_spec(None, true, (tgen, tlease)),
{
}

/// A pack nothing names, no blocking marker, as the passes see it: its claim, whether it has a dead mark, whether it is stored.
pub struct Q {
    pub claim: Slot,
    pub marked: bool,
    pub exists: bool,
}

/// Fairness axiom `grace_fairness` (the grace, a tuning input, is finite): by the next pass every marked pack's grace has elapsed.
pub open spec fn grace_fairness(ge: spec_fn(bool) -> bool) -> bool {
    forall|m: bool| m ==> #[trigger] ge(m)
}

/// One complete pass over a pack nothing names and no marker blocks (the claim is won, the second scan finds nothing).
pub open spec fn qpass(q: Q, ge: spec_fn(bool) -> bool) -> Q {
    if !q.exists {
        q
    } else {
        match action_spec(false, false, true, false, q.claim, q.marked, ge(q.marked)) {
            GcAction::Claim => match delete_decision_spec(ClaimOutcome::Won, false, false, false, true, true) {
                FinalAction::Delete => Q { claim: Slot::Free, marked: false, exists: false },
                FinalAction::Release => Q { claim: Slot::Free, ..q },
            },
            GcAction::Mark => Q { marked: true, ..q },
            GcAction::Unclaim => Q { claim: Slot::Free, ..q },
            _ => q,
        }
    }
}

/// Liveness: a pack no root names and no marker blocks is deleted within THREE collector passes (a stale claim cleared, a dead mark made,
/// the claim won and the pack deleted), under `grace_fairness`.
pub proof fn lemma_an_unnamed_pack_is_reclaimed_within_three_passes(q: Q, ge: spec_fn(bool) -> bool)
    requires
        grace_fairness(ge),
    ensures
        !qpass(qpass(qpass(q, ge), ge), ge).exists,
{
    assert(ge(true));
}

/// Liveness partner of a lost claim and of the delete's `Release`: a claim that was won, with nothing blocking and nothing naming the
/// pack, deletes it.
pub proof fn lemma_a_clean_claim_deletes()
    ensures
        delete_decision_spec(ClaimOutcome::Won, false, false, false, true, true) == FinalAction::Delete,
        delete_decision_spec(ClaimOutcome::Lost, false, false, false, true, true) == FinalAction::Release,
{
}

/// Liveness partner of an old claim: the next complete pass deletes it.
pub proof fn lemma_a_stale_claim_is_cleared_by_the_next_pass(in_manifest: bool, in_snapshot: bool, blocked: bool, marked: bool, grace_elapsed: bool)
    ensures
        action_spec(in_manifest, in_snapshot, true, blocked, Slot::Claimed, marked, grace_elapsed) == GcAction::Keep
            || action_spec(in_manifest, in_snapshot, true, blocked, Slot::Claimed, marked, grace_elapsed) == GcAction::Unclaim,
{
}

/// Liveness partner of `Retry`: a writer whose create won, or that finds no claim, proceeds.
pub proof fn lemma_a_writer_without_a_claim_proceeds()
    ensures
        upload_verdict_spec(true, Slot::Claimed) == DedupVerdict::Proceed,
        upload_verdict_spec(false, Slot::Free) == DedupVerdict::Proceed,
{
}

/// Fairness axiom `writers_finish`: an in-flight writer takes its next step (check, publish, release); its pack is stored.
pub open spec fn writers_finish(s: PS) -> bool {
    s.exists
}

/// Fairness axiom `successor_arrives`: a holder that died is superseded (a newer fence token on its volume, a later bless of its base,
/// which stamps a higher token into the base manifest) or its volume is gone. A bless that crashed and is never retried and whose base
/// is never removed is outside this axiom: its markers stay.
pub open spec fn successor_arrives(stamp: Option<(u64, u64)>, def: bool, token: (u64, u64)) -> bool {
    marker_reclaimable_spec(stamp, def, token)
}

pub open spec fn markers(s: PS) -> int {
    s.pm + s.pb + s.rl + s.dm + s.rm
}

/// Liveness: every marker leaves. A live writer's marker goes at its release (a writer that checked and proceeded publishes, then
/// releases); a dead writer's marker, once its holder is superseded or gone, becomes reclaimable and the next marker listing removes it.
pub proof fn lemma_every_marker_is_eventually_removed(s: PS, stamp: Option<(u64, u64)>, def: bool, token: (u64, u64), large: bool)
    requires
        inv(s),
        writers_finish(s),
    ensures
        s.rl > 0 ==> markers(step(s, Ev::WRelease)) == markers(s) - 1,
        s.pb > 0 ==> markers(step(step(s, Ev::WPublish), Ev::WRelease)) == markers(s) - 1,
        s.pm > 0 ==> step(s, Ev::WCheck { large }).pm == s.pm - 1,
        (s.dm > 0 && successor_arrives(stamp, def, token)) ==> step(s, Ev::WFence { from: Ph::Dm, stamp, def, token }).dm == s.dm - 1
            && step(s, Ev::WFence { from: Ph::Dm, stamp, def, token }).rm == s.rm + 1,
        s.gp == Gp::Claimed ==> step(s, Ev::GList).rm == 0,
{
}

/// Liveness partner of `Rollback` (a validator's completeness): a fork whose source is found at the version it read commits.
pub proof fn lemma_a_fork_of_an_unchanged_source_commits()
    ensures
        fork_verdict_spec(true, true) == ForkVerdict::Commit,
{
}

/// The grace (a tuning input): a kept pack's mark is void whichever root names it.
pub proof fn lemma_a_kept_pack_loses_its_mark(in_manifest: bool, in_snapshot: bool)
    requires
        in_manifest || in_snapshot,
    ensures
        revive_spec(in_manifest, in_snapshot, true),
{
}

} // verus!
