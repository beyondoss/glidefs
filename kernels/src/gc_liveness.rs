//! Theorem G: no pack is deleted while any reachable manifest, snapshot, fork or in-flight publish names it; and a pack no root names is
//! reclaimed. No clock, any grace (`--grace-period 0` included), any number of collectors interleaved in any way. The decisions are kernel
//! fns called verbatim by the collector (`cli::gc::reconcile_prefix`), the pack upload (`ContentStore::stream_chunk_pack`) and the fork
//! (`ExportRouter::create_export`); the model below calls their specs.
//!
//! The protocol (one pack, the objects it concerns):
//!
//! * **The pending-publish marker** `{pack}.pack.{volume}@{gen}.{lease}.mk`. A writer creates it BEFORE it uploads the pack (fresh,
//!   dedup hit or multipart alike) and removes it only after the volume manifest naming the pack is published. A pack with a marker is not
//!   deleted. A dead writer's marker is reclaimed only when its holder cannot publish any more: the volume's manifest carries a newer fence
//!   token, or the volume is gone ([`marker_reclaimable`]); no time. Axiom `E-fence`: a publisher superseded by a newer holder, or whose
//!   volume is purged, cannot publish a manifest.
//! * **The claim** `{pack}.pack.claim.{token}`: each collector pass creates its OWN claim (its token from the collector lease is unique), so
//!   collectors never contend and never remove each other's claims ([`claim_removable`]: only the owner, after its delete or on abandon).
//!   A writer that finds ANY claim on a pack key, whether the pack already existed or its own create won, does not use that key: it writes
//!   the pack under a fresh id ([`upload_verdict`]). Marker down, then claims listed; claim down, then markers listed: one sees the other.
//! * **The order of a pass.** List the packs; scan every snapshot, then every manifest ([`scan_after`]) to pick the unnamed ones
//!   ([`gc_action`]); claim each (own claim); list its markers; scan the snapshots then the manifests AGAIN; delete only if the own claim
//!   stands, no marker blocks, nothing names the pack and every root was read ([`delete_decision`]); then drop the own claim. The first
//!   scan only chooses what to claim; safety rests on the second. A collector paused between its claim and its delete still holds the key:
//!   nobody removes its claim, so no writer revives the key meanwhile and its late delete finds nothing named. The collector lease only
//!   makes tokens unique and orders work (liveness); safety does not read it.
//! * **Forks.** A fork reads its source, PUTs the child manifest, and re-reads the source; it commits only if the source is still found at
//!   the version it read ([`fork_verdict`]), else rolls the child back. Snapshots scanned first, manifests last.
//! * **Fail closed.** A root that cannot be read makes the scan incomplete: nothing is deleted.
//!
//! * [`thm_g_no_named_pack_is_deleted`]: along every sequence of events of ANY number of collectors (`PS::cols`, a map from token to pass)
//!   interleaved arbitrarily, with writers, fences, forks, snapshot and manifest drops and crashes, and with a collector's decision to
//!   delete and its DELETE two separate events, every pack a manifest, a snapshot, a committed fork child or an in-flight publish names is
//!   in the store.
//! * Liveness (leaks are in scope): a marker whose holder is superseded or gone is reclaimed ([`lemma_every_marker_is_eventually_removed`]);
//!   a pack no root names with no blocking marker is deleted within two passes
//!   ([`lemma_an_unnamed_pack_is_reclaimed_within_two_passes`], under `grace_fairness`); a claim a crashed collector left retires its pack
//!   key (writers use fresh ids) and blocks no collector.
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red): `mut_g1_today` (a writer uses a claimed key),
//! `mut_delete_ignores_marker`, `mut_delete_without_claim`, `mut_delete_ignores_snapshots`, `mut_drops_older_claim` (a newer collector
//! drops an older collector's claim), `mut_clears_stale_claim` (it drops it after its own delete: the proposed reclaim of a crashed
//! collector's claims), `mut_g2_today` (exec body only), `mut_g3_no_recheck`, `mut_g3_manifests_first`,
//! `mut_g4_skip_unreadable`, `mut_never_claims`, `mut_marker_never_reclaimed`, `mut_unpublish_removes_foreign` (an operator removes a committed holder's markers and claims) and `mut_fence_committed` (an abandon fences a committed holder: `o_inv`), `mut_lease_reuses_token` and `mut_lease_overwrites` (the lease's token not above what was read; its write not conditional),
//! `mut_check_ignores_verdict` (the writer's step proceeds past a claim:
//! `writer_step`, the kernel the upload, the layer bless and the model's writers all take), `mut_failed_keeps_marker`, `mut_giveup_keeps_marker` and `mut_release_keeps_marker`
//! (the liveness partners: a failed upload and a release leave their marker behind).

#[cfg(verus_only)]
use crate::pack_liveness::verdict_spec;
use crate::manifest_publish::Mode;
use crate::pack_liveness::{pack_verdict, Verdict};
use vstd::prelude::*;

verus! {

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Slot {
    Free,
    /// Some collector's claim stands on the pack key.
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
    /// Named by nothing, grace elapsed, no blocking marker: claim it.
    Claim,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UploadVerdict {
    /// No claim stands on the key: the pack stays until our manifest names it.
    Proceed,
    /// A claim stands: remove our marker and write the pack under a fresh id.
    FreshId,
    /// Every id tried was claimed.
    GiveUp,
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
    /// Drop the own claim, delete nothing.
    Release,
}

// ---- The decisions ----

/// What the object a pass collects is: a chunk pack (roots: every snapshot, then every manifest) or a blob of an export's `oci/` tree
/// (one root class: the OCI manifests; it has no snapshots). Both run THIS protocol: the writer's marker then its claim check, the
/// collector's claim, marker listing, scan of its roots in [`scan_after`]'s order and [`delete_decision`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Pack,
    Blob,
}

/// The class a pass over a `kind` object scans after `prev` (`None`: before any); `None` result: the scans are done.
pub open spec fn scan_after_spec(kind: Kind, prev: Option<Root>) -> Option<Root> {
    match kind {
        Kind::Pack => if cfg!(feature = "mut_g3_manifests_first") {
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
        },
        // Today (`mut_oci11_blob_scan_skips_manifests`): the pass reads no root, so every blob looks unnamed.
        Kind::Blob => if cfg!(feature = "mut_oci11_blob_scan_skips_manifests") {
            None
        } else {
            match prev {
                Some(Root::Manifests) => None,
                _ => Some(Root::Manifests),
            }
        },
    }
}

pub fn scan_after(kind: Kind, prev: Option<Root>) -> (r: Option<Root>)
    ensures
        r == scan_after_spec(kind, prev),
{
    match kind {
        Kind::Pack => if cfg!(feature = "mut_g3_manifests_first") {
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
        },
        Kind::Blob => if cfg!(feature = "mut_oci11_blob_scan_skips_manifests") {
            None
        } else {
            match prev {
                Some(Root::Manifests) => None,
                _ => Some(Root::Manifests),
            }
        },
    }
}

/// `complete`: every root was read. `blocked`: a marker that is not reclaimable names the pack. `marked`: a dead mark exists.
/// `grace_elapsed`: the mark is older than the grace (a tuning input: safety does not depend on it).
pub open spec fn action_spec(in_manifest: bool, in_snapshot: bool, complete: bool, blocked: bool, marked: bool, grace_elapsed: bool) -> GcAction {
    if !complete && !cfg!(feature = "mut_g4_skip_unreadable") {
        GcAction::Hold
    } else {
        match verdict_spec(in_manifest, in_snapshot, grace_elapsed) {
            Verdict::Keep => GcAction::Keep,
            Verdict::Wait => if marked {
                GcAction::Wait
            } else {
                GcAction::Mark
            },
            Verdict::Reclaim => if blocked || cfg!(feature = "mut_never_claims") {
                GcAction::Wait
            } else {
                GcAction::Claim
            },
        }
    }
}

/// The collector's whole first-scan decision for a listed pack; the three booleans of [`pack_verdict`] are its inputs.
pub fn gc_action(in_manifest: bool, in_snapshot: bool, complete: bool, blocked: bool, marked: bool, grace_elapsed: bool) -> (a: GcAction)
    ensures
        a == action_spec(in_manifest, in_snapshot, complete, blocked, marked, grace_elapsed),
{
    if !complete && !cfg!(feature = "mut_g4_skip_unreadable") {
        GcAction::Hold
    } else {
        match pack_verdict(in_manifest, in_snapshot, grace_elapsed) {
            Verdict::Keep => GcAction::Keep,
            Verdict::Wait => if marked {
                GcAction::Wait
            } else {
                GcAction::Mark
            },
            Verdict::Reclaim => if blocked || cfg!(feature = "mut_never_claims") {
                GcAction::Wait
            } else {
                GcAction::Claim
            },
        }
    }
}

/// The first-scan decision of a pass whose scan reads every root or fails whole, and whose markers are listed only after its claim: the layer
/// pool (`reconcile_layers`: an unreadable descriptor aborts the pass, so no pack-style `complete` flag exists, and the marker listing comes after
/// the claim). It is [`gc_action`] with those two facts, and takes what such a pass has: whether a descriptor names the layer, whether it carries a
/// dead mark, whether the grace has elapsed.
pub open spec fn layer_action_spec(named: bool, marked: bool, grace_elapsed: bool) -> GcAction {
    action_spec(named, false, true, false, marked, grace_elapsed)
}

pub fn layer_action(named: bool, marked: bool, grace_elapsed: bool) -> (a: GcAction)
    ensures
        a == layer_action_spec(named, marked, grace_elapsed),
{
    gc_action(named, false, true, false, marked, grace_elapsed)
}

/// The delete decision, after the claim, the marker listing and the second scan. `claimed`: this pass's own claim stands.
pub open spec fn delete_decision_spec(claimed: bool, blocking: bool, in_manifest: bool, in_snapshot: bool, complete: bool) -> FinalAction {
    if (claimed || cfg!(feature = "mut_delete_without_claim")) && (!blocking || cfg!(feature = "mut_delete_ignores_marker")) && !in_manifest
        && (!in_snapshot || cfg!(feature = "mut_delete_ignores_snapshots")) && (complete || cfg!(feature = "mut_g4_skip_unreadable")) {
        FinalAction::Delete
    } else {
        FinalAction::Release
    }
}

#[allow(clippy::match_like_matches_macro)]
pub fn delete_decision(claimed: bool, blocking: bool, in_manifest: bool, in_snapshot: bool, complete: bool) -> (r: FinalAction)
    ensures
        r == delete_decision_spec(claimed, blocking, in_manifest, in_snapshot, complete),
{
    if (claimed || cfg!(feature = "mut_delete_without_claim")) && (!blocking || cfg!(feature = "mut_delete_ignores_marker")) && !in_manifest
        && (!in_snapshot || cfg!(feature = "mut_delete_ignores_snapshots")) && (complete || cfg!(feature = "mut_g4_skip_unreadable")) {
        FinalAction::Delete
    } else {
        FinalAction::Release
    }
}

/// Whether the collector with token `who` may remove the claim owned by token `owner`: only its owner (after its delete or on abandon).
/// `after_own_delete`: `who` has itself deleted the pack under its own claim. The mutants: `mut_drops_older_claim` lets any newer collector
/// drop an older collector's claim; `mut_clears_stale_claim` lets a newer one do it after its own delete (the rule that was proposed for
/// reclaiming a crashed collector's claims: unsafe, a paused collector still holds an unchecked decision to delete).
pub open spec fn claim_removable_spec(owner: int, who: int, after_own_delete: bool) -> bool {
    owner == who || (cfg!(feature = "mut_drops_older_claim") && owner < who)
        || (cfg!(feature = "mut_clears_stale_claim") && owner < who && after_own_delete)
}

pub fn claim_removable(owner: u64, who: u64, after_own_delete: bool) -> (r: bool)
    ensures
        r == claim_removable_spec(owner as int, who as int, after_own_delete),
{
    owner == who || (cfg!(feature = "mut_drops_older_claim") && owner < who)
        || (cfg!(feature = "mut_clears_stale_claim") && owner < who && after_own_delete)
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

/// A writer's upload of a pack, its marker down, after it listed the claims on the key (whether the pack existed or its create won).
/// `attempt`: how many ids it has tried; `max`: how many it may.
pub open spec fn upload_verdict_spec(claim: Slot, attempt: int, max: int) -> UploadVerdict {
    if claim == Slot::Free || cfg!(feature = "mut_g1_today") {
        UploadVerdict::Proceed
    } else if attempt + 1 < max {
        UploadVerdict::FreshId
    } else {
        UploadVerdict::GiveUp
    }
}

#[allow(clippy::match_like_matches_macro)]
pub fn upload_verdict(claim: Slot, attempt: u32, max: u32) -> (v: UploadVerdict)
    ensures
        v == upload_verdict_spec(claim, attempt as int, max as int),
{
    let free = match claim {
        Slot::Free => true,
        _ => false,
    };
    if free || cfg!(feature = "mut_g1_today") {
        UploadVerdict::Proceed
    } else if attempt < u32::MAX && attempt + 1 < max {
        UploadVerdict::FreshId
    } else {
        UploadVerdict::GiveUp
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

// ---- A writer's marker: its steps, as the pack upload and the layer bless take them and as the model below moves its writers ----

/// What a step does to the writer's own pending-publish marker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MarkAct {
    /// Put it (its key carries the writer's token: nobody else addresses it).
    Put,
    /// Remove it.
    Remove,
    /// Leave it.
    Hold,
}

/// What happens to a writer: its marker goes down; its upload ends in a verdict (or fails: the upload or the claim listing); the manifest
/// naming its pack is stored; the marker is released.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WEv {
    Mark,
    Checked(UploadVerdict),
    Failed,
    /// The bless or the pass commits its owner record (`owner_record::commit`) just before the publish.
    Committed,
    Published,
    Released,
    /// The publish ends without its manifest (it failed after the pack was stored): the writer removes its marker.
    GaveUp,
}

/// Where the writer goes (`None`: it has no marker, before its first step or after its last) and what it does to its marker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WStep {
    pub to: Option<Ph>,
    pub act: MarkAct,
}

/// A writer's step. `from`: where it is (`None`: no marker). A step that does not apply where the writer is leaves it and its marker alone.
/// The marker goes down BEFORE the upload; a verdict that turns the upload away, or a failure, removes it at once (a marker left behind
/// blocks the collector from the pack for good); a proceeding upload keeps it until the manifest naming the pack is stored, then it is
/// released.
pub open spec fn writer_step_spec(from: Option<Ph>, ev: WEv) -> WStep {
    match (from, ev) {
        (None, WEv::Mark) => WStep { to: Some(Ph::Pm), act: MarkAct::Put },
        (Some(Ph::Pm), WEv::Checked(v)) => if v == UploadVerdict::Proceed || cfg!(feature = "mut_check_ignores_verdict") {
            WStep { to: Some(Ph::Pub), act: MarkAct::Hold }
        } else {
            WStep { to: None, act: MarkAct::Remove }
        },
        (Some(Ph::Pm), WEv::Failed) => if cfg!(feature = "mut_failed_keeps_marker") {
            WStep { to: Some(Ph::Pm), act: MarkAct::Hold }
        } else {
            WStep { to: None, act: MarkAct::Remove }
        },
        (Some(Ph::Pub), WEv::Committed) => WStep { to: Some(Ph::Cm), act: MarkAct::Hold },
        (Some(Ph::Cm), WEv::Published) => WStep { to: Some(Ph::Rel), act: MarkAct::Hold },
        (Some(Ph::Rel), WEv::Released) => if cfg!(feature = "mut_release_keeps_marker") {
            WStep { to: Some(Ph::Rel), act: MarkAct::Hold }
        } else {
            WStep { to: None, act: MarkAct::Remove }
        },
        (Some(Ph::Pub), WEv::GaveUp) => if cfg!(feature = "mut_giveup_keeps_marker") {
            WStep { to: Some(Ph::Pub), act: MarkAct::Hold }
        } else {
            WStep { to: None, act: MarkAct::Remove }
        },
        (Some(Ph::Cm), WEv::GaveUp) => WStep { to: None, act: MarkAct::Remove },
        _ => WStep { to: from, act: MarkAct::Hold },
    }
}

pub fn writer_step(from: Option<Ph>, ev: WEv) -> (r: WStep)
    ensures
        r == writer_step_spec(from, ev),
{
    match (from, ev) {
        (None, WEv::Mark) => WStep { to: Some(Ph::Pm), act: MarkAct::Put },
        (Some(Ph::Pm), WEv::Checked(v)) => {
            let proceeds = match v {
                UploadVerdict::Proceed => true,
                _ => false,
            };
            if proceeds || cfg!(feature = "mut_check_ignores_verdict") {
                WStep { to: Some(Ph::Pub), act: MarkAct::Hold }
            } else {
                WStep { to: None, act: MarkAct::Remove }
            }
        },
        (Some(Ph::Pm), WEv::Failed) => if cfg!(feature = "mut_failed_keeps_marker") {
            WStep { to: Some(Ph::Pm), act: MarkAct::Hold }
        } else {
            WStep { to: None, act: MarkAct::Remove }
        },
        (Some(Ph::Pub), WEv::Committed) => WStep { to: Some(Ph::Cm), act: MarkAct::Hold },
        (Some(Ph::Cm), WEv::Published) => WStep { to: Some(Ph::Rel), act: MarkAct::Hold },
        (Some(Ph::Rel), WEv::Released) => if cfg!(feature = "mut_release_keeps_marker") {
            WStep { to: Some(Ph::Rel), act: MarkAct::Hold }
        } else {
            WStep { to: None, act: MarkAct::Remove }
        },
        (Some(Ph::Pub), WEv::GaveUp) => if cfg!(feature = "mut_giveup_keeps_marker") {
            WStep { to: Some(Ph::Pub), act: MarkAct::Hold }
        } else {
            WStep { to: None, act: MarkAct::Remove }
        },
        (Some(Ph::Cm), WEv::GaveUp) => WStep { to: None, act: MarkAct::Remove },
        _ => WStep { to: from, act: MarkAct::Hold },
    }
}

// ---- The collector lease: a counter, advanced by a conditional PUT ----

/// What a collector read at its lease key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaseRead {
    /// No lease object yet.
    Absent,
    /// The counter's value.
    Counter(u64),
    /// The object is there and is not a counter: nothing can be said of the tokens issued before it.
    Unreadable,
}

/// The token the collector takes and how it writes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeaseNext {
    pub token: u64,
    pub mode: Mode,
}

/// The next lease: one past the counter read, written only if the counter is still what was read (`If-Match`), or created if there was none
/// (`If-None-Match`): a write that loses to another collector's fails and the collector reads again, so two collectors never hold one
/// token. `None`: no token can be issued (an unreadable counter, or one that cannot rise): the collector stops (fail closed).
pub open spec fn lease_next_spec(r: LeaseRead) -> Option<LeaseNext> {
    match r {
        LeaseRead::Absent => Some(LeaseNext { token: 1, mode: Mode::CreateOnly }),
        LeaseRead::Counter(n) => if n < u64::MAX {
            Some(LeaseNext {
                token: if cfg!(feature = "mut_lease_reuses_token") { n } else { (n + 1) as u64 },
                mode: if cfg!(feature = "mut_lease_overwrites") { Mode::Overwrite } else { Mode::Conditional },
            })
        } else {
            None
        },
        LeaseRead::Unreadable => None,
    }
}

pub fn lease_next(r: LeaseRead) -> (n: Option<LeaseNext>)
    ensures
        n == lease_next_spec(r),
{
    match r {
        LeaseRead::Absent => Some(LeaseNext { token: 1, mode: Mode::CreateOnly }),
        LeaseRead::Counter(c) => if c < u64::MAX {
            Some(LeaseNext {
                token: if cfg!(feature = "mut_lease_reuses_token") { c } else { c + 1 },
                mode: if cfg!(feature = "mut_lease_overwrites") { Mode::Overwrite } else { Mode::Conditional },
            })
        } else {
            None
        },
        LeaseRead::Unreadable => None,
    }
}

/// The lease's safety (what the model's "a collector's token is unique" rests on): the token is above the counter read and the write that
/// takes it is conditional on that read, so a second collector that read the same counter loses its write and reads the new one.
pub proof fn lemma_a_lease_token_is_above_what_was_read(n: u64)
    requires
        n < u64::MAX,
    ensures
        lease_next_spec(LeaseRead::Counter(n)) == Some(LeaseNext { token: (n + 1) as u64, mode: Mode::Conditional }),
        lease_next_spec(LeaseRead::Absent) == Some(LeaseNext { token: 1u64, mode: Mode::CreateOnly }),
{
}

/// Liveness partner of the refusal: a counter that can rise, or no lease yet, always yields a token.
pub proof fn lemma_a_readable_lease_yields_a_token(r: LeaseRead)
    requires
        r != LeaseRead::Unreadable,
        r != LeaseRead::Counter(u64::MAX),
    ensures
        lease_next_spec(r) is Some,
{
}

// ---- The owner record: fence, then clear ----

/// The record of one token (a bless's or a collector's, its lease token): the one object its commit and an operator's abandon both write,
/// by compare-and-swap, so exactly one of them wins.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Owner {
    /// No record (the holder never wrote it, or it is gone).
    Absent,
    /// The holder runs and has not committed: its publish (a bless) or its deletes (a collector) have not begun.
    Held,
    /// The holder committed: its publish or its deletes may land.
    Committed,
    /// An operator fenced it: it can never commit.
    Fenced,
}

/// What to write to the record, and how: `Create` (only if absent), `Update` (only if it is still what was read), or nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OwnerWrite {
    Create(Owner),
    Update(Owner),
    /// Nothing to write: it already says what is wanted.
    Already,
    /// Refused.
    Refuse,
}

/// A holder starts: it creates its record `Held` (create-only). A record already there (a fence that came first) refuses it.
pub open spec fn start_verdict_spec(o: Owner) -> OwnerWrite {
    match o {
        Owner::Absent => OwnerWrite::Create(Owner::Held),
        _ => OwnerWrite::Refuse,
    }
}

pub fn start_verdict(o: Owner) -> (w: OwnerWrite)
    ensures
        w == start_verdict_spec(o),
{
    match o {
        Owner::Absent => OwnerWrite::Create(Owner::Held),
        _ => OwnerWrite::Refuse,
    }
}

/// A holder commits (before the publish or the deletes it guards): only from `Held`, by `Update`. A fenced or missing record refuses it, and
/// it does nothing.
pub open spec fn commit_verdict_spec(o: Owner) -> OwnerWrite {
    match o {
        Owner::Held => OwnerWrite::Update(Owner::Committed),
        Owner::Committed => OwnerWrite::Already,
        _ => OwnerWrite::Refuse,
    }
}

pub fn commit_verdict(o: Owner) -> (w: OwnerWrite)
    ensures
        w == commit_verdict_spec(o),
{
    match o {
        Owner::Held => OwnerWrite::Update(Owner::Committed),
        Owner::Committed => OwnerWrite::Already,
        _ => OwnerWrite::Refuse,
    }
}

/// An operator's abandon fences a holder: a missing record is created `Fenced`, a `Held` one updated to it, a `Fenced` one is already. A
/// `Committed` one is refused: its publish or deletes may be in flight, and nothing here says they are not.
pub open spec fn fence_verdict_spec(o: Owner) -> OwnerWrite {
    match o {
        Owner::Absent => OwnerWrite::Create(Owner::Fenced),
        Owner::Held => OwnerWrite::Update(Owner::Fenced),
        Owner::Fenced => OwnerWrite::Already,
        Owner::Committed => if cfg!(feature = "mut_fence_committed") { OwnerWrite::Update(Owner::Fenced) } else { OwnerWrite::Refuse },
    }
}

pub fn fence_verdict(o: Owner) -> (w: OwnerWrite)
    ensures
        w == fence_verdict_spec(o),
{
    match o {
        Owner::Absent => OwnerWrite::Create(Owner::Fenced),
        Owner::Held => OwnerWrite::Update(Owner::Fenced),
        Owner::Fenced => OwnerWrite::Already,
        Owner::Committed => if cfg!(feature = "mut_fence_committed") { OwnerWrite::Update(Owner::Fenced) } else { OwnerWrite::Refuse },
    }
}

/// Whether the markers and claims of the token whose record is `o` may be removed by an operator: only once it is `Fenced` (it can never
/// commit, so its publish or its deletes can never land). `mut_unpublish_removes_foreign`: the operator removes them on its own word, whatever
/// the record says.
pub open spec fn removable_spec(o: Owner) -> bool {
    o == Owner::Fenced || cfg!(feature = "mut_unpublish_removes_foreign")
}

pub fn removable(o: Owner) -> (r: bool)
    ensures
        r == removable_spec(o),
{
    let fenced = match o {
        Owner::Fenced => true,
        _ => false,
    };
    fenced || cfg!(feature = "mut_unpublish_removes_foreign")
}

/// The record after a write that won.
pub open spec fn written(o: Owner, w: OwnerWrite) -> Owner {
    match w {
        OwnerWrite::Create(n) => if o == Owner::Absent { n } else { o },
        OwnerWrite::Update(n) => if o != Owner::Absent { n } else { o },
        _ => o,
    }
}

/// Events of one token's holder and the operator. `Effect`: the holder's publish or delete lands.
pub enum OEv {
    Start,
    Commit,
    Effect,
    Fence,
    Clear,
}

pub struct OState {
    pub rec: Owner,
    pub effect_done: bool,
    pub cleared: bool,
}

pub open spec fn o_enabled(s: OState, e: OEv) -> bool {
    match e {
        OEv::Start => true,
        OEv::Commit => true,
        // The holder acts only on a record it committed.
        OEv::Effect => s.rec == Owner::Committed,
        OEv::Fence => true,
        // The operator clears only what the kernel says may go.
        OEv::Clear => removable_spec(s.rec),
    }
}

pub open spec fn o_step(s: OState, e: OEv) -> OState {
    match e {
        OEv::Start => OState { rec: written(s.rec, start_verdict_spec(s.rec)), ..s },
        OEv::Commit => OState { rec: written(s.rec, commit_verdict_spec(s.rec)), ..s },
        OEv::Effect => OState { effect_done: true, ..s },
        OEv::Fence => OState { rec: written(s.rec, fence_verdict_spec(s.rec)), ..s },
        OEv::Clear => OState { cleared: true, ..s },
    }
}

/// Safety: a record that was ever `Committed` is never `Fenced` (and the reverse), so once the operator has cleared a token's markers
/// and claims, its holder's publish or deletes have not landed and never will: `Effect` needs `Committed`, and a `Fenced` record is never
/// `Committed` again.
pub open spec fn o_inv(s: OState) -> bool {
    &&& s.cleared ==> s.rec == Owner::Fenced && !s.effect_done
    &&& s.effect_done ==> s.rec == Owner::Committed
}

pub proof fn lemma_no_publish_after_clear(s: OState, e: OEv)
    requires
        o_inv(s),
        o_enabled(s, e),
    ensures
        o_inv(o_step(s, e)),
{
}

pub proof fn lemma_the_empty_state_is_safe()
    ensures
        o_inv(OState { rec: Owner::Absent, effect_done: false, cleared: false }),
{
}

/// Liveness partners of the refusals: an abandon of a holder that has not committed fences it and then may clear (whatever the record held
/// or lacked), a holder that starts commits and then may act, and a fenced record clears.
pub proof fn lemma_an_uncommitted_holder_is_fenced_and_cleared(o: Owner)
    requires
        o != Owner::Committed,
    ensures
        fence_verdict_spec(o) != OwnerWrite::Refuse,
        removable_spec(written(o, fence_verdict_spec(o))),
{
}

pub proof fn lemma_a_started_holder_commits()
    ensures
        start_verdict_spec(Owner::Absent) == OwnerWrite::Create(Owner::Held),
        commit_verdict_spec(Owner::Held) == OwnerWrite::Update(Owner::Committed),
        written(Owner::Absent, start_verdict_spec(Owner::Absent)) == Owner::Held,
        written(Owner::Held, commit_verdict_spec(Owner::Held)) == Owner::Committed,
        o_enabled(OState { rec: Owner::Committed, effect_done: false, cleared: false }, OEv::Effect),
{
}

// ---- The model: one pack, the roots that may name it, markers, one fork, two collectors, writers ----

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForkSt {
    Idle,
    Read,
    Put,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Gp {
    Idle,
    /// The own claim is down, the markers not yet listed.
    Claimed,
    /// Scanning (after the marker listing): the class scanned last.
    Scan(Option<Root>),
    /// The decision is Delete; the DELETE is not yet issued.
    Pending,
    /// The pack is deleted, the own claim not yet dropped.
    Deleted,
}

/// Where a writer is, for the events that move one writer out of its place.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ph {
    Pm,
    Pub,
    Rel,
    Dm,
    /// Committed: its publish may land.
    Cm,
    /// Dead after its commit: its publish may have landed or be in flight.
    Dc,
    /// Fenced by an operator: it can never commit; its marker stands until the operator removes it.
    Fe,
    /// In flight with no marker: the marker was removed under a holder that can still publish (reached only if `removable` admits a holder that is not fenced).
    Cu,
}

/// One collector's pass and its own claim on the pack key.
pub struct Col {
    pub gp: Gp,
    /// This collector's claim object stands on the pack key.
    pub claim: bool,
    pub blk: bool,
    pub os: bool,
    pub om: bool,
    pub complete: bool,
    /// An operator fenced this pass's owner record: it can never commit its deletes.
    pub fenced: bool,
    /// It committed its owner record (its deletes may land); the record stays committed.
    pub committed: bool,
}

pub struct PS {
    /// A pack or a blob of an `oci/` tree: the same steps, the roots of [`scan_after_spec`].
    pub kind: Kind,
    pub exists: bool,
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
    /// A committed fork child's manifest names it.
    pub child: bool,
    /// Writers by place; each has exactly one marker. `rm`: markers of writers that cannot publish, not yet reclaimed.
    pub pm: int,
    pub pb: int,
    pub rl: int,
    pub dm: int,
    pub cm: int,
    pub dc: int,
    pub fe: int,
    pub cu: int,
    pub rm: int,
    /// Every collector's pass, by token (any number; a token with no entry is a collector not yet started).
    pub cols: Map<int, Col>,
}

pub enum Ev {
    WMark,
    WCheck { large: bool },
    /// The upload or the claim listing failed: the writer removes its marker.
    WFail,
    /// A publish ends without its manifest: the writer removes its marker.
    WGiveUp { from: Ph },
    /// The bless commits its owner record before it publishes.
    WCommit,
    /// An operator fences a writer's owner record (`fence_verdict`): it can never commit.
    WOFence { from: Ph },
    /// An operator removes a writer's marker, if `removable` admits its record.
    WOClear { from: Ph },
    /// An operator fences a collector's pass record.
    OFence { w: int },
    /// An operator removes a collector's claim, if `removable` admits its record.
    OClear { w: int },
    WPublish,
    WRelease,
    WAbandon { from: Ph },
    WFence { from: Ph, stamp: Option<(u64, u64)>, def: bool, token: (u64, u64) },
    WUnname,
    SrcDrop,
    /// The source object is rewritten (a new version), still naming the pack or not.
    SrcRewrite { keep: bool },
    SnapDrop,
    ForkRead,
    ForkPut,
    ForkRecheck,
    ChildDrop,
    GClaim { w: int },
    GList { w: int },
    GObs { w: int, readable: bool },
    GFinal { w: int },
    /// The decided delete is carried out (no look at anything since the decision).
    GDelete { w: int },
    GClear { w: int },
    GCrash { w: int },
    /// Collector `w` tries to remove `victim`'s claim.
    GDrop { w: int, victim: int },
}

pub open spec fn new_col() -> Col {
    Col { gp: Gp::Idle, claim: false, blk: false, os: false, om: false, complete: true, fenced: false, committed: false }
}

pub open spec fn init_state(kind: Kind, src_snap: bool) -> PS {
    PS {
        kind,
        exists: false,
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
        cm: 0,
        dc: 0,
        fe: 0,
        cu: 0,
        rm: 0,
        cols: Map::empty(),
    }
}

pub open spec fn col(s: PS, w: int) -> Col {
    if s.cols.dom().contains(w) {
        s.cols[w]
    } else {
        new_col()
    }
}

pub open spec fn with_col(s: PS, w: int, c: Col) -> PS {
    PS { cols: s.cols.insert(w, c), ..s }
}

/// Some collector's claim stands on the pack key.
pub open spec fn any_claim(s: PS) -> bool {
    exists|w: int| #[trigger] col(s, w).claim
}

pub open spec fn count(s: PS, from: Ph) -> int {
    match from {
        Ph::Pm => s.pm,
        Ph::Pub => s.pb,
        Ph::Rel => s.rl,
        Ph::Dm => s.dm,
        Ph::Cm => s.cm,
        Ph::Dc => s.dc,
        Ph::Fe => s.fe,
        Ph::Cu => s.cu,
    }
}

pub open spec fn take(s: PS, from: Ph) -> PS {
    match from {
        Ph::Pm => PS { pm: s.pm - 1, ..s },
        Ph::Pub => PS { pb: s.pb - 1, ..s },
        Ph::Rel => PS { rl: s.rl - 1, ..s },
        Ph::Dm => PS { dm: s.dm - 1, ..s },
        Ph::Cm => PS { cm: s.cm - 1, ..s },
        Ph::Dc => PS { dc: s.dc - 1, ..s },
        Ph::Fe => PS { fe: s.fe - 1, ..s },
        Ph::Cu => PS { cu: s.cu - 1, ..s },
    }
}

/// A writer is at `from` (`None`: not yet started).
pub open spec fn has_writer(s: PS, from: Option<Ph>) -> bool {
    match from {
        Some(p) => count(s, p) > 0,
        None => true,
    }
}

/// One writer moves from `from` to `to` (`None`: no marker any more).
pub open spec fn move_writer(s: PS, from: Option<Ph>, to: Option<Ph>) -> PS {
    let s1 = match from {
        Some(p) => take(s, p),
        None => s,
    };
    match to {
        Some(Ph::Pm) => PS { pm: s1.pm + 1, ..s1 },
        Some(Ph::Pub) => PS { pb: s1.pb + 1, ..s1 },
        Some(Ph::Rel) => PS { rl: s1.rl + 1, ..s1 },
        Some(Ph::Dm) => PS { dm: s1.dm + 1, ..s1 },
        Some(Ph::Cm) => PS { cm: s1.cm + 1, ..s1 },
        Some(Ph::Dc) => PS { dc: s1.dc + 1, ..s1 },
        Some(Ph::Fe) => PS { fe: s1.fe + 1, ..s1 },
        Some(Ph::Cu) => PS { cu: s1.cu + 1, ..s1 },
        None => s1,
    }
}

/// The owner record a writer at `from` holds: the bless that started it (`Pm`, `Pub`, and a holder dead before its commit); the bless that
/// committed it (`Cm`, `Rel`, and a holder dead after its commit); the operator's fence (`Fe`).
pub open spec fn owner_of(from: Ph) -> Owner {
    match from {
        Ph::Pm => Owner::Held,
        Ph::Pub => Owner::Held,
        Ph::Dm => Owner::Held,
        Ph::Cm => Owner::Committed,
        Ph::Rel => Owner::Committed,
        Ph::Dc => Owner::Committed,
        Ph::Fe => Owner::Fenced,
        Ph::Cu => Owner::Committed,
    }
}

/// The owner record of a collector's pass: fenced, committed, or held.
pub open spec fn col_owner(c: Col) -> Owner {
    if c.fenced {
        Owner::Fenced
    } else if c.committed {
        Owner::Committed
    } else {
        Owner::Held
    }
}

/// In-flight publishes: the pack is stored and a manifest naming it may land (committed or about to).
pub open spec fn inflight(s: PS) -> int {
    s.pb + s.cm + s.cu
}

/// A writer's event: where it goes is what `writer_step` (the kernel the pack upload and the layer bless call) says.
pub open spec fn writer_event(s: PS, from: Option<Ph>, ev: WEv) -> PS {
    if has_writer(s, from) {
        move_writer(s, from, writer_step_spec(from, ev).to)
    } else {
        s
    }
}

pub open spec fn step(s: PS, e: Ev) -> PS {
    match e {
        Ev::WMark => writer_event(s, None, WEv::Mark),
        // The writer lists the claims on the key after its marker (whether the pack existed or its create won).
        Ev::WCheck { large } => if s.pm > 0 {
            let created = !s.exists && !large;
            let claim = if any_claim(s) { Slot::Claimed } else { Slot::Free };
            let v = upload_verdict_spec(claim, 0, 8);
            let w = writer_event(s, Some(Ph::Pm), WEv::Checked(v));
            if v == UploadVerdict::Proceed {
                PS { exists: true, ..w }
            } else {
                // The key is retired for it; a pack it just created stays behind, unnamed, for a collector.
                PS { exists: s.exists || created, ..w }
            }
        } else {
            s
        },
        Ev::WFail => writer_event(s, Some(Ph::Pm), WEv::Failed),
        Ev::WGiveUp { from } => writer_event(s, Some(from), WEv::GaveUp),
        Ev::WCommit => writer_event(s, Some(Ph::Pub), WEv::Committed),
        Ev::WPublish => if s.cm > 0 && s.exists {
            PS { mnf: true, ..writer_event(s, Some(Ph::Cm), WEv::Published) }
        } else {
            s
        },
        // The operator's abandon, as production takes it: the fence verdict over the writer's owner record (`fence_verdict`), and the writer is
        // fenced when the record now says so; then the marker is removed only if `removable` admits the record. A committed writer is refused.
        Ev::WOFence { from } => if count(s, from) > 0 && written(owner_of(from), fence_verdict_spec(owner_of(from))) == Owner::Fenced && owner_of(from) != Owner::Fenced {
            move_writer(s, Some(from), Some(Ph::Fe))
        } else {
            s
        },
        Ev::WOClear { from } => if count(s, from) > 0 && removable_spec(owner_of(from)) {
            // A fenced writer is gone with its marker; a holder that can still publish (a mutant's) stays in flight with none.
            move_writer(s, Some(from), if from == Ph::Pub || from == Ph::Cm { Some(Ph::Cu) } else { None })
        } else {
            s
        },
        Ev::OFence { w } => {
            let c = col(s, w);
            if written(col_owner(c), fence_verdict_spec(col_owner(c))) == Owner::Fenced {
                with_col(s, w, Col { fenced: true, ..c })
            } else {
                s
            }
        },
        Ev::OClear { w } => if removable_spec(col_owner(col(s, w))) {
            with_col(s, w, Col { claim: false, ..col(s, w) })
        } else {
            s
        },
        Ev::WRelease => writer_event(s, Some(Ph::Rel), WEv::Released),
        // The holder dies: before its commit it is `Dm` (its record `held`), after it `Dc`; its marker stays.
        Ev::WAbandon { from } => if (from == Ph::Pm || from == Ph::Pub) && count(s, from) > 0 {
            move_writer(s, Some(from), Some(Ph::Dm))
        } else if (from == Ph::Cm || from == Ph::Rel) && count(s, from) > 0 {
            move_writer(s, Some(from), Some(Ph::Dc))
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
        // The first scan chose this pack; safety does not depend on why. The collector's claim is its own key: it always succeeds.
        Ev::GClaim { w } => if col(s, w).gp == Gp::Idle && s.exists {
            with_col(s, w, Col { gp: Gp::Claimed, claim: true, ..col(s, w) })
        } else {
            s
        },
        // The markers, listed after the claim; the reclaimable ones removed.
        Ev::GList { w } => if col(s, w).gp == Gp::Claimed {
            let c = Col { gp: Gp::Scan(None), blk: s.pm + s.pb + s.cm + s.rl + s.dm + s.dc + s.fe > 0, os: false, om: false, complete: true, ..col(s, w) };
            PS { rm: 0, ..with_col(s, w, c) }
        } else {
            s
        },
        Ev::GObs { w, readable } => match col(s, w).gp {
            Gp::Scan(prev) => match scan_after_spec(s.kind, prev) {
                Some(r) => with_col(s, w, Col {
                    gp: Gp::Scan(Some(r)),
                    os: if r == Root::Snapshots { readable && (s.snp || (s.src && s.src_snap)) } else { col(s, w).os },
                    om: if r == Root::Manifests {
                        readable && (s.mnf || s.child || s.fork == ForkSt::Put || (s.src && !s.src_snap))
                    } else {
                        col(s, w).om
                    },
                    complete: col(s, w).complete && readable,
                    ..col(s, w)
                }),
                None => s,
            },
            _ => s,
        },
        Ev::GFinal { w } => match col(s, w).gp {
            Gp::Scan(prev) => if scan_after_spec(s.kind, prev) == None::<Root> {
                let c = col(s, w);
                // The pass commits its owner record before it deletes: a fenced record refuses, and nothing is deleted.
                let d = delete_decision_spec(c.claim, c.blk, c.om, c.os, c.complete);
                let d2 = if d == FinalAction::Delete && commit_verdict_spec(col_owner(c)) == OwnerWrite::Refuse { FinalAction::Release } else { d };
                match d2 {
                    FinalAction::Delete => with_col(s, w, Col { gp: Gp::Pending, committed: true, ..c }),
                    FinalAction::Release => with_col(s, w, Col { gp: Gp::Idle, claim: !claim_removable_spec(w, w, false) && c.claim, ..c }),
                }
            } else {
                s
            },
            _ => s,
        },
        Ev::GDelete { w } => if col(s, w).gp == Gp::Pending {
            PS { exists: false, ..with_col(s, w, Col { gp: Gp::Deleted, ..col(s, w) }) }
        } else {
            s
        },
        Ev::GClear { w } => if col(s, w).gp == Gp::Deleted {
            with_col(s, w, Col { gp: Gp::Idle, claim: !claim_removable_spec(w, w, false) && col(s, w).claim, ..col(s, w) })
        } else {
            s
        },
        // The collector dies: its claim stays.
        Ev::GCrash { w } => with_col(s, w, Col { gp: Gp::Idle, ..col(s, w) }),
        // An owner drops its own claim only outside its pass (after its delete, or on abandon): its own code never drops it mid-pass.
        // `after_own_delete`: the dropper has itself deleted this pack under its own claim.
        Ev::GDrop { w, victim } => if col(s, victim).claim && claim_removable_spec(victim, w, col(s, w).gp == Gp::Deleted) && (w != victim || !pass(col(s, victim))) {
            with_col(s, victim, Col { claim: false, ..col(s, victim) })
        } else {
            s
        },
    }
}

/// Every pack a manifest, snapshot, committed fork child or in-flight publish names is in the store.
pub open spec fn no_named_pack_missing(s: PS) -> bool {
    (s.mnf || s.child || s.src || s.snp || inflight(s) > 0) ==> s.exists
}

pub open spec fn pass(c: Col) -> bool {
    match c.gp {
        Gp::Claimed => true,
        Gp::Scan(_) => true,
        Gp::Pending => true,
        _ => false,
    }
}

pub open spec fn scanning(c: Col) -> bool {
    match c.gp {
        Gp::Scan(_) => true,
        _ => false,
    }
}

pub open spec fn scanned_snapshots(c: Col) -> bool {
    match c.gp {
        Gp::Scan(p) => p == Some(Root::Snapshots) || p == Some(Root::Manifests),
        _ => false,
    }
}

pub open spec fn scanned_manifests(c: Col) -> bool {
    match c.gp {
        Gp::Scan(p) => p == Some(Root::Manifests),
        _ => false,
    }
}

/// What holds of one collector's pass whatever the other does: its own claim stands (nobody else removes it), so no writer gets past
/// its check, and what its clean scans found stays true.
pub open spec fn col_inv(s: PS, c: Col) -> bool {
    // A fenced pass can never commit, so it never deletes: none of what rests on its claim is needed. A pass that committed is not fenced.
    (c.fenced ==> !c.committed && c.gp != Gp::Pending)
    && (!c.fenced ==> col_inv_live(s, c))
}

pub open spec fn col_inv_live(s: PS, c: Col) -> bool {
    (pass(c) ==> c.claim)
    && (c.gp == Gp::Pending ==> c.committed)
    && (scanning(c) && !c.blk ==> inflight(s) == 0 && s.rl == 0)
    && (scanned_snapshots(c) && c.complete && !c.os ==> !(s.src && s.src_snap) && !s.snp)
    && (scanned_manifests(c) && c.complete && !c.om ==> !(s.src && !s.src_snap))
    && (scanned_manifests(c) && c.complete && !c.om && !c.os ==> !s.child)
    && (scanned_manifests(c) && c.complete && !c.om && !c.blk ==> !s.mnf)
    // The decision to delete, once taken, stays safe to carry out: nothing names the pack, nothing is in flight, and nothing can start.
    && (c.gp == Gp::Pending ==> !s.mnf && !s.child && !s.src && !s.snp && inflight(s) == 0 && c.claim)
}

pub open spec fn inv(s: PS) -> bool {
    // A blob has no snapshot and no fork: its only root class is the OCI manifests.
    (s.kind == Kind::Blob ==> !s.src && !s.snp && !s.src_snap && !s.child && s.fork == ForkSt::Idle)
    && no_named_pack_missing(s)
    && (s.snp ==> s.exists) && (s.src ==> s.sfound) && s.rv <= s.sv
    && (s.fork != ForkSt::Idle && s.sfound && s.sv == s.rv ==> s.src)
    && (s.fork == ForkSt::Put ==> (s.exists || !s.src))
    && s.pm >= 0 && s.pb >= 0 && s.rl >= 0 && s.dm >= 0 && s.rm >= 0 && s.cm >= 0 && s.dc >= 0 && s.fe >= 0
    // No holder is in flight with its marker removed: only a fenced holder's marker is removed (`removable`).
    && s.cu == 0
    && (forall|w: int| #[trigger] col_inv(s, col(s, w)))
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
    assert forall|w: int| #[trigger] col_inv(step(s, Ev::WMark), col(step(s, Ev::WMark), w)) by {
        assert(col_inv(s, col(s, w)));
    }
}

proof fn ev_wcheck(s: PS, large: bool)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::WCheck { large })),
{
    assert forall|w: int| #[trigger] col_inv(step(s, Ev::WCheck { large }), col(step(s, Ev::WCheck { large }), w)) by {
        assert(col_inv(s, col(s, w)));
    }
}

proof fn ev_wfail(s: PS)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::WFail)),
{
    assert forall|w: int| #[trigger] col_inv(step(s, Ev::WFail), col(step(s, Ev::WFail), w)) by {
        assert(col_inv(s, col(s, w)));
    }
}

proof fn ev_wgiveup(s: PS, from: Ph)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::WGiveUp { from })),
{
    assert forall|w: int| #[trigger] col_inv(step(s, Ev::WGiveUp { from }), col(step(s, Ev::WGiveUp { from }), w)) by {
        assert(col_inv(s, col(s, w)));
    }
}

proof fn ev_wcommit(s: PS)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::WCommit)),
{
    assert forall|w: int| #[trigger] col_inv(step(s, Ev::WCommit), col(step(s, Ev::WCommit), w)) by {
        assert(col_inv(s, col(s, w)));
    }
}

proof fn ev_wofence(s: PS, from: Ph)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::WOFence { from })),
{
    assert forall|w: int| #[trigger] col_inv(step(s, Ev::WOFence { from }), col(step(s, Ev::WOFence { from }), w)) by {
        assert(col_inv(s, col(s, w)));
    }
}

proof fn ev_woclear(s: PS, from: Ph)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::WOClear { from })),
{
    assert forall|w: int| #[trigger] col_inv(step(s, Ev::WOClear { from }), col(step(s, Ev::WOClear { from }), w)) by {
        assert(col_inv(s, col(s, w)));
    }
}

proof fn ev_ofence(s: PS, w: int)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::OFence { w })),
{
    let s2 = step(s, Ev::OFence { w });
    assert forall|w2: int| #[trigger] col_inv(s2, col(s2, w2)) by {
        assert(col_inv(s, col(s, w2)));
        assert(col_inv(s, col(s, w)));
        if w2 != w {
            assert(col(s2, w2) == col(s, w2));
        }
    }
}

proof fn ev_oclear(s: PS, w: int)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::OClear { w })),
{
    let s2 = step(s, Ev::OClear { w });
    assert forall|w2: int| #[trigger] col_inv(s2, col(s2, w2)) by {
        assert(col_inv(s, col(s, w2)));
        assert(col_inv(s, col(s, w)));
        if w2 != w {
            assert(col(s2, w2) == col(s, w2));
        }
    }
}

proof fn ev_wpublish(s: PS)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::WPublish)),
{
    assert forall|w: int| #[trigger] col_inv(step(s, Ev::WPublish), col(step(s, Ev::WPublish), w)) by {
        assert(col_inv(s, col(s, w)));
    }
}

proof fn ev_wrelease(s: PS)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::WRelease)),
{
    assert forall|w: int| #[trigger] col_inv(step(s, Ev::WRelease), col(step(s, Ev::WRelease), w)) by {
        assert(col_inv(s, col(s, w)));
    }
}

proof fn ev_wabandon(s: PS, from: Ph)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::WAbandon { from })),
{
    assert forall|w: int| #[trigger] col_inv(step(s, Ev::WAbandon { from }), col(step(s, Ev::WAbandon { from }), w)) by {
        assert(col_inv(s, col(s, w)));
    }
}

proof fn ev_wfence(s: PS, from: Ph, stamp: Option<(u64, u64)>, def: bool, token: (u64, u64))
    requires
        inv(s),
    ensures
        inv(step(s, Ev::WFence { from, stamp, def, token })),
{
    assert forall|w: int| #[trigger] col_inv(step(s, Ev::WFence { from, stamp, def, token }), col(step(s, Ev::WFence { from, stamp, def, token }), w)) by {
        assert(col_inv(s, col(s, w)));
    }
}

proof fn ev_wunname(s: PS)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::WUnname)),
{
    assert forall|w: int| #[trigger] col_inv(step(s, Ev::WUnname), col(step(s, Ev::WUnname), w)) by {
        assert(col_inv(s, col(s, w)));
    }
}

proof fn ev_srcdrop(s: PS)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::SrcDrop)),
{
    assert forall|w: int| #[trigger] col_inv(step(s, Ev::SrcDrop), col(step(s, Ev::SrcDrop), w)) by {
        assert(col_inv(s, col(s, w)));
    }
}

proof fn ev_srcrewrite(s: PS, keep: bool)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::SrcRewrite { keep })),
{
    assert forall|w: int| #[trigger] col_inv(step(s, Ev::SrcRewrite { keep }), col(step(s, Ev::SrcRewrite { keep }), w)) by {
        assert(col_inv(s, col(s, w)));
    }
}

proof fn ev_snapdrop(s: PS)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::SnapDrop)),
{
    assert forall|w: int| #[trigger] col_inv(step(s, Ev::SnapDrop), col(step(s, Ev::SnapDrop), w)) by {
        assert(col_inv(s, col(s, w)));
    }
}

proof fn ev_forkread(s: PS)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::ForkRead)),
{
    assert forall|w: int| #[trigger] col_inv(step(s, Ev::ForkRead), col(step(s, Ev::ForkRead), w)) by {
        assert(col_inv(s, col(s, w)));
    }
}

proof fn ev_forkput(s: PS)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::ForkPut)),
{
    assert forall|w: int| #[trigger] col_inv(step(s, Ev::ForkPut), col(step(s, Ev::ForkPut), w)) by {
        assert(col_inv(s, col(s, w)));
    }
}

proof fn ev_forkrecheck(s: PS)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::ForkRecheck)),
{
    assert forall|w: int| #[trigger] col_inv(step(s, Ev::ForkRecheck), col(step(s, Ev::ForkRecheck), w)) by {
        assert(col_inv(s, col(s, w)));
    }
}

proof fn ev_childdrop(s: PS)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::ChildDrop)),
{
    assert forall|w: int| #[trigger] col_inv(step(s, Ev::ChildDrop), col(step(s, Ev::ChildDrop), w)) by {
        assert(col_inv(s, col(s, w)));
    }
}

proof fn ev_gclaim(s: PS, w: int)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::GClaim { w })),
{
    let s2 = step(s, Ev::GClaim { w });
    assert forall|w2: int| #[trigger] col_inv(s2, col(s2, w2)) by {
        assert(col_inv(s, col(s, w2)));
        assert(col_inv(s, col(s, w)));
        if w2 != w {
            assert(col(s2, w2) == col(s, w2));
        }
    }
}

proof fn ev_glist(s: PS, w: int)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::GList { w })),
{
    let s2 = step(s, Ev::GList { w });
    assert forall|w2: int| #[trigger] col_inv(s2, col(s2, w2)) by {
        assert(col_inv(s, col(s, w2)));
        assert(col_inv(s, col(s, w)));
        if w2 != w {
            assert(col(s2, w2) == col(s, w2));
        }
    }
}

proof fn ev_gobs(s: PS, w: int, readable: bool)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::GObs { w, readable })),
{
    let s2 = step(s, Ev::GObs { w, readable });
    assert forall|w2: int| #[trigger] col_inv(s2, col(s2, w2)) by {
        assert(col_inv(s, col(s, w2)));
        assert(col_inv(s, col(s, w)));
        if s.kind == Kind::Blob {
            assert(!s.src && !s.snp && !s.src_snap && !s.child);
        }
        if w2 != w {
            assert(col(s2, w2) == col(s, w2));
        }
    }
}

proof fn ev_gfinal(s: PS, w: int)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::GFinal { w })),
{
    let s2 = step(s, Ev::GFinal { w });
    assert forall|w2: int| #[trigger] col_inv(s2, col(s2, w2)) by {
        assert(col_inv(s, col(s, w2)));
        assert(col_inv(s, col(s, w)));
        if w2 != w {
            assert(col(s2, w2) == col(s, w2));
        }
    }
}

proof fn ev_gdelete(s: PS, w: int)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::GDelete { w })),
{
    let s2 = step(s, Ev::GDelete { w });
    if col(s, w).gp == Gp::Pending {
        assert(col_inv(s, col(s, w)));
        assert(!s.mnf && !s.child && !s.src && !s.snp && inflight(s) == 0);
        assert(no_named_pack_missing(s2));
    }
    assert forall|w2: int| #[trigger] col_inv(s2, col(s2, w2)) by {
        assert(col_inv(s, col(s, w2)));
        assert(col_inv(s, col(s, w)));
        if w2 != w {
            assert(col(s2, w2) == col(s, w2));
        }
    }
}

proof fn ev_gclear(s: PS, w: int)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::GClear { w })),
{
    let s2 = step(s, Ev::GClear { w });
    assert forall|w2: int| #[trigger] col_inv(s2, col(s2, w2)) by {
        assert(col_inv(s, col(s, w2)));
        assert(col_inv(s, col(s, w)));
        if w2 != w {
            assert(col(s2, w2) == col(s, w2));
        }
    }
}

proof fn ev_gcrash(s: PS, w: int)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::GCrash { w })),
{
    let s2 = step(s, Ev::GCrash { w });
    assert forall|w2: int| #[trigger] col_inv(s2, col(s2, w2)) by {
        assert(col_inv(s, col(s, w2)));
        assert(col_inv(s, col(s, w)));
        if w2 != w {
            assert(col(s2, w2) == col(s, w2));
        }
    }
}

proof fn ev_gdrop(s: PS, w: int, victim: int)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::GDrop { w, victim })),
{
    let s2 = step(s, Ev::GDrop { w, victim });
    assert forall|w2: int| #[trigger] col_inv(s2, col(s2, w2)) by {
        assert(col_inv(s, col(s, w2)));
        assert(col_inv(s, col(s, victim)));
        assert(col_inv(s, col(s, w)));
        if w2 != victim {
            assert(col(s2, w2) == col(s, w2));
        }
    }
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
        Ev::WFail => ev_wfail(s),
        Ev::WGiveUp { from } => ev_wgiveup(s, from),
        Ev::WCommit => ev_wcommit(s),
        Ev::WOFence { from } => ev_wofence(s, from),
        Ev::WOClear { from } => ev_woclear(s, from),
        Ev::OFence { w } => ev_ofence(s, w),
        Ev::OClear { w } => ev_oclear(s, w),
        Ev::WPublish => ev_wpublish(s),
        Ev::WRelease => ev_wrelease(s),
        Ev::WAbandon { from } => ev_wabandon(s, from),
        Ev::WFence { from, stamp, def, token } => ev_wfence(s, from, stamp, def, token),
        Ev::WUnname => ev_wunname(s),
        Ev::SrcDrop => ev_srcdrop(s),
        Ev::SrcRewrite { keep } => ev_srcrewrite(s, keep),
        Ev::SnapDrop => ev_snapdrop(s),
        Ev::ForkRead => ev_forkread(s),
        Ev::ForkPut => ev_forkput(s),
        Ev::ForkRecheck => ev_forkrecheck(s),
        Ev::ChildDrop => ev_childdrop(s),
        Ev::GClaim { w } => ev_gclaim(s, w),
        Ev::GList { w } => ev_glist(s, w),
        Ev::GObs { w, readable } => ev_gobs(s, w, readable),
        Ev::GFinal { w } => ev_gfinal(s, w),
        Ev::GDelete { w } => ev_gdelete(s, w),
        Ev::GClear { w } => ev_gclear(s, w),
        Ev::GCrash { w } => ev_gcrash(s, w),
        Ev::GDrop { w, victim } => ev_gdrop(s, w, victim),
    }
}

pub proof fn lemma_the_initial_state_is_in_the_invariant(kind: Kind, src_snap: bool)
    requires
        kind == Kind::Pack || !src_snap,
    ensures
        inv(init_state(kind, src_snap)),
{
}

/// G: along every sequence of events, two collectors interleaved arbitrarily with writers, fences, forks, drops and crashes, whatever a
/// manifest, a snapshot, a committed fork child or an in-flight publish names is in the store: no pack is deleted while named. No grace,
/// no clock, no lease.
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
        no_named_pack_missing(run(init_state(Kind::Pack, src_snap), t)),
{
    lemma_the_initial_state_is_in_the_invariant(Kind::Pack, src_snap);
    thm_g_no_named_pack_is_deleted(init_state(Kind::Pack, src_snap), t);
}

/// G for the blobs of an `oci/` tree: the same state machine ([`step`]) on a `Kind::Blob` object, whose one root class is the OCI manifests
/// ([`scan_after_spec`]); along every sequence of events of any number of collectors and publishers, no blob an OCI manifest or an in-flight
/// publish names is deleted.
pub proof fn thm_g_no_named_blob_is_deleted(evs: Seq<Ev>)
    ensures
        no_named_pack_missing(run(init_state(Kind::Blob, false), evs)),
{
    lemma_the_initial_state_is_in_the_invariant(Kind::Blob, false);
    thm_g_no_named_pack_is_deleted(init_state(Kind::Blob, false), evs);
}

// ---- Liveness: every refusal has a partner ----

/// The scan order the proof needs.
pub proof fn lemma_scan_visits_snapshots_before_manifests()
    ensures
        scan_after_spec(Kind::Pack, None) == Some(Root::Snapshots),
        scan_after_spec(Kind::Pack, Some(Root::Snapshots)) == Some(Root::Manifests),
        scan_after_spec(Kind::Pack, Some(Root::Manifests)) == None::<Root>,
{
}

/// Liveness partner of `Hold` and of the delete's refusal on an unreadable root: with every root read, an unnamed pack is never held.
pub proof fn lemma_a_complete_scan_never_holds(in_manifest: bool, in_snapshot: bool, blocked: bool, marked: bool, grace_elapsed: bool)
    ensures
        action_spec(in_manifest, in_snapshot, true, blocked, marked, grace_elapsed) != GcAction::Hold,
        !in_manifest && !in_snapshot ==> action_spec(in_manifest, in_snapshot, true, blocked, marked, grace_elapsed) != GcAction::Keep,
        delete_decision_spec(true, false, false, false, true) == FinalAction::Delete,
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

/// A pack nothing names, no blocking marker, as the passes see it: whether it has a dead mark, whether it is stored.
pub struct Q {
    pub marked: bool,
    pub exists: bool,
}

/// Fairness axiom `grace_fairness` (the grace, a tuning input, is finite): by the next pass every marked pack's grace has elapsed.
pub open spec fn grace_fairness(ge: spec_fn(bool) -> bool) -> bool {
    forall|m: bool| m ==> #[trigger] ge(m)
}

/// One complete pass over a pack nothing names and no marker blocks (its own claim is down, the second scan finds nothing). Claims of
/// other collectors, crashed or not, are not an input: they block no collector.
pub open spec fn qpass(q: Q, ge: spec_fn(bool) -> bool) -> Q {
    if !q.exists {
        q
    } else {
        match action_spec(false, false, true, false, q.marked, ge(q.marked)) {
            GcAction::Claim => match delete_decision_spec(true, false, false, false, true) {
                FinalAction::Delete => Q { marked: false, exists: false },
                FinalAction::Release => q,
            },
            GcAction::Mark => Q { marked: true, ..q },
            _ => q,
        }
    }
}

/// Liveness: a pack no root names and no marker blocks is deleted within TWO collector passes (a dead mark made, the claim made and the
/// pack deleted), under `grace_fairness`; a claim a crashed collector left costs no pass.
pub proof fn lemma_an_unnamed_pack_is_reclaimed_within_two_passes(q: Q, ge: spec_fn(bool) -> bool)
    requires
        grace_fairness(ge),
    ensures
        !qpass(qpass(q, ge), ge).exists,
{
    assert(ge(true));
}

/// Liveness partner of a delete's refusal: a pass whose own claim stands, with nothing blocking and nothing naming the pack, deletes it.
pub proof fn lemma_a_clean_claim_deletes()
    ensures
        delete_decision_spec(true, false, false, false, true) == FinalAction::Delete,
        delete_decision_spec(false, false, false, false, true) == FinalAction::Release,
{
}

/// A claim another collector left (crashed, slow, anything) never stops a collector from claiming: its claim is its own key.
pub proof fn lemma_a_collector_claims_whatever_claims_stand(s: PS, w: int)
    requires
        col(s, w).gp == Gp::Idle,
        s.exists,
    ensures
        col(step(s, Ev::GClaim { w }), w).claim,
{
}

/// Liveness partner of a claim's removal: only its owner removes it, and the owner always may.
pub proof fn lemma_an_owner_may_remove_its_claim(owner: int)
    ensures
        claim_removable_spec(owner, owner, false),
{
}

/// The leak a crash costs, and no more: a collector that dies keeps its claims (each a small object, one per pack of that pass; they retire
/// the keys for writers and block no collector). Nobody else clears them: the proposed rule (the current lease holder clears a superseded
/// token's claim after its own delete) is `mut_clears_stale_claim`, and the proof is red on it: a collector paused after its decision
/// still holds an unchecked delete, and the cleared key is revived under it.
pub proof fn lemma_a_crash_leaves_its_claims_and_changes_nothing_else(s: PS, w: int)
    ensures
        col(step(s, Ev::GCrash { w }), w).claim == col(s, w).claim,
        step(s, Ev::GCrash { w }).exists == s.exists,
{
}

/// A pack claimed by a collector that crashed (a superseded token) is reclaimed like any unnamed pack: its claim is another collector's
/// key, so it stops no collector from claiming, and (nothing being named) the two passes delete it. Only the claim tombstone stays.
pub proof fn lemma_a_pack_claimed_by_a_dead_collector_is_reclaimed(s: PS, w: int, q: Q, ge: spec_fn(bool) -> bool)
    requires
        grace_fairness(ge),
        col(s, w).gp == Gp::Idle,
        s.exists,
    ensures
        col(step(s, Ev::GClaim { w }), w).claim,
        !qpass(qpass(q, ge), ge).exists,
{
    lemma_an_unnamed_pack_is_reclaimed_within_two_passes(q, ge);
}

/// Liveness partner of the writer's retry: a writer that finds no claim proceeds; one that finds a claim has an id to try next until
/// its attempts run out.
pub proof fn lemma_a_writer_without_a_claim_proceeds(attempt: int, max: int)
    ensures
        upload_verdict_spec(Slot::Free, attempt, max) == UploadVerdict::Proceed,
        attempt + 1 < max ==> upload_verdict_spec(Slot::Claimed, attempt, max) == UploadVerdict::FreshId,
{
}

/// Fairness axiom `writers_finish`: an in-flight writer takes its next step (check, publish, release); its pack is stored.
pub open spec fn writers_finish(s: PS) -> bool {
    s.exists
}

/// Fairness axiom `successor_arrives`: a holder that died is superseded (a newer fence token on its volume, a later bless of its base,
/// which stamps a higher token into the base manifest) or its volume is gone. A bless that crashed and is never retried and whose base
/// is never removed is outside this axiom: its markers stay (`glidefs gc --abandon-bless` removes only the ones this rule admits: an operator's
/// word that no bless runs is not a fact).
pub open spec fn successor_arrives(stamp: Option<(u64, u64)>, def: bool, token: (u64, u64)) -> bool {
    marker_reclaimable_spec(stamp, def, token)
}

pub open spec fn markers(s: PS) -> int {
    s.pm + s.pb + s.cm + s.rl + s.dm + s.dc + s.fe + s.rm
}

/// Liveness: every marker leaves. A live writer's marker goes at its release after it publishes; a dead writer's marker, once its holder
/// is superseded or gone, becomes reclaimable and the next marker listing removes it.
pub proof fn lemma_every_marker_is_eventually_removed(s: PS, stamp: Option<(u64, u64)>, def: bool, token: (u64, u64), large: bool, w: int)
    requires
        inv(s),
        writers_finish(s),
    ensures
        s.rl > 0 ==> markers(step(s, Ev::WRelease)) == markers(s) - 1,
        s.cm > 0 ==> markers(step(step(s, Ev::WPublish), Ev::WRelease)) == markers(s) - 1,
        s.pm > 0 ==> step(s, Ev::WCheck { large }).pm == s.pm - 1,
        s.pm > 0 ==> markers(step(s, Ev::WFail)) == markers(s) - 1,
        (s.dm > 0 && successor_arrives(stamp, def, token)) ==> step(s, Ev::WFence { from: Ph::Dm, stamp, def, token }).dm == s.dm - 1
            && step(s, Ev::WFence { from: Ph::Dm, stamp, def, token }).rm == s.rm + 1,
        col(s, w).gp == Gp::Claimed ==> step(s, Ev::GList { w }).rm == 0,
{
}

/// Liveness partners of the abandon's refusals: a fenced writer's marker is removed by the operator, a writer that gives up before its manifest
/// removes its own, and an uncommitted writer (held, or dead before its commit) is fenced.
pub proof fn lemma_an_abandoned_marker_is_removed(s: PS)
    ensures
        s.fe > 0 ==> markers(step(s, Ev::WOClear { from: Ph::Fe })) == markers(s) - 1,
        s.pb > 0 ==> markers(step(s, Ev::WGiveUp { from: Ph::Pub })) == markers(s) - 1,
        s.pm > 0 ==> markers(step(s, Ev::WOFence { from: Ph::Pm })) == markers(s),
        s.dm > 0 ==> step(s, Ev::WOFence { from: Ph::Dm }).fe == s.fe + 1,
        s.pb > 0 ==> step(s, Ev::WOFence { from: Ph::Pub }).fe == s.fe + 1,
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

#[cfg(test)]
mod writer_and_lease_tests {
    use super::*;

    /// The writer's steps, called as production calls them: a marker goes down first, a turned-away upload and a failure remove it, a proceeding
    /// one holds it to the publish, and the release removes it. Red under `mut_check_ignores_verdict`, `mut_failed_keeps_marker`,
    /// `mut_release_keeps_marker`.
    #[test]
    fn a_writers_marker_follows_the_kernel_steps() {
        let put = writer_step(None, WEv::Mark);
        assert_eq!(put, WStep { to: Some(Ph::Pm), act: MarkAct::Put });
        for turned_away in [UploadVerdict::FreshId, UploadVerdict::GiveUp] {
            assert_eq!(writer_step(put.to, WEv::Checked(turned_away)), WStep { to: None, act: MarkAct::Remove }, "{turned_away:?}");
        }
        assert_eq!(writer_step(put.to, WEv::Failed), WStep { to: None, act: MarkAct::Remove });
        let held = writer_step(put.to, WEv::Checked(UploadVerdict::Proceed));
        assert_eq!(held, WStep { to: Some(Ph::Pub), act: MarkAct::Hold });
        // A publish that was not committed first changes nothing; the commit comes before it.
        assert_eq!(writer_step(held.to, WEv::Published), WStep { to: held.to, act: MarkAct::Hold });
        let committed = writer_step(held.to, WEv::Committed);
        assert_eq!(committed, WStep { to: Some(Ph::Cm), act: MarkAct::Hold });
        let published = writer_step(committed.to, WEv::Published);
        assert_eq!(published, WStep { to: Some(Ph::Rel), act: MarkAct::Hold });
        assert_eq!(writer_step(published.to, WEv::Released), WStep { to: None, act: MarkAct::Remove });
        // A step that does not apply where the writer is changes nothing.
        assert_eq!(writer_step(held.to, WEv::Released), WStep { to: held.to, act: MarkAct::Hold });
        assert_eq!(writer_step(None, WEv::Failed), WStep { to: None, act: MarkAct::Hold });
        assert_eq!(writer_step(held.to, WEv::GaveUp), WStep { to: None, act: MarkAct::Remove });
    }

    /// The lease: absent is created at 1, a counter is advanced past what was read by a conditional write, an unreadable or exhausted one
    /// issues nothing. Red under `mut_lease_reuses_token` and `mut_lease_overwrites`.
    #[test]
    fn the_lease_issues_a_token_above_what_it_read() {
        assert_eq!(lease_next(LeaseRead::Absent), Some(LeaseNext { token: 1, mode: Mode::CreateOnly }));
        assert_eq!(lease_next(LeaseRead::Counter(41)), Some(LeaseNext { token: 42, mode: Mode::Conditional }));
        assert_eq!(lease_next(LeaseRead::Counter(u64::MAX)), None);
        assert_eq!(lease_next(LeaseRead::Unreadable), None);
    }

    /// The owner record: a holder starts, commits; an operator fences a held or missing record, not a committed one; only a fenced record's
    /// markers and claims are removable. Red under `mut_fence_committed` and `mut_unpublish_removes_foreign`.
    #[test]
    fn the_owner_record_fences_before_it_clears() {
        assert_eq!(start_verdict(Owner::Absent), OwnerWrite::Create(Owner::Held));
        assert_eq!(start_verdict(Owner::Fenced), OwnerWrite::Refuse);
        assert_eq!(commit_verdict(Owner::Held), OwnerWrite::Update(Owner::Committed));
        assert_eq!(commit_verdict(Owner::Fenced), OwnerWrite::Refuse);
        assert_eq!(commit_verdict(Owner::Absent), OwnerWrite::Refuse);
        assert_eq!(fence_verdict(Owner::Absent), OwnerWrite::Create(Owner::Fenced));
        assert_eq!(fence_verdict(Owner::Held), OwnerWrite::Update(Owner::Fenced));
        assert_eq!(fence_verdict(Owner::Fenced), OwnerWrite::Already);
        assert_eq!(fence_verdict(Owner::Committed), OwnerWrite::Refuse);
        assert!(removable(Owner::Fenced));
        for o in [Owner::Absent, Owner::Held, Owner::Committed] {
            assert!(!removable(o), "{o:?}");
        }
    }
}
