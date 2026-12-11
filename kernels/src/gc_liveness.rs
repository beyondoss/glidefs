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
//!   token, or the volume is gone ([`marker_reclaimable`]); no time except the stale bound ([`marker_stale`]). Axiom `E-fence`: a publisher superseded by a newer holder, or whose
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
//! `mut_g4_skip_unreadable`, `mut_never_claims`, `mut_reap_not_lone`, `mut_reap_unexpired`, `mut_lone_lease_kept` (the lone-lease reaper), `mut_token_restarts` (a token after a deleted lease restarts), `mut_claims_past_expiry`, `mut_lease_always` (a pass leases a prefix with nothing to claim), `mut_marker_never_reclaimed`, `mut_unknown_reads_absent` (a definition HEAD
//! that errored reads as absent: [`lemma_an_unanswered_definition_never_reclaims_a_marker`]).

#[cfg(verus_only)]
use crate::pack_liveness::verdict_spec;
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

/// Whether a pass takes the prefix's collector lease: only to claim a pack. The lease is a conditional PUT that CREATES `{prefix}/gc.lease`
/// when absent, so taking it for a prefix that has nothing to claim resurrects a prefix its purge removed after the pass listed it
/// (a lone 1-byte object no later pass or purge ever looks at).
pub open spec fn lease_needed_spec(dry_run: bool, to_claim: nat) -> bool {
    !dry_run && (to_claim > 0 || cfg!(feature = "mut_lease_always"))
}

pub fn lease_needed(dry_run: bool, to_claim: usize) -> (r: bool)
    ensures
        r == lease_needed_spec(dry_run, to_claim as nat),
{
    !dry_run && (to_claim > 0 || cfg!(feature = "mut_lease_always"))
}

/// Liveness partner: a pass that has a pack to claim always has the lease (its claim key carries the token), so the refusal above never
/// strands a claim.
pub proof fn lemma_a_claiming_pass_takes_the_lease(to_claim: nat)
    requires
        to_claim > 0,
    ensures
        lease_needed_spec(false, to_claim),
{
}

/// The refusal: a prefix with nothing to claim takes no lease, so a pass never creates an object under a prefix it found empty
/// (red under `mut_lease_always`).
pub proof fn thm_a_pass_with_nothing_to_claim_takes_no_lease(dry_run: bool)
    ensures
        !lease_needed_spec(dry_run, 0),
{
}

/// How long a collector lease lives (ms). The lease is written as `{token} {expires_ms}`.
pub const LEASE_TTL_MS: u64 = 900_000;
/// The longest one claim or delete step of a pass may take (ms): a step starts only if it ends before the lease does.
pub const CLAIM_BUDGET_MS: u64 = 60_000;
/// How long past its expiry a lone lease waits before it is deleted (ms): the clock-skew allowance between collectors.
pub const REAP_MARGIN_MS: u64 = 300_000;
/// A token is `now_ms << 16` at least: the low 16 bits count the tokens one millisecond issues.
pub const TOKEN_SHIFT: u64 = 65536;

/// The next collector token, given the lease's last token (`0` when the lease is absent) and the clock. It rises over the last token
/// while the lease stands, and it is seeded from the clock so that it also exceeds every token issued before a deleted lease.
pub open spec fn next_token_spec(prev: int, now_ms: int) -> int {
    if cfg!(feature = "mut_token_restarts") || prev + 1 >= now_ms * 65536 {
        prev + 1
    } else {
        now_ms * 65536
    }
}

pub fn next_token(prev: u64, now_ms: u64) -> (r: u64)
    requires
        prev < u64::MAX,
        now_ms <= 0xFFFF_FFFF_FFFF,
    ensures
        r as int == next_token_spec(prev as int, now_ms as int),
{
    let floor = now_ms * 65536;
    if cfg!(feature = "mut_token_restarts") || prev + 1 >= floor {
        prev + 1
    } else {
        floor
    }
}

/// Axiom `T-rate`: a collector issues fewer than 2^16 tokens in a millisecond, and clocks agree within [`REAP_MARGIN_MS`]. A token issued
/// at millisecond `t` is below `(t + 1) << 16`.
pub open spec fn issued_by(token: int, t_ms: int) -> bool {
    token < (t_ms + 1) * 65536
}

/// The refusal: a token issued after the lease was deleted (`prev = 0`) at a later millisecond is greater than every token issued
/// before, so no two passes of a prefix share a token (Theorem G's collector identity), whatever deleted the lease.
pub proof fn thm_a_token_after_a_deletion_exceeds_every_earlier_token(token: int, t_ms: int, now_ms: int)
    requires
        issued_by(token, t_ms),
        t_ms < now_ms,
    ensures
        next_token_spec(0, now_ms) > token,
{
    assert((t_ms + 1) * 65536 <= now_ms * 65536) by (nonlinear_arith)
        requires t_ms + 1 <= now_ms;
}

/// Liveness partner: while the lease stands, tokens rise.
pub proof fn lemma_a_token_over_a_standing_lease_rises(prev: int, now_ms: int)
    ensures
        next_token_spec(prev, now_ms) > prev,
{
}

/// A claim or delete step starts only if it ends before the lease expires.
pub open spec fn may_act_spec(now_ms: int, expires_ms: int) -> bool {
    cfg!(feature = "mut_claims_past_expiry") || now_ms + 60000 <= expires_ms
}

pub fn may_act(now_ms: u64, expires_ms: u64) -> (r: bool)
    requires
        now_ms < 0x4000_0000_0000_0000,
    ensures
        r == may_act_spec(now_ms as int, expires_ms as int),
{
    cfg!(feature = "mut_claims_past_expiry") || now_ms + CLAIM_BUDGET_MS <= expires_ms
}

/// Liveness partner: a freshly taken lease allows a step, so a pass is never starved of its own lease.
pub proof fn lemma_a_fresh_lease_allows_a_step(now_ms: int)
    ensures
        may_act_spec(now_ms, now_ms + 900000),
{
}

/// Whether a collector deletes the `{prefix}/gc.lease` it found: only a LONE lease (the prefix holds nothing else: no export definition,
/// manifest, pack, marker or claim), and only once it has expired and the margin has passed. No pass can still act on it
/// ([`may_act_spec`] ends before expiry); and if a deletion races a pass that took the lease since, the next token is seeded from the
/// clock ([`next_token_spec`]), so tokens still never repeat. A lone lease left behind is a prefix no purge or pass would ever remove.
pub open spec fn lone_lease_reapable_spec(lone: bool, now_ms: int, expires_ms: int) -> bool {
    (lone || cfg!(feature = "mut_reap_not_lone")) && (now_ms >= expires_ms + 300000 || cfg!(feature = "mut_reap_unexpired"))
        && !cfg!(feature = "mut_lone_lease_kept")
}

pub fn lone_lease_reapable(lone: bool, now_ms: u64, expires_ms: u64) -> (r: bool)
    requires
        expires_ms < 0x4000_0000_0000_0000,
    ensures
        r == lone_lease_reapable_spec(lone, now_ms as int, expires_ms as int),
{
    (lone || cfg!(feature = "mut_reap_not_lone")) && (now_ms >= expires_ms + REAP_MARGIN_MS || cfg!(feature = "mut_reap_unexpired"))
        && !cfg!(feature = "mut_lone_lease_kept")
}

/// The refusal: a prefix that holds anything besides its lease keeps it (a create's first object, a live volume's definition).
pub proof fn thm_a_prefix_with_other_objects_keeps_its_lease(now_ms: int, expires_ms: int)
    ensures
        !lone_lease_reapable_spec(false, now_ms, expires_ms),
{
}

/// The refusal: a lease a pass may still act on is never reaped (Theorem G's B3: any `--grace-period`, `0` included).
pub proof fn thm_a_lease_a_pass_may_act_on_is_never_reaped(lone: bool, now_ms: int, expires_ms: int)
    requires
        may_act_spec(now_ms, expires_ms),
    ensures
        !lone_lease_reapable_spec(lone, now_ms, expires_ms),
{
}

/// Liveness partner: a lone lease is reaped once its expiry and margin have passed, so none outlives them.
pub proof fn lemma_a_lone_expired_lease_is_reaped(now_ms: int, expires_ms: int)
    requires
        now_ms >= expires_ms + 300000,
    ensures
        lone_lease_reapable_spec(true, now_ms, expires_ms),
{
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

/// What the store said about a volume's definition (`exports/{volume}/export.json`): the object is there, the store answered "not
/// found" (a 404), or the store did not answer (a 503, a timeout, a reset). An answer that is not a 404 never reads as absent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Def {
    Found,
    Absent,
    Unknown,
}

/// A marker whose holder cannot publish: `stamp`: the (generation, lease) the volume's manifest carries now (`None`: no manifest);
/// `def`: what the store said about the volume's definition; `token`: the (generation, lease) the marker was made under.
/// Newer holder, or the volume gone (no manifest and the definition ANSWERED absent). A definition the store did not answer for
/// ([`Def::Unknown`]) is never "gone": the marker stays and blocks.
pub open spec fn marker_reclaimable_spec(stamp: Option<(u64, u64)>, def: Def, token: (u64, u64)) -> bool {
    if cfg!(feature = "mut_marker_never_reclaimed") {
        false
    } else {
        match stamp {
            Some(s) => s.0 > token.0 || (s.0 == token.0 && s.1 > token.1),
            None => match def {
                Def::Absent => true,
                Def::Found => false,
                Def::Unknown => cfg!(feature = "mut_unknown_reads_absent"),
            },
        }
    }
}

pub fn marker_reclaimable(stamp: Option<(u64, u64)>, def: Def, token: (u64, u64)) -> (r: bool)
    ensures
        r == marker_reclaimable_spec(stamp, def, token),
{
    if cfg!(feature = "mut_marker_never_reclaimed") {
        false
    } else {
        match stamp {
            Some(s) => s.0 > token.0 || (s.0 == token.0 && s.1 > token.1),
            None => match def {
                Def::Absent => true,
                Def::Found => false,
                Def::Unknown => cfg!(feature = "mut_unknown_reads_absent"),
            },
        }
    }
}

/// Axiom `T-lease`: a writer refreshes its pending markers. A marker is a lease: the writer re-PUTs (re-stamps) every pending marker whose last
/// refresh is older than `REFRESH_SECS` ([`refresh_due`]), checking every `REFRESH_TICK_SECS` at most ([`lemma_a_refreshing_writers_marker_is_never_stale`]:
/// no bound on the writer's other behaviour). A refresh that failed leaves the age as it was ([`refresh_age_after`]): it is counted and tried again at
/// the next tick. The collector reaps a marker once its age (its wall clock minus the marker's `last_modified`) passes `MAX_PUBLISH_SECS +
/// REAP_MARGIN_SECS` ([`marker_stale`]), which a refreshing writer's marker never reaches, and which a writer whose refreshes failed for a whole
/// `MAX_PUBLISH_SECS` can: before it commits a publish naming a pack it checks [`publish_in_time`] (the time since its last successful refresh),
/// and past it re-stamps the marker, re-checks the claims and the pack, and only then commits
/// ([`lemma_a_stale_marker_has_no_publish_in_flight`]: the margin covers the commit's own PUT and the clock skew).
pub const MAX_PUBLISH_SECS: u64 = 86_400;
pub const REAP_MARGIN_SECS: u64 = 3_600;
/// The writer's manifest commit (the rebase loop of GETs and conditional PUTs) is abandoned after this long (`publish_live_as`), and the two
/// clocks are assumed to differ by at most `SKEW_BOUND_SECS`: together they fit the margin.
pub const COMMIT_BOUND_SECS: u64 = 1_800;
pub const SKEW_BOUND_SECS: u64 = 1_800;
/// A marker is due a refresh once this old (half the lease), checked at most every `REFRESH_TICK_SECS`.
pub const REFRESH_SECS: u64 = 43_200;
pub const REFRESH_TICK_SECS: u64 = 21_600;

/// A marker old enough that no publish of its pack can still be in flight.
pub open spec fn marker_stale_spec(age_secs: int) -> bool {
    if cfg!(feature = "mut_marker_stale_never") {
        false
    } else if cfg!(feature = "mut_stale_ignores_margin") {
        age_secs > MAX_PUBLISH_SECS as int
    } else {
        age_secs > MAX_PUBLISH_SECS as int + REAP_MARGIN_SECS as int
    }
}

pub fn marker_stale(age_secs: u64) -> (r: bool)
    ensures
        r == marker_stale_spec(age_secs as int),
{
    if cfg!(feature = "mut_marker_stale_never") {
        false
    } else if cfg!(feature = "mut_stale_ignores_margin") {
        age_secs > MAX_PUBLISH_SECS
    } else {
        age_secs > MAX_PUBLISH_SECS + REAP_MARGIN_SECS
    }
}

/// The writer's deadline: a publish naming a pack whose marker was started `elapsed_secs` ago may commit.
pub open spec fn publish_in_time_spec(elapsed_secs: int) -> bool {
    if cfg!(feature = "mut_publish_ignores_deadline") {
        true
    } else {
        elapsed_secs <= MAX_PUBLISH_SECS as int
    }
}

pub fn publish_in_time(elapsed_secs: u64) -> (r: bool)
    ensures
        r == publish_in_time_spec(elapsed_secs as int),
{
    if cfg!(feature = "mut_publish_ignores_deadline") {
        true
    } else {
        elapsed_secs <= MAX_PUBLISH_SECS
    }
}

/// Whether a marker last refreshed `since_secs` ago is due another refresh.
pub open spec fn refresh_due_spec(since_secs: int) -> bool {
    if cfg!(feature = "mut_refresh_skipped") {
        false
    } else {
        since_secs > REFRESH_SECS as int
    }
}

pub fn refresh_due(since_secs: u64) -> (r: bool)
    ensures
        r == refresh_due_spec(since_secs as int),
{
    if cfg!(feature = "mut_refresh_skipped") {
        false
    } else {
        since_secs > REFRESH_SECS
    }
}

/// The time since the last successful refresh after a re-PUT of the marker: 0 only when the PUT was acknowledged AND no collector claim stood on
/// the pack key when the claims were listed after it (a claim means a collector may already have reclaimed the marker and be about to delete the
/// pack, so the lease is not renewed and the next publish takes the recovery path); unchanged otherwise.
pub open spec fn refresh_age_after_spec(since_secs: int, acknowledged: bool, claimed: bool) -> int {
    if (acknowledged && !claimed) || (acknowledged && cfg!(feature = "mut_refresh_resets_despite_claim")) || cfg!(feature = "mut_refresh_failure_ignored") {
        0
    } else {
        since_secs
    }
}

pub fn refresh_age_after(since_secs: u64, acknowledged: bool, claimed: bool) -> (r: u64)
    ensures
        r as int == refresh_age_after_spec(since_secs as int, acknowledged, claimed),
{
    if (acknowledged && !claimed) || (acknowledged && cfg!(feature = "mut_refresh_resets_despite_claim")) || cfg!(feature = "mut_refresh_failure_ignored") {
        0
    } else {
        since_secs
    }
}

/// Fairness axiom `FA-store`: a request to the store that is retried is eventually answered (the refresh PUT, the claim listing, the pack HEAD).
/// Fairness axiom `T-lease`: the writer's refresher ticks at least every `REFRESH_TICK_SECS` while its store lives.

/// A collector reclaims (deletes) a stale or dead marker only while it holds its own claim on the pack key: without one a writer's recovery
/// cannot see the collector, so the marker's disappearance would be unseen.
pub open spec fn reclaim_allowed_spec(own_claim: bool) -> bool {
    own_claim || cfg!(feature = "mut_reclaim_without_claim")
}

pub fn reclaim_allowed(own_claim: bool) -> (r: bool)
    ensures
        r == reclaim_allowed_spec(own_claim),
{
    own_claim || cfg!(feature = "mut_reclaim_without_claim")
}

/// The delete decision's marker input once the second scan is done: the listing taken after the claim, and the markers read again just before
/// the delete. A marker that appeared in between (a recovered or refreshed writer) blocks.
pub open spec fn final_blocking_spec(listed_blocking: bool, reread_blocking: bool) -> bool {
    listed_blocking || (reread_blocking && !cfg!(feature = "mut_delete_without_reread"))
}

pub fn final_blocking(listed_blocking: bool, reread_blocking: bool) -> (r: bool)
    ensures
        r == final_blocking_spec(listed_blocking, reread_blocking),
{
    listed_blocking || (reread_blocking && !cfg!(feature = "mut_delete_without_reread"))
}

/// [`marker_reclaimable`], or the marker is stale ([`marker_stale`]): a live holder's stranded marker no longer pins its pack for ever.
pub open spec fn marker_reclaimable_aged_spec(stamp: Option<(u64, u64)>, def: Def, token: (u64, u64), age_secs: int) -> bool {
    marker_reclaimable_spec(stamp, def, token) || marker_stale_spec(age_secs)
}

pub fn marker_reclaimable_aged(stamp: Option<(u64, u64)>, def: Def, token: (u64, u64), age_secs: u64) -> (r: bool)
    ensures
        r == marker_reclaimable_aged_spec(stamp, def, token, age_secs as int),
{
    marker_reclaimable(stamp, def, token) || marker_stale(age_secs)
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
    pub rm: int,
    /// Markers of writers that still hold the volume but outlived the stale bound (reclaimable), and writers whose marker a collector reclaimed that
    /// have not recovered it.
    pub rs: int,
    pub ow: int,
    /// Every collector's pass, by token (any number; a token with no entry is a collector not yet started).
    pub cols: Map<int, Col>,
}

pub enum Ev {
    WMark,
    WCheck { large: bool },
    WPublish,
    WRelease,
    WAbandon { from: Ph },
    WFence { from: Ph, stamp: Option<(u64, u64)>, def: Def, token: (u64, u64) },
    /// A marker of a writer that still holds the volume ages past the stale bound: the collector may reclaim it (`rs`), and its writer must recover.
    WStale { from: Ph, age: int },
    /// A writer whose marker was reclaimed re-PUTs it, lists the claims on the key and looks for the pack (`recover_marker`).
    WRecover,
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
    Col { gp: Gp::Idle, claim: false, blk: false, os: false, om: false, complete: true }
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
        rm: 0,
        rs: 0,
        ow: 0,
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
        // The writer lists the claims on the key after its marker (whether the pack existed or its create won).
        Ev::WCheck { large } => if s.pm > 0 {
            let created = !s.exists && !large;
            let claim = if any_claim(s) { Slot::Claimed } else { Slot::Free };
            if upload_verdict_spec(claim, 0, 8) == UploadVerdict::Proceed {
                PS { pm: s.pm - 1, pb: s.pb + 1, exists: true, ..s }
            } else {
                // The key is retired for it; a pack it just created stays behind, unnamed, for a collector.
                PS { pm: s.pm - 1, exists: s.exists || created, ..s }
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
        Ev::WStale { from, age } => if marker_stale_spec(age) && count(s, from) > 0 {
            PS { rs: s.rs + 1, ..take(s, from) }
        } else {
            s
        },
        // Marker down, then the claims listed (a claim means a collector took the key), then the pack looked for: only then is the writer back in
        // flight with its marker standing, exactly as after `WCheck`.
        Ev::WRecover => if s.ow > 0 && s.exists && (!any_claim(s) || cfg!(feature = "mut_refresh_resets_despite_claim")) {
            PS { ow: s.ow - 1, pb: s.pb + 1, ..s }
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
            let c = Col { gp: Gp::Scan(None), blk: s.pm + s.pb + s.rl + s.dm > 0, os: false, om: false, complete: true, ..col(s, w) };
            PS { rm: 0, rs: 0, ow: s.ow + s.rs, ..with_col(s, w, c) }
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
                match delete_decision_spec(c.claim, final_blocking_spec(c.blk, s.pm + s.pb + s.rl + s.dm > 0), c.om, c.os, c.complete) {
                    FinalAction::Delete => with_col(s, w, Col { gp: Gp::Pending, ..c }),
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
    (s.mnf || s.child || s.src || s.snp || s.pb > 0) ==> s.exists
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
    (pass(c) ==> c.claim)
    && (scanning(c) && !c.blk ==> s.pb == 0 && s.rl == 0)
    && (scanned_snapshots(c) && c.complete && !c.os ==> !(s.src && s.src_snap) && !s.snp)
    && (scanned_manifests(c) && c.complete && !c.om ==> !(s.src && !s.src_snap))
    && (scanned_manifests(c) && c.complete && !c.om && !c.os ==> !s.child)
    && (scanned_manifests(c) && c.complete && !c.om && !c.blk ==> !s.mnf)
    // The decision to delete, once taken, stays safe to carry out: nothing names the pack, nothing is in flight, and nothing can start.
    && (c.gp == Gp::Pending ==> !s.mnf && !s.child && !s.src && !s.snp && s.pb == 0 && c.claim)
}

pub open spec fn inv(s: PS) -> bool {
    // A blob has no snapshot and no fork: its only root class is the OCI manifests.
    (s.kind == Kind::Blob ==> !s.src && !s.snp && !s.src_snap && !s.child && s.fork == ForkSt::Idle)
    && no_named_pack_missing(s)
    && (s.snp ==> s.exists) && (s.src ==> s.sfound) && s.rv <= s.sv
    && (s.fork != ForkSt::Idle && s.sfound && s.sv == s.rv ==> s.src)
    && (s.fork == ForkSt::Put ==> (s.exists || !s.src))
    && s.pm >= 0 && s.pb >= 0 && s.rl >= 0 && s.dm >= 0 && s.rm >= 0 && s.rs >= 0 && s.ow >= 0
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

proof fn ev_wfence(s: PS, from: Ph, stamp: Option<(u64, u64)>, def: Def, token: (u64, u64))
    requires
        inv(s),
    ensures
        inv(step(s, Ev::WFence { from, stamp, def, token })),
{
    assert forall|w: int| #[trigger] col_inv(step(s, Ev::WFence { from, stamp, def, token }), col(step(s, Ev::WFence { from, stamp, def, token }), w)) by {
        assert(col_inv(s, col(s, w)));
    }
}

proof fn ev_wstale(s: PS, from: Ph, age: int)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::WStale { from, age })),
{
    assert forall|w: int| #[trigger] col_inv(step(s, Ev::WStale { from, age }), col(step(s, Ev::WStale { from, age }), w)) by {
        assert(col_inv(s, col(s, w)));
    }
}

/// A recovering writer re-enters flight only when no claim stands: a collector that is scanning holds its claim (`col_inv`: a pass has its claim),
/// so it never sees a writer appear in `pb` after its marker listing. Red under `mut_refresh_resets_despite_claim`.
proof fn ev_wrecover(s: PS)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::WRecover)),
{
    assert forall|w: int| #[trigger] col_inv(step(s, Ev::WRecover), col(step(s, Ev::WRecover), w)) by {
        assert(col_inv(s, col(s, w)));
        if s.ow > 0 && s.exists && !any_claim(s) {
            assert(!col(s, w).claim);
        }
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
        assert(!s.mnf && !s.child && !s.src && !s.snp && s.pb == 0);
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
        Ev::WPublish => ev_wpublish(s),
        Ev::WRelease => ev_wrelease(s),
        Ev::WAbandon { from } => ev_wabandon(s, from),
        Ev::WFence { from, stamp, def, token } => ev_wfence(s, from, stamp, def, token),
        Ev::WStale { from, age } => ev_wstale(s, from, age),
        Ev::WRecover => ev_wrecover(s),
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
pub proof fn lemma_a_superseded_marker_is_reclaimable(sgen: u64, slease: u64, tgen: u64, tlease: u64, def: Def)
    ensures
        sgen > tgen ==> marker_reclaimable_spec(Some((sgen, slease)), def, (tgen, tlease)),
        sgen == tgen && slease > tlease ==> marker_reclaimable_spec(Some((sgen, slease)), def, (tgen, tlease)),
        marker_reclaimable_spec(None, Def::Absent, (tgen, tlease)),
        !marker_reclaimable_spec(None, Def::Found, (tgen, tlease)),
{
}

/// Safety partner of the tri-state: a volume with no manifest whose definition the store did not answer for keeps its marker, whatever
/// the token. Red under `mut_unknown_reads_absent`.
pub proof fn lemma_an_unanswered_definition_never_reclaims_a_marker(token: (u64, u64))
    ensures
        !marker_reclaimable_spec(None, Def::Unknown, token),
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
/// is never removed is outside this axiom: its markers stay until an operator abandons the base (`glidefs gc --abandon-bless`).
pub open spec fn successor_arrives(stamp: Option<(u64, u64)>, def: Def, token: (u64, u64)) -> bool {
    marker_reclaimable_spec(stamp, def, token)
}

pub open spec fn markers(s: PS) -> int {
    s.pm + s.pb + s.rl + s.dm + s.rm + s.rs
}

/// Liveness: every marker leaves. A live writer's marker goes at its release after it publishes; a dead writer's marker, once its holder
/// is superseded or gone, becomes reclaimable and the next marker listing removes it.
pub proof fn lemma_every_marker_is_eventually_removed(s: PS, stamp: Option<(u64, u64)>, def: Def, token: (u64, u64), large: bool, w: int)
    requires
        inv(s),
        writers_finish(s),
    ensures
        s.rl > 0 ==> markers(step(s, Ev::WRelease)) == markers(s) - 1,
        s.pb > 0 ==> markers(step(step(s, Ev::WPublish), Ev::WRelease)) == markers(s) - 1,
        s.pm > 0 ==> step(s, Ev::WCheck { large }).pm == s.pm - 1,
        (s.dm > 0 && successor_arrives(stamp, def, token)) ==> step(s, Ev::WFence { from: Ph::Dm, stamp, def, token }).dm == s.dm - 1
            && step(s, Ev::WFence { from: Ph::Dm, stamp, def, token }).rm == s.rm + 1,
        col(s, w).gp == Gp::Claimed ==> step(s, Ev::GList { w }).rm == 0,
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

/// Safety of the age rule, no bound on any quantity. A writer started its marker at `put` and committed its publish by `commit_end`: it
/// checked the deadline at `check` (`publish_in_time_spec(check - put)`), and the commit PUT takes at most `p` more; the store stamps the
/// marker `last_modified >= put - skew` (skew between the two clocks); the collector listed at `reap` and read a stale age. The margin
/// covers `p + skew`. Then the commit is over before the reap: a reaped marker's pack is named by the manifest the collector's second scan
/// reads, or by none.
pub proof fn lemma_a_stale_marker_has_no_publish_in_flight(put: int, check: int, commit_end: int, last_modified: int, reap: int, p: int, skew: int)
    requires
        check >= put,
        publish_in_time_spec(check - put),
        p >= 0,
        skew >= 0,
        commit_end <= check + p,
        p <= COMMIT_BOUND_SECS as int,
        skew <= SKEW_BOUND_SECS as int,
        COMMIT_BOUND_SECS as int + SKEW_BOUND_SECS as int <= REAP_MARGIN_SECS as int,
        last_modified >= put - skew,
        marker_stale_spec(reap - last_modified),
    ensures
        reap > commit_end,
{
}

/// Liveness partner of the age rule: a live holder's marker (its token is the volume's current one, the definition found) older than the
/// bound is reclaimable, and a younger one is kept (the fence rule alone decides it).
pub proof fn lemma_an_aged_marker_of_a_live_holder_is_reclaimed(token: (u64, u64), age: int)
    requires
        marker_stale_spec(age),
    ensures
        marker_reclaimable_aged_spec(Some(token), Def::Found, token, age),
{
}

/// Safety partner: a young marker of a live holder is kept, and so is any marker whose definition went unanswered.
pub proof fn lemma_a_young_marker_of_a_live_holder_is_kept(token: (u64, u64), age: int)
    requires
        !marker_stale_spec(age),
    ensures
        !marker_reclaimable_aged_spec(Some(token), Def::Found, token, age),
        !marker_reclaimable_aged_spec(None, Def::Unknown, token, age),
{
}

/// Liveness partner of the stale bound (a validator's completeness): a marker one second past the bound is stale, one at the bound is not,
/// and the writer's deadline refuses one second past `MAX_PUBLISH_SECS` and admits the bound itself.
pub proof fn lemma_the_bounds_are_exact()
    ensures
        marker_stale_spec(MAX_PUBLISH_SECS as int + REAP_MARGIN_SECS as int + 1),
        !marker_stale_spec(MAX_PUBLISH_SECS as int + REAP_MARGIN_SECS as int),
        !publish_in_time_spec(MAX_PUBLISH_SECS as int + 1),
        publish_in_time_spec(MAX_PUBLISH_SECS as int),
{
}

/// The time since the last acknowledged refresh just after a tick that held `since`: refreshed if due, else left.
pub open spec fn kept_age_spec(since: int, acknowledged: bool) -> int {
    if refresh_due_spec(since) { refresh_age_after_spec(since, acknowledged, false) } else { since }
}

/// Safety of the refresh, no bound on anything else the writer does. At its tick the writer held its marker `since` seconds since the last
/// acknowledged refresh; if [`refresh_due_spec`] it re-PUT it (acknowledged, or the failure case outside this lemma). The collector lists `gap <=
/// REFRESH_TICK_SECS` later, by a clock `skew <= REAP_MARGIN_SECS` off; the store stamped the refresh `last_modified >= start - skew`, `start`
/// being the writer's clock when that refresh began. The marker is not stale.
pub proof fn lemma_a_refreshing_writers_marker_is_never_stale(since: int, acknowledged: bool, gap: int, skew: int, start: int, last_modified: int, reap: int)
    requires
        since >= 0,
        acknowledged || !refresh_due_spec(since),
        0 <= gap <= REFRESH_TICK_SECS as int,
        0 <= skew <= REAP_MARGIN_SECS as int,
        reap - start == kept_age_spec(since, acknowledged) + gap,
        last_modified >= start - skew,
    ensures
        !marker_stale_spec(reap - last_modified),
{
}

/// Liveness partners (validators' completeness): a failed or claimed refresh leaves the age (the next tick tries again, the next publish recovers), a
/// clean one restarts it; a collector with its claim may reclaim, one without may not; a marker that appeared since the listing blocks the delete.
pub proof fn lemma_a_refresh_restarts_the_age_only_when_acknowledged_and_unclaimed(since: int)
    ensures
        refresh_age_after_spec(since, false, false) == since,
        refresh_age_after_spec(since, true, true) == since,
        refresh_age_after_spec(since, true, false) == 0,
        since > REFRESH_SECS as int ==> refresh_due_spec(since),
        reclaim_allowed_spec(true),
        !reclaim_allowed_spec(false),
        final_blocking_spec(false, true),
        !final_blocking_spec(false, false),
{
}

} // verus!
