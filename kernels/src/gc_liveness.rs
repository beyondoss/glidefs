//! Theorem G: with every root class read in ONE observation (`GObs`), no pack is deleted while any reachable manifest, snapshot, fork or
//! in-flight publish names it; and a pack no root names is reclaimed. No clock, any grace (`--grace-period 0` included), any number of
//! collectors interleaved in any way. G does NOT model how production reads a class (LIST, then a GET per object over time) while copies land
//! new roots and their sources drop the pack or go: that is [`crate::gc_scan`] (the order heads, snapshots, manifests, which refines the (snapshots, manifests) order this theorem is stated on) and the pass record that holds snapshot removal while a pass stands. The decisions are kernel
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
//!   A PACK is stored before its claims are listed (a blob after), so a collector that claimed the key before the marker was down can delete the pack
//!   and drop its claim in between and the listing reads free: the writer then HEADs the pack ([`head_verdict`]) and uploads it again if gone.
//! * **The order of a pass.** List the packs; scan every snapshot, then every manifest ([`scan_after`]) to pick the unnamed ones
//!   ([`gc_action`]); claim each (own claim); list its markers; scan the snapshots then the manifests AGAIN; delete only if the own claim
//!   stands, no marker blocks, nothing names the pack and every root was read ([`delete_decision`]); then drop the own claim. The first
//!   scan only chooses what to claim; safety rests on the second. A collector paused between its claim and its delete still holds the key:
//!   nobody removes its claim, so no writer revives the key meanwhile and its late delete finds nothing named. The collector lease only
//!   makes tokens unique and orders work (liveness); safety does not read it.
//! * **Forks.** A fork reads its source, PUTs the child manifest, and re-reads the source; it commits only if the source is still found at
//!   the version it read ([`copy_verdict::copy_verdict`]), else rolls the child back. Snapshots scanned first, manifests last. (G reads a class in one
//!   event; a fork child that is itself copied, a cut and a snapshot delete are Theorem H's.)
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
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red): `mut_g1_today` (a writer uses a claimed key), `mut_skip_post_claim_head` (a pack writer commits without the HEAD after its claims listing),
//! `mut_delete_ignores_marker`, `mut_delete_without_claim`, `mut_delete_ignores_snapshots`, `mut_drops_older_claim` (a newer collector
//! drops an older collector's claim), `mut_clears_stale_claim` (it drops it after its own delete: the proposed reclaim of a crashed
//! collector's claims), `mut_g2_today` (exec body only), `mut_g3_no_recheck` (now in `copy_verdict`), `mut_g3_manifests_first`,
//! `mut_g4_skip_unreadable`, `mut_never_claims`, `mut_reap_not_lone`, `mut_reap_unexpired`, `mut_lone_lease_kept` (the lone-lease reaper), `mut_token_restarts` (a token after a deleted lease restarts), `mut_claims_past_expiry`, `mut_lease_always` (a pass leases a prefix with nothing to claim), `mut_marker_never_reclaimed`, `mut_scratch_marker_reclaimable` (a bless scratch cache's marker with no manifest yet reads reclaimable: [`lemma_a_holder_with_no_definition_never_reclaims_an_unpublished_marker`]), `mut_unknown_reads_absent` (a definition HEAD
//! that errored reads as absent: [`lemma_an_unanswered_definition_never_reclaims_a_marker`]).

#[cfg(verus_only)]
use crate::pack_liveness::verdict_spec;
use crate::manifest_names::{export_name_admitted, starts_with_exec};
#[cfg(verus_only)]
use crate::manifest_names::{bless_erofs, bless_oci, name_char, name_ok_spec, starts_with};
#[cfg(verus_only)]
use crate::attempts::next_spec;
use crate::attempts::Site;
use crate::pack_liveness::{pack_verdict, Verdict};
#[cfg(verus_only)]
use crate::copy_verdict::{copy_spec, Head, Phase, SObs, Sameness, SourceRead, Verdict as CopyVerdict, Via};
use vstd::slice::slice_subrange;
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

/// The pack keys one bulk DELETE removes, from a pass's final decisions `(chunk, pack, decision)`: exactly the packs decided `Delete`, in
/// order. No `Release` key is ever sent (a pack a marker or a root still holds), and no `Delete` key is left out (it would be claimed, decided
/// and then silently kept). The batch is only the grouping of decisions already made: each pack's decision rests on its own claim and the
/// second scan, as when it was one DELETE per pack (a collector's decision and its DELETE are separate events: `Ev::GDelete`).
/// Mutants: `mut_batch_includes_released` (every key goes), `mut_batch_drops_a_decision` (the first `Delete` is not sent).
pub fn batch_keys(decisions: &[(u32, u64, FinalAction)]) -> (keys: Vec<(u32, u64)>)
    ensures
        keys@ == delete_keys_spec(decisions@),
{
    let mut keys: Vec<(u32, u64)> = Vec::new();
    let mut skipped = false;
    let mut i = 0;
    while i < decisions.len()
        invariant
            0 <= i <= decisions.len(),
            keys@ == delete_keys_spec(decisions@.take(i as int)),
        decreases decisions.len() - i,
    {
        let (chunk, pack, decision) = decisions[i];
        let send = match decision {
            FinalAction::Delete => {
                if cfg!(feature = "mut_batch_drops_a_decision") && !skipped {
                    skipped = true;
                    false
                } else {
                    true
                }
            },
            FinalAction::Release => cfg!(feature = "mut_batch_includes_released"),
        };
        proof {
            let t = decisions@.take(i as int + 1);
            assert(t.drop_last() =~= decisions@.take(i as int));
            assert(t.last() == decisions@[i as int]);
        }
        if send {
            keys.push((chunk, pack));
        }
        i += 1;
    }
    assert(decisions@.take(decisions.len() as int) =~= decisions@);
    keys
}

/// The keys of the `Delete` decisions, in order: what `batch_keys` returns, and so the whole of the claim that a batch is exactly the
/// packs decided `Delete`, none decided `Release`, none dropped.
pub open spec fn delete_keys_spec(ds: Seq<(u32, u64, FinalAction)>) -> Seq<(u32, u64)>
    decreases ds.len(),
{
    if ds.len() == 0 {
        Seq::empty()
    } else {
        let rest = delete_keys_spec(ds.drop_last());
        let last = ds.last();
        if last.2 == FinalAction::Delete {
            rest.push((last.0, last.1))
        } else {
            rest
        }
    }
}

/// The most keys one bulk DELETE request carries (S3 `DeleteObjects`; `object_store` splits a longer batch into requests of this size).
pub const DELETE_BATCH: usize = 1000;

/// Requests a batch of `n` keys takes.
pub open spec fn batch_requests_spec(n: nat) -> nat {
    (n + 999) / 1000
}

/// Liveness partner of [`batch_keys`]: a batch of `n` decided deletes is sent in `ceil(n / 1000)` requests: bounded, enough to carry every key
/// (`requests * 1000 >= n`), none when there is nothing to send, at least one when there is, and never more requests than keys (a batch costs
/// no more than the per-pack DELETEs it replaces).
pub proof fn lemma_every_decided_delete_is_sent_in_bounded_requests(n: nat)
    ensures
        batch_requests_spec(n) * 1000 >= n,
        n == 0 ==> batch_requests_spec(n) == 0,
        n > 0 ==> batch_requests_spec(n) >= 1,
        batch_requests_spec(n) <= n,
{
}

/// What became of the pack DELETE of a pack the collector holds its own claim on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeleteOutcome {
    /// No DELETE of this pack is in flight: it was decided `Release`, or its `Delete` was never sent (the lease window, the circuit breaker).
    NotSent,
    /// The store confirmed the pack gone (a 404 counts).
    Confirmed,
    /// The DELETE was sent and the store did not confirm it (a per-key error, a timeout, a 5xx): the request may still apply later.
    Unconfirmed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimFate {
    /// The collector removes its own claim.
    Clear,
    /// The claim stays standing: a DELETE that may still land keeps the key retired for writers.
    Keep,
}

/// The fate of the collector's own claim once its bulk DELETE has been tried. The claim is what stops a writer reusing the key (`upload_verdict`):
/// it may be dropped only when no DELETE of the pack can still apply (`Ev::GClear` follows `Ev::GDelete`, never an open one). Mutant
/// `mut_clear_claim_after_failed_delete`: an unconfirmed DELETE clears the claim, and a late DELETE then deletes a pack a writer re-uploaded under the key.
pub open spec fn claim_fate_spec(o: DeleteOutcome) -> ClaimFate {
    match o {
        DeleteOutcome::Unconfirmed => if cfg!(feature = "mut_clear_claim_after_failed_delete") { ClaimFate::Clear } else { ClaimFate::Keep },
        _ => ClaimFate::Clear,
    }
}

pub fn claim_fate(o: DeleteOutcome) -> (r: ClaimFate)
    ensures
        r == claim_fate_spec(o),
{
    match o {
        DeleteOutcome::Unconfirmed => if cfg!(feature = "mut_clear_claim_after_failed_delete") { ClaimFate::Clear } else { ClaimFate::Keep },
        _ => ClaimFate::Clear,
    }
}

/// Safety: a cleared claim has no DELETE of its pack open.
pub proof fn lemma_a_claim_is_cleared_only_if_no_delete_is_open(o: DeleteOutcome)
    requires
        claim_fate_spec(o) == ClaimFate::Clear,
    ensures
        o != DeleteOutcome::Unconfirmed,
{
}

/// Liveness partner: a claim whose DELETE was confirmed, or never sent, is cleared (it is not kept for ever), and a kept claim is exactly one
/// whose DELETE is open (the next pass reclaims the pack under its own claim).
pub proof fn lemma_a_settled_claim_is_cleared(o: DeleteOutcome)
    ensures
        o != DeleteOutcome::Unconfirmed ==> claim_fate_spec(o) == ClaimFate::Clear,
        claim_fate_spec(o) == ClaimFate::Keep ==> o == DeleteOutcome::Unconfirmed,
{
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
/// How many times a lease take retries a lost conditional PUT before it gives up loudly (another taker advanced the lease each time).
pub const LEASE_ATTEMPTS: u32 = 16;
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

/// Whether a collector removes a claim an EARLIER pass left on a pack key (a claim kept because its pack DELETE was unconfirmed, or a crashed
/// pass's). Two conditions, both required. (1) The pack is confirmed gone (this pass's DELETE was confirmed, or the listing no longer has it):
/// a claim on a pack that stands still retires the key for writers, and removing it would let a writer overwrite a pack a late DELETE can hit.
/// (2) The claim's pass can no longer act: a token is `issue_ms << 16` at least ([`next_token_spec`]), so `token / 65536` is no earlier than
/// the pass's lease take (never later than the claim's write), a pass starts a step only before its lease expires ([`may_act_spec`], at most
/// `LEASE_TTL_MS` after the take), and the clock allowance is [`REAP_MARGIN_MS`]: 900000 + 300000 ms past the token's time no decision of that
/// pass is open, so no late DELETE can land on a key a writer then reuses. Mutants `mut_reap_claim_pack_present` (removed while its pack still
/// exists) and `mut_reap_claim_unexpired` (removed while its pass may still act).
pub open spec fn stale_claim_reapable_spec(pack_gone: bool, claim_token: int, now_ms: int) -> bool {
    (pack_gone || cfg!(feature = "mut_reap_claim_pack_present"))
        && (now_ms >= claim_token / 65536 + 1200000 || cfg!(feature = "mut_reap_claim_unexpired"))
}

pub fn stale_claim_reapable(pack_gone: bool, claim_token: u64, now_ms: u64) -> (r: bool)
    ensures
        r == stale_claim_reapable_spec(pack_gone, claim_token as int, now_ms as int),
{
    (pack_gone || cfg!(feature = "mut_reap_claim_pack_present"))
        && (now_ms >= claim_token / 65536 + 1200000 || cfg!(feature = "mut_reap_claim_unexpired"))
}

/// The refusal: a claim on a pack that still stands is never removed.
pub proof fn thm_a_claim_on_a_standing_pack_is_never_reaped(claim_token: int, now_ms: int)
    ensures
        !stale_claim_reapable_spec(false, claim_token, now_ms),
{
}

/// The refusal: a claim whose pass may still act (its lease window, plus the margin) is never removed.
pub proof fn thm_a_claim_of_a_pass_that_may_act_is_never_reaped(pack_gone: bool, claim_token: int, now_ms: int)
    requires
        now_ms < claim_token / 65536 + 1200000,
    ensures
        !stale_claim_reapable_spec(pack_gone, claim_token, now_ms),
{
}

/// Liveness partner: a claim on a gone pack is removed once its pass's lease window and the margin have passed, so none leaks for ever.
pub proof fn lemma_a_stale_claim_of_a_gone_pack_is_reaped(claim_token: int, now_ms: int)
    requires
        now_ms >= claim_token / 65536 + 1200000,
    ensures
        stale_claim_reapable_spec(true, claim_token, now_ms),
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

/// The writer's last look at its pack, a HEAD AFTER the claims listing came back free (a pack writer uploads before it lists the claims):
/// `present` is whether the pack is in the store. A collector that claimed the key before our marker was down may delete it (and drop its
/// claim) between our upload and our listing; the listing then finds nothing, and only this look sees the pack gone. A pack that is there is
/// safe from here on (a claim made after the listing lists our marker); one that is not is uploaded again, `failed` times at most
/// (`attempts::Site::PackReupload`; `failed` counts the absence just seen), then the writer fails loud.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeadVerdict {
    /// The pack is stored: its entries may be committed.
    Commit,
    /// The pack is gone: upload it again (the marker stays down).
    Reupload,
    /// It went every time: report it, remove the marker.
    GiveUp,
}

pub open spec fn head_verdict_spec(present: bool, failed: u32) -> HeadVerdict {
    if present || cfg!(feature = "mut_skip_post_claim_head") {
        HeadVerdict::Commit
    } else if next_spec(Site::PackReupload, failed, true) is Again {
        HeadVerdict::Reupload
    } else {
        HeadVerdict::GiveUp
    }
}

pub fn head_verdict(present: bool, failed: u32) -> (v: HeadVerdict)
    ensures
        v == head_verdict_spec(present, failed),
{
    if present || cfg!(feature = "mut_skip_post_claim_head") {
        HeadVerdict::Commit
    } else {
        match crate::attempts::next_try(Site::PackReupload, failed, true) {
            crate::attempts::Next::Again => HeadVerdict::Reupload,
            crate::attempts::Next::GiveUp => HeadVerdict::GiveUp,
        }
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

/// What kind of holder a marker's owner name is (`PublishOwner::volume`). The names production writes markers under, all of them
/// (`ContentStore::stream_chunk_pack` callers): an export's name (`WriteCache::publish_owner`: `export_name`, an admitted name, so it has
/// `exports/{name}/export.json`); a base `bases/{name}` (`cli::bless::run_bless*`, `store_ext4_stream`); a bless scratch cache
/// `bless-oci-{name}` or `bless-erofs-{name}` (`WriteCacheConfig::device_name` of `cli::bless` and `ExportRouter::run_bless_oci_task`, whose
/// flush owns the markers). A base and a scratch have no definition: no manifest there means "not published yet", never "gone".
/// Any other shape is [`Holder::Unknown`] and fails closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Holder {
    Volume,
    Base,
    Scratch,
    Unknown,
}

/// `bases/`
pub open spec fn bases_prefix() -> Seq<u8> {
    seq![98u8, 97u8, 115u8, 101u8, 115u8, 47u8]
}

/// The grammar: `bases/{admitted}` is a base, `bless-oci-{admitted}` and `bless-erofs-{admitted}` are scratch caches, an admitted name is a
/// volume (an admitted name never starts with a scratch prefix, `lemma_an_admitted_name_is_never_a_scratch_key`), anything else is unknown.
pub open spec fn holder_spec(n: Seq<u8>) -> Holder {
    if starts_with(n, bases_prefix()) {
        if name_ok_spec(n.subrange(6, n.len() as int)) { Holder::Base } else { Holder::Unknown }
    } else if starts_with(n, bless_oci()) {
        if name_ok_spec(n.subrange(10, n.len() as int)) { Holder::Scratch } else { Holder::Unknown }
    } else if starts_with(n, bless_erofs()) {
        if name_ok_spec(n.subrange(12, n.len() as int)) { Holder::Scratch } else { Holder::Unknown }
    } else if name_ok_spec(n) {
        Holder::Volume
    } else {
        Holder::Unknown
    }
}

pub fn holder_of(n: &[u8]) -> (h: Holder)
    ensures
        h == holder_spec(n@),
{
    let bases: [u8; 6] = [98, 97, 115, 101, 115, 47];
    let oci: [u8; 10] = [98, 108, 101, 115, 115, 45, 111, 99, 105, 45];
    let erofs: [u8; 12] = [98, 108, 101, 115, 115, 45, 101, 114, 111, 102, 115, 45];
    proof {
        assert(bases@ =~= bases_prefix());
        assert(oci@ =~= bless_oci());
        assert(erofs@ =~= bless_erofs());
    }
    if starts_with_exec(n, &bases) {
        if export_name_admitted(slice_subrange(n, 6, n.len())) { Holder::Base } else { Holder::Unknown }
    } else if starts_with_exec(n, &oci) {
        if export_name_admitted(slice_subrange(n, 10, n.len())) { Holder::Scratch } else { Holder::Unknown }
    } else if starts_with_exec(n, &erofs) {
        if export_name_admitted(slice_subrange(n, 12, n.len())) { Holder::Scratch } else { Holder::Unknown }
    } else if export_name_admitted(n) {
        Holder::Volume
    } else {
        Holder::Unknown
    }
}

/// Axiom `E-fence`, per holder kind, as the ground truth the collector's decision must respect: whether the holder may still publish a
/// manifest naming the pack its marker guards. A newer fence token on its manifest ends it (any kind). With no manifest: a volume may unless
/// its definition ANSWERED absent (the volume is purged); a base, a bless scratch cache and an unknown shape may (they have not published yet).
pub open spec fn can_publish_spec(stamp: Option<(u64, u64)>, holder: Holder, def: Def, token: (u64, u64)) -> bool {
    match stamp {
        Some(s) => !(s.0 > token.0 || (s.0 == token.0 && s.1 > token.1)),
        None => match holder {
            Holder::Volume => def != Def::Absent,
            _ => true,
        },
    }
}

/// A marker whose holder cannot publish: `stamp`: the (generation, lease) the holder's manifest carries now (`None`: no manifest);
/// `holder`: its kind ([`holder_of`]); `def`: what the store said about a [`Holder::Volume`]'s definition (read for a volume only; any
/// value for another kind); `token`: the (generation, lease) the marker was made under.
/// Newer holder (any known kind), or a volume that is gone (no manifest and the definition ANSWERED absent). A definition the store did not
/// answer for ([`Def::Unknown`]) is never "gone": the marker stays and blocks. A base or a scratch with no manifest has not published yet
/// (it has no definition to be gone from): its marker blocks. An unknown shape blocks always.
pub open spec fn marker_reclaimable_spec(stamp: Option<(u64, u64)>, holder: Holder, def: Def, token: (u64, u64)) -> bool {
    if cfg!(feature = "mut_marker_never_reclaimed") || holder == Holder::Unknown {
        false
    } else {
        match stamp {
            Some(s) => s.0 > token.0 || (s.0 == token.0 && s.1 > token.1),
            None => match holder {
                Holder::Volume => match def {
                    Def::Absent => true,
                    Def::Found => false,
                    Def::Unknown => cfg!(feature = "mut_unknown_reads_absent"),
                },
                Holder::Scratch => cfg!(feature = "mut_scratch_marker_reclaimable"),
                _ => false,
            },
        }
    }
}

pub fn marker_reclaimable(stamp: Option<(u64, u64)>, holder: Holder, def: Def, token: (u64, u64)) -> (r: bool)
    ensures
        r == marker_reclaimable_spec(stamp, holder, def, token),
{
    if cfg!(feature = "mut_marker_never_reclaimed") || matches!(holder, Holder::Unknown) {
        false
    } else {
        match stamp {
            Some(s) => s.0 > token.0 || (s.0 == token.0 && s.1 > token.1),
            None => match holder {
                Holder::Volume => match def {
                    Def::Absent => true,
                    Def::Found => false,
                    Def::Unknown => cfg!(feature = "mut_unknown_reads_absent"),
                },
                Holder::Scratch => cfg!(feature = "mut_scratch_marker_reclaimable"),
                _ => false,
            },
        }
    }
}

/// How long a bless scratch cache may run (ms), counted from its token's time (a bless token is `now_ms << 16 | n`, `next_token`). A bless takes its
/// token once and never renews it, so this is the bound on its life: past it the bless refuses to publish ([`scratch_marker_expired`], checked by
/// `ExportRouter::bless_may_publish`, immediately before the manifest PUT), and the collector may reclaim its markers [`REAP_MARGIN_MS`] later ([`marker_reclaimable_at`]).
pub const SCRATCH_MARKER_TTL_MS: u64 = 86_400_000;

/// A bless scratch cache's token is older than [`SCRATCH_MARKER_TTL_MS`]: its bless may no longer publish. Red under `mut_scratch_reclaim_unexpired`.
pub open spec fn scratch_marker_expired_spec(bless_token: int, now_ms: int) -> bool {
    now_ms >= bless_token / 65536 + SCRATCH_MARKER_TTL_MS as int || cfg!(feature = "mut_scratch_reclaim_unexpired")
}

pub fn scratch_marker_expired(bless_token: u64, now_ms: u64) -> (r: bool)
    ensures
        r == scratch_marker_expired_spec(bless_token as int, now_ms as int),
{
    now_ms >= bless_token / 65536 + SCRATCH_MARKER_TTL_MS || cfg!(feature = "mut_scratch_reclaim_unexpired")
}

/// [`marker_reclaimable`] at a time: a scratch cache's marker with no manifest (a bless never publishes one) is also reclaimable once its bless
/// is dead: its token is older than [`SCRATCH_MARKER_TTL_MS`] plus the clock allowance [`REAP_MARGIN_MS`]. That is how a crashed bless's markers
/// stop pinning their packs; a live bless (younger token) keeps blocking. AXIOM (not proved): no bless publishes after
/// `token_time + SCRATCH_MARKER_TTL_MS` (enforced at the publish by [`scratch_marker_expired`]) and clocks agree within `REAP_MARGIN_MS`.
pub open spec fn marker_reclaimable_at_spec(stamp: Option<(u64, u64)>, holder: Holder, def: Def, token: (u64, u64), now_ms: int) -> bool {
    marker_reclaimable_spec(stamp, holder, def, token)
        || (match stamp {
            None => holder == Holder::Scratch && scratch_marker_expired_spec(token.0 as int, now_ms - REAP_MARGIN_MS as int),
            Some(_) => false,
        })
}

pub fn marker_reclaimable_at(stamp: Option<(u64, u64)>, holder: Holder, def: Def, token: (u64, u64), now_ms: u64) -> (r: bool)
    ensures
        r == marker_reclaimable_at_spec(stamp, holder, def, token, now_ms as int),
{
    marker_reclaimable(stamp, holder, def, token)
        || (match stamp {
            None => matches!(holder, Holder::Scratch) && now_ms >= REAP_MARGIN_MS && scratch_marker_expired(token.0, now_ms - REAP_MARGIN_MS),
            Some(_) => false,
        })
}

/// Safety: a scratch marker whose token is younger than the TTL plus the margin is never reclaimed for want of a manifest (its bless may still
/// publish). Red under `mut_scratch_reclaim_unexpired`.
pub proof fn thm_a_live_scratch_marker_is_not_reclaimed_for_want_of_a_manifest(def: Def, token: (u64, u64), now_ms: int)
    requires
        now_ms < token.0 / 65536 + SCRATCH_MARKER_TTL_MS as int + REAP_MARGIN_MS as int,
    ensures
        !marker_reclaimable_at_spec(None, Holder::Scratch, def, token, now_ms),
{
}

/// Liveness partner: a scratch marker past the TTL and the margin, with no manifest, is reclaimed (a crashed bless's pack stops being pinned).
pub proof fn lemma_a_dead_scratch_marker_is_reclaimed(def: Def, token: (u64, u64), now_ms: int)
    requires
        now_ms >= token.0 / 65536 + SCRATCH_MARKER_TTL_MS as int + REAP_MARGIN_MS as int,
    ensures
        marker_reclaimable_at_spec(None, Holder::Scratch, def, token, now_ms),
{
}

/// A bless's claim on its base name (`promote_base::Slot::Claimed`, `bases/{name}`) may be reaped when its bless is dead: the same instant the collector
/// may reclaim the scratch's markers ([`marker_reclaimable_at`]): the token is a TTL plus [`REAP_MARGIN_MS`] old. The collector deletes the claim BEFORE it
/// reclaims a marker, so a base PUT that lands later (`If-Match` on the claim) is refused by the store: safety does not rest on this clock, only the
/// liveness of a crashed bless's name and packs does (a collector whose clock runs ahead reaps a live bless's claim: that bless fails visibly at its
/// publish and reruns).
pub open spec fn claim_reapable_spec(bless_token: int, now_ms: int) -> bool {
    scratch_marker_expired_spec(bless_token, now_ms - REAP_MARGIN_MS as int)
}

pub fn claim_reapable(bless_token: u64, now_ms: u64) -> (r: bool)
    ensures
        r == claim_reapable_spec(bless_token as int, now_ms as int),
{
    now_ms >= REAP_MARGIN_MS && scratch_marker_expired(bless_token, now_ms - REAP_MARGIN_MS)
}

/// A scratch's marker with no manifest is reclaimable exactly when its claim is reapable: one predicate, two uses (the sweep of stale claims, and the
/// reap-before-reclaim of a marker).
pub proof fn lemma_a_scratch_marker_is_reclaimed_exactly_when_its_claim_is_reapable(def: Def, token: (u64, u64), now_ms: int)
    ensures
        marker_reclaimable_at_spec(None, Holder::Scratch, def, token, now_ms) == claim_reapable_spec(token.0 as int, now_ms),
{
}

/// Liveness: the claim of a bless past its TTL and the margin is reapable (a crashed bless's name is freed).
pub proof fn lemma_a_dead_blesss_claim_is_reapable(token: int, now_ms: int)
    requires
        now_ms >= token / 65536 + SCRATCH_MARKER_TTL_MS as int + REAP_MARGIN_MS as int,
    ensures
        claim_reapable_spec(token, now_ms),
{
}

/// How old a `Creating` head's last write must be before the collector reclaims it (ms): a create goes `Live` (or is rolled back) within seconds,
/// so a head still `Creating` after a lease and the clock allowance is one whose creator died, or whose rollback delete failed and was forgotten with
/// its process. It names the packs its manifest copied and so pins them as a root until it is deleted.
pub const CREATING_REAP_MS: u64 = LEASE_TTL_MS + REAP_MARGIN_MS;

/// Whether a head is a stale `Creating` one: `creating` (its `life`), and `age_ms` since the store last wrote it. Red under `mut_creating_reaped_early`.
pub open spec fn creating_head_reapable_spec(creating: bool, age_ms: int) -> bool {
    creating && (age_ms >= CREATING_REAP_MS as int || cfg!(feature = "mut_creating_reaped_early"))
}

pub fn creating_head_reapable(creating: bool, age_ms: u64) -> (r: bool)
    ensures
        r == creating_head_reapable_spec(creating, age_ms as int),
{
    creating && (age_ms >= CREATING_REAP_MS || cfg!(feature = "mut_creating_reaped_early"))
}

/// Safety: a `Live` or `Purging` head is never reaped, and a `Creating` one only after [`CREATING_REAP_MS`]. Red under `mut_creating_reaped_early`.
pub proof fn thm_a_head_is_reaped_only_when_creating_and_stale(creating: bool, age_ms: int)
    ensures
        !creating ==> !creating_head_reapable_spec(creating, age_ms),
        creating_head_reapable_spec(creating, age_ms) ==> age_ms >= CREATING_REAP_MS as int,
{
}

/// Liveness partner: a `Creating` head older than the threshold is reaped (a forgotten failed rollback stops pinning its packs).
pub proof fn lemma_a_stale_creating_head_is_reaped(age_ms: int)
    requires
        age_ms >= CREATING_REAP_MS as int,
    ensures
        creating_head_reapable_spec(true, age_ms),
{
}

/// When a collector first saw a `Creating` head at this `(inc, ver)`: the time an EARLIER run recorded in its state file (`seen_at`), else now.
/// The metadata store keeps no write time (DynamoDB has none), and `glidefs gc` is one run per process, so the first sight must outlive the run:
/// a memory that dies with the process reads every head as just seen and `CREATING_REAP_MS` never passes. The shell writes the value back at the
/// same `(inc, ver)`, so the next run reads it. Never younger than the truth (a head was written before it was first seen), so a head is reaped
/// late and never early. Red under `mut_creating_seen_forgotten` (the first sight is always now: the in-process memory the shipped one-shot
/// collector had, which never ages a head).
pub open spec fn creating_first_seen_spec(seen_at: Option<u64>, now_ms: int) -> int {
    match seen_at {
        Some(t) => if cfg!(feature = "mut_creating_seen_forgotten") { now_ms } else { t as int },
        None => now_ms,
    }
}

pub fn creating_first_seen(seen_at: Option<u64>, now_ms: u64) -> (r: u64)
    ensures
        r as int == creating_first_seen_spec(seen_at, now_ms as int),
{
    match seen_at {
        Some(t) => if cfg!(feature = "mut_creating_seen_forgotten") { now_ms } else { t },
        None => now_ms,
    }
}

/// How long a head has been `Creating` as the collector measures it: the time since `first_seen_ms` (a clock that stepped back reads as just seen).
pub open spec fn creating_age_spec(first_seen_ms: int, now_ms: int) -> int {
    if now_ms >= first_seen_ms { now_ms - first_seen_ms } else { 0 }
}

#[allow(clippy::implicit_saturating_sub)] // verus! exec code: the form Verus verifies
pub fn creating_age(first_seen_ms: u64, now_ms: u64) -> (r: u64)
    ensures
        r as int == creating_age_spec(first_seen_ms as int, now_ms as int),
{
    if now_ms >= first_seen_ms { now_ms - first_seen_ms } else { 0 }
}

/// What this ensures, and no more: measured on the collector's own clock, a head first seen at `t` is not judged stale before `t + CREATING_REAP_MS`
/// (the age judged is the time since the recorded sight, never more). It says nothing about the create: whether a LIVE create is done by then is the
/// environment axiom `create_within_margin` (a live create goes `Live` or is rolled back within `CREATING_REAP_MS` of the collector's first sight,
/// and the clock of the collector that reaps reads no more than `REAP_MARGIN_MS` ahead of the one that first saw the head). **Safety does not rest
/// on that axiom**: a create whose head is reaped fails at its `Live` write (`HeadHandle::live`, a PUT conditional on the head's etag: the head is gone,
/// `NotFound`/`Gone`) and rolls back, so it never commits and no root names its packs (model `v51::slow_fork_reaped`, `models/tests/gc_reap_scratch.rs`).
/// The axiom only keeps that visible failure from happening to a create that was merely slow. Red under `mut_creating_reaped_early` (through
/// [`creating_head_reapable_spec`]).
pub proof fn thm_a_recorded_head_is_not_reaped_before_its_margin(t: u64, now_ms: int)
    requires
        now_ms < t as int + CREATING_REAP_MS as int,
    ensures
        !creating_head_reapable_spec(true, creating_age_spec(creating_first_seen_spec(Some(t), now_ms), now_ms)),
{
}

/// Safety: a head with no record is first seen now, so its age is 0 and it is not reaped on first sight.
pub proof fn thm_a_head_never_seen_is_not_reaped(now_ms: int)
    ensures
        creating_first_seen_spec(None, now_ms) == now_ms,
        !creating_head_reapable_spec(true, creating_age_spec(creating_first_seen_spec(None, now_ms), now_ms)),
{
}

/// Liveness partner (axiom: the collector keeps running and keeps its state file, so what a run records the next run reads): a head a run
/// recorded at `t` is reaped by a run at or after `t + CREATING_REAP_MS`. Red under `mut_creating_seen_forgotten`: with the record forgotten
/// the age is always 0 and no head is ever reaped.
pub proof fn lemma_a_recorded_head_is_reaped_by_a_later_run(t: u64, now_ms: int)
    requires
        now_ms >= t as int + CREATING_REAP_MS as int,
    ensures
        creating_head_reapable_spec(true, creating_age_spec(creating_first_seen_spec(Some(t), now_ms), now_ms)),
{
}

/// Whether a collector run visits a pool: `listed`, the object store lists an object under `exports/{pool}/`; `registered`, the metadata store lists
/// a head of it. A head is in the metadata store, not under the pool's object prefix, so a pool can hold one and no object (a fork's child that was
/// never written, its source purged): the object listing alone never visits it, and no run reaps its `Creating` head. Red under
/// `mut_gc_pools_object_listing_only`.
pub open spec fn pool_visited_spec(listed: bool, registered: bool) -> bool {
    listed || (registered && !cfg!(feature = "mut_gc_pools_object_listing_only"))
}

pub fn pool_visited(listed: bool, registered: bool) -> (r: bool)
    ensures
        r == pool_visited_spec(listed, registered),
{
    listed || (registered && !cfg!(feature = "mut_gc_pools_object_listing_only"))
}

/// Liveness partner: a pool that registers a head is visited, whatever the object store holds. A pool neither store names is not.
pub proof fn lemma_a_pool_with_a_head_is_visited(listed: bool)
    ensures
        pool_visited_spec(listed, true),
        !pool_visited_spec(false, false),
{
}

/// Where a holder's fence stamp is read: a volume's is its head, a base's is its manifest object. A bless scratch cache holds neither (it is a base
/// writer: no head, no scratch manifest) and an unknown shape has none. Red under `mut_holder_stamp_all_heads`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum StampSource {
    Head,
    Manifest,
    Nowhere,
}

pub open spec fn stamp_source_spec(holder: Holder) -> StampSource {
    match holder {
        Holder::Volume => StampSource::Head,
        Holder::Base => if cfg!(feature = "mut_holder_stamp_all_heads") { StampSource::Head } else { StampSource::Manifest },
        Holder::Scratch | Holder::Unknown => StampSource::Nowhere,
    }
}

pub fn stamp_source(holder: Holder) -> (r: StampSource)
    ensures
        r == stamp_source_spec(holder),
{
    match holder {
        Holder::Volume => StampSource::Head,
        Holder::Base => if cfg!(feature = "mut_holder_stamp_all_heads") { StampSource::Head } else { StampSource::Manifest },
        Holder::Scratch | Holder::Unknown => StampSource::Nowhere,
    }
}

/// A volume's stamp is its head, a base's is its manifest object, and neither a scratch cache nor an unknown shape has one. Red under `mut_holder_stamp_all_heads`.
pub proof fn lemma_a_stamp_is_read_where_the_holder_keeps_it()
    ensures
        stamp_source_spec(Holder::Volume) == StampSource::Head,
        stamp_source_spec(Holder::Base) == StampSource::Manifest,
        stamp_source_spec(Holder::Scratch) == StampSource::Nowhere,
        stamp_source_spec(Holder::Unknown) == StampSource::Nowhere,
{
}

/// Whether a bless's end releases the markers its own store still holds (pending after its last publish, or owed after a failed delete).
/// A bless scratch cache ends with its manifest deleted and never publishes again, and its token is no other holder's to supersede: its
/// markers would block for ever, so its own end releases them. A volume's or a base's pending markers are the next publish's.
pub open spec fn scratch_end_releases_spec(holder: Holder) -> bool {
    if cfg!(feature = "mut_scratch_markers_kept_after_drop") { false } else { holder == Holder::Scratch }
}

pub fn scratch_end_releases(holder: Holder) -> (r: bool)
    ensures
        r == scratch_end_releases_spec(holder),
{
    if cfg!(feature = "mut_scratch_markers_kept_after_drop") { false } else { matches!(holder, Holder::Scratch) }
}

/// Liveness partner of the scratch's "no manifest is not published yet" refusal: the scratch's own end releases its markers.
pub proof fn lemma_a_scratchs_own_end_releases_its_markers()
    ensures
        scratch_end_releases_spec(Holder::Scratch),
        !scratch_end_releases_spec(Holder::Volume),
        !scratch_end_releases_spec(Holder::Base),
        !scratch_end_releases_spec(Holder::Unknown),
{
}

/// The fence token a bless scratch cache holds: the bless's own token (a rising counter per base name, `acquire_lease`), so two blesses of
/// one name write different marker keys and publish under different fences, and a later bless supersedes a crashed one's markers.
pub open spec fn scratch_token_spec(bless_token: u64) -> (u64, u64) {
    if cfg!(feature = "mut_scratch_token_shared") { (0, 0) } else { (bless_token, 0) }
}

pub fn scratch_token(bless_token: u64) -> (r: (u64, u64))
    ensures
        r == scratch_token_spec(bless_token),
{
    if cfg!(feature = "mut_scratch_token_shared") { (0, 0) } else { (bless_token, 0) }
}

/// Two blesses with different tokens hold different scratch tokens (so a marker key, which carries the token, is one bless's): red under
/// `mut_scratch_token_shared`.
pub proof fn lemma_two_blesses_never_share_a_scratch_token(a: u64, b: u64)
    requires
        a != b,
    ensures
        scratch_token_spec(a) != scratch_token_spec(b),
{
}

/// The fork's recheck as the model takes it: the source read after the child's PUT, as `copy_verdict` decides it (no tomb or head is modelled: the pack
/// protocol here concerns S's presence and version; `copy_verdict`'s theorems cover the rest).
pub open spec fn fork_recheck(found: bool, same_version: bool) -> CopyVerdict {
    copy_spec(
        Via::Snapshot,
        Phase::Recheck,
        SourceRead {
            s_inc: 0,
            s: if found { SObs::Present { sameness: if same_version { Sameness::Same } else { Sameness::Differs } } } else { SObs::Absent },
            tomb: false,
            head: Head::Present { inc: 0, purging: false },
        },
    )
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
    Pu,
    Pv,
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
    /// A pack writer's pack is uploaded (marker down), its claims not yet listed.
    pub pu: int,
    /// The claims listed free; the pack not yet looked at again (`head_verdict`).
    pub pv: int,
    pub pb: int,
    pub rl: int,
    pub dm: int,
    pub rm: int,
    /// Writers whose marker was reclaimed though they can still publish (the E-fence axiom broken: a reclaim the holder's kind does not
    /// allow). Always 0 under the kernel; a reclaim of a live scratch's marker makes it 1 (`mut_scratch_marker_reclaimable`).
    pub ow: int,
    /// Every collector's pass, by token (any number; a token with no entry is a collector not yet started).
    pub cols: Map<int, Col>,
}

pub enum Ev {
    WMark,
    /// A pack writer's upload, its marker down (a blob is uploaded after its claims listing: no step of its own).
    WUp,
    /// The claims on the key listed. (`large`: a blob's upload, which this step stands for, is a multipart one.)
    WCheck { large: bool },
    /// A pack writer's HEAD after the claims listing; `failed`: the absences seen, this one included.
    WHead { failed: u32 },
    WPublish,
    WRelease,
    WAbandon { from: Ph },
    WFence { from: Ph, stamp: Option<(u64, u64)>, holder: Holder, def: Def, token: (u64, u64) },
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
        pu: 0,
        pv: 0,
        pb: 0,
        rl: 0,
        dm: 0,
        rm: 0,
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
        Ph::Pu => s.pu,
        Ph::Pv => s.pv,
        Ph::Pub => s.pb,
        Ph::Rel => s.rl,
        Ph::Dm => s.dm,
    }
}

pub open spec fn take(s: PS, from: Ph) -> PS {
    match from {
        Ph::Pm => PS { pm: s.pm - 1, ..s },
        Ph::Pu => PS { pu: s.pu - 1, ..s },
        Ph::Pv => PS { pv: s.pv - 1, ..s },
        Ph::Pub => PS { pb: s.pb - 1, ..s },
        Ph::Rel => PS { rl: s.rl - 1, ..s },
        Ph::Dm => PS { dm: s.dm - 1, ..s },
    }
}

pub open spec fn step(s: PS, e: Ev) -> PS {
    match e {
        Ev::WMark => PS { pm: s.pm + 1, ..s },
        // A pack is stored before the claims on its key are listed (the marker is down first).
        Ev::WUp => if s.kind == Kind::Pack && s.pm > 0 {
            PS { pm: s.pm - 1, pu: s.pu + 1, exists: true, ..s }
        } else {
            s
        },
        // The writer lists the claims on the key after its marker (a pack: after its upload; a blob: before its upload).
        Ev::WCheck { large } => if s.kind == Kind::Pack {
            if s.pu > 0 {
                let claim = if any_claim(s) { Slot::Claimed } else { Slot::Free };
                if upload_verdict_spec(claim, 0, 8) == UploadVerdict::Proceed {
                    PS { pu: s.pu - 1, pv: s.pv + 1, ..s }
                } else {
                    // The key is retired for it; the pack it stored stays behind, unnamed, for a collector.
                    PS { pu: s.pu - 1, ..s }
                }
            } else {
                s
            }
        } else if s.pm > 0 {
            let created = !s.exists && !large;
            let claim = if any_claim(s) { Slot::Claimed } else { Slot::Free };
            if upload_verdict_spec(claim, 0, 8) == UploadVerdict::Proceed {
                PS { pm: s.pm - 1, pb: s.pb + 1, exists: true, ..s }
            } else {
                PS { pm: s.pm - 1, exists: s.exists || created, ..s }
            }
        } else {
            s
        },
        // The look at the pack after the claims came back free: commit if it is there, upload again or give up if it is not.
        Ev::WHead { failed } => if s.kind == Kind::Pack && s.pv > 0 {
            match head_verdict_spec(s.exists, failed) {
                HeadVerdict::Commit => PS { pv: s.pv - 1, pb: s.pb + 1, ..s },
                HeadVerdict::Reupload => PS { pv: s.pv - 1, pm: s.pm + 1, ..s },
                HeadVerdict::GiveUp => PS { pv: s.pv - 1, ..s },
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
        // The collector reclaims the marker on the kernel's word. The writer is gone (its marker is `rm`) only if it truly cannot publish
        // (`can_publish_spec`, axiom E-fence per holder kind); one that still can, is `ow`: it publishes with no marker standing.
        Ev::WFence { from, stamp, holder, def, token } => if marker_reclaimable_spec(stamp, holder, def, token) && count(s, from) > 0 {
            PS { rm: s.rm + 1, ow: if can_publish_spec(stamp, holder, def, token) { s.ow + 1 } else { s.ow }, ..take(s, from) }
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
            if fork_recheck(s.sfound, s.sv == s.rv) == CopyVerdict::Commit {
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
            let c = Col { gp: Gp::Scan(None), blk: s.pm + s.pu + s.pv + s.pb + s.rl + s.dm > 0, os: false, om: false, complete: true, ..col(s, w) };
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
                match delete_decision_spec(c.claim, c.blk, c.om, c.os, c.complete) {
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
    && (scanning(c) && !c.blk ==> s.pb == 0 && s.rl == 0 && s.pv == 0)
    && (scanned_snapshots(c) && c.complete && !c.os ==> !(s.src && s.src_snap) && !s.snp)
    && (scanned_manifests(c) && c.complete && !c.om ==> !(s.src && !s.src_snap))
    && (scanned_manifests(c) && c.complete && !c.om && !c.os ==> !s.child)
    && (scanned_manifests(c) && c.complete && !c.om && !c.blk ==> !s.mnf)
    // The decision to delete, once taken, stays safe to carry out: nothing names the pack, nothing is in flight, and nothing can start.
    && (c.gp == Gp::Pending ==> !s.mnf && !s.child && !s.src && !s.snp && s.pb == 0 && s.pv == 0 && c.claim)
}

pub open spec fn inv(s: PS) -> bool {
    // A blob has no snapshot and no fork: its only root class is the OCI manifests.
    (s.kind == Kind::Blob ==> !s.src && !s.snp && !s.src_snap && !s.child && s.fork == ForkSt::Idle)
    && no_named_pack_missing(s)
    && (s.snp ==> s.exists) && (s.src ==> s.sfound) && s.rv <= s.sv
    && (s.fork != ForkSt::Idle && s.sfound && s.sv == s.rv ==> s.src)
    && (s.fork == ForkSt::Put ==> (s.exists || !s.src))
    && s.pm >= 0 && s.pu >= 0 && s.pv >= 0 && s.pb >= 0 && s.rl >= 0 && s.dm >= 0 && s.rm >= 0 && s.ow == 0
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

proof fn ev_wup(s: PS)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::WUp)),
{
    assert forall|w: int| #[trigger] col_inv(step(s, Ev::WUp), col(step(s, Ev::WUp), w)) by {
        assert(col_inv(s, col(s, w)));
    }
}

proof fn ev_whead(s: PS, failed: u32)
    requires
        inv(s),
    ensures
        inv(step(s, Ev::WHead { failed })),
{
    assert forall|w: int| #[trigger] col_inv(step(s, Ev::WHead { failed }), col(step(s, Ev::WHead { failed }), w)) by {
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

proof fn ev_wfence(s: PS, from: Ph, stamp: Option<(u64, u64)>, holder: Holder, def: Def, token: (u64, u64))
    requires
        inv(s),
    ensures
        inv(step(s, Ev::WFence { from, stamp, holder, def, token })),
{
    // E-fence per kind, checked here (not through the lemma) so the invariant itself goes red when the decision reclaims a live holder's marker.
    assert(marker_reclaimable_spec(stamp, holder, def, token) ==> !can_publish_spec(stamp, holder, def, token));
    assert forall|w: int| #[trigger] col_inv(step(s, Ev::WFence { from, stamp, holder, def, token }), col(step(s, Ev::WFence { from, stamp, holder, def, token }), w)) by {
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
        Ev::WUp => ev_wup(s),
        Ev::WCheck { large } => ev_wcheck(s, large),
        Ev::WHead { failed } => ev_whead(s, failed),
        Ev::WPublish => ev_wpublish(s),
        Ev::WRelease => ev_wrelease(s),
        Ev::WAbandon { from } => ev_wabandon(s, from),
        Ev::WFence { from, stamp, holder, def, token } => ev_wfence(s, from, stamp, holder, def, token),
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
pub proof fn lemma_a_superseded_marker_is_reclaimable(sgen: u64, slease: u64, tgen: u64, tlease: u64, holder: Holder, def: Def)
    ensures
        holder != Holder::Unknown && sgen > tgen ==> marker_reclaimable_spec(Some((sgen, slease)), holder, def, (tgen, tlease)),
        holder != Holder::Unknown && sgen == tgen && slease > tlease ==> marker_reclaimable_spec(Some((sgen, slease)), holder, def, (tgen, tlease)),
        marker_reclaimable_spec(None, Holder::Volume, Def::Absent, (tgen, tlease)),
        !marker_reclaimable_spec(None, Holder::Volume, Def::Found, (tgen, tlease)),
{
}

/// Safety (the bless scratch's marker): a marker whose holder has no definition (a base, a bless scratch cache) is never reclaimable while
/// its manifest is absent, whatever the definition read says and whatever the token: the holder has not published yet, and the pack its
/// marker guards may be named by the manifest it is about to publish. An unknown shape blocks whether or not a manifest stands. Red under
/// `mut_scratch_marker_reclaimable`.
pub proof fn lemma_a_holder_with_no_definition_never_reclaims_an_unpublished_marker(holder: Holder, def: Def, token: (u64, u64))
    requires
        holder != Holder::Volume,
    ensures
        !marker_reclaimable_spec(None, holder, def, token),
        holder == Holder::Unknown ==> forall|stamp: Option<(u64, u64)>| !marker_reclaimable_spec(stamp, holder, def, token),
{
}

/// `E-fence` per kind: a marker the collector reclaims belongs to a holder that cannot publish. This is what ties the reclaim decision to
/// safety in the model (`step` of `WFence`): red under `mut_scratch_marker_reclaimable` (a scratch with no manifest is reclaimed and may
/// publish) and `mut_unknown_reads_absent` (a volume whose definition the store did not answer is reclaimed and may publish).
pub proof fn lemma_a_reclaimable_marker_has_no_live_publisher(stamp: Option<(u64, u64)>, holder: Holder, def: Def, token: (u64, u64))
    ensures
        marker_reclaimable_spec(stamp, holder, def, token) ==> !can_publish_spec(stamp, holder, def, token),
{
}

/// The grammar of holder names, and its completeness (the liveness partner of the unknown-shape refusal): every name production writes
/// markers under is a known kind. An admitted export name is a volume, and only an admitted name is; `bases/{admitted}` is a base;
/// `bless-oci-{admitted}` and `bless-erofs-{admitted}` are scratch caches.
pub proof fn lemma_every_production_holder_name_has_a_known_kind(n: Seq<u8>, rest: Seq<u8>)
    ensures
        name_ok_spec(n) ==> holder_spec(n) == Holder::Volume,
        holder_spec(n) == Holder::Volume ==> name_ok_spec(n),
        name_ok_spec(rest) ==> holder_spec(bases_prefix() + rest) == Holder::Base,
        name_ok_spec(rest) ==> holder_spec(bless_oci() + rest) == Holder::Scratch,
        name_ok_spec(rest) ==> holder_spec(bless_erofs() + rest) == Holder::Scratch,
{
    assert((bases_prefix() + rest).subrange(0, 6) =~= bases_prefix());
    assert((bless_oci() + rest).subrange(0, 10) =~= bless_oci());
    assert((bless_erofs() + rest).subrange(0, 12) =~= bless_erofs());
    assert((bases_prefix() + rest).subrange(6, (bases_prefix() + rest).len() as int) =~= rest);
    assert((bless_oci() + rest).subrange(10, (bless_oci() + rest).len() as int) =~= rest);
    assert((bless_erofs() + rest).subrange(12, (bless_erofs() + rest).len() as int) =~= rest);
    if name_ok_spec(n) {
        if starts_with(n, bases_prefix()) {
            assert(n[5] == 47u8);
            assert(!name_char(n[5]));
        }
    }
}

/// Safety partner of the tri-state: a volume with no manifest whose definition the store did not answer for keeps its marker, whatever
/// the token. Red under `mut_unknown_reads_absent`.
pub proof fn lemma_an_unanswered_definition_never_reclaims_a_marker(token: (u64, u64))
    ensures
        !marker_reclaimable_spec(None, Holder::Volume, Def::Unknown, token),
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

/// Liveness partner of the post-claim HEAD (the refusal's completeness): a pack that is there commits; one that is gone is uploaded again
/// while tries remain, and gives up (fails loud) at the bound, so the loop ends under no fairness axiom, only the count.
pub proof fn lemma_a_present_pack_commits_and_an_absent_one_is_bounded(failed: u32)
    ensures
        head_verdict_spec(true, failed) == HeadVerdict::Commit,
        !cfg!(feature = "mut_skip_post_claim_head") && failed < bound_pack_reupload() ==> head_verdict_spec(false, failed) == HeadVerdict::Reupload,
        !cfg!(feature = "mut_skip_post_claim_head") && failed >= bound_pack_reupload() ==> head_verdict_spec(false, failed) == HeadVerdict::GiveUp,
{
}

/// The pack-id retry and the attempts kernel agree: a writer that has tried `attempt + 1` ids and found the last one claimed goes on to a fresh id
/// exactly when [`crate::attempts::next_try`] at `failed = attempt + 1` says `Again` (`attempts::Site::PackId`, the bound production passes to
/// `upload_verdict`). So the loop ends after `bound(PackId)` ids, whatever the collectors do: a claim on every id fails the upload loudly
/// (`PackClaimed`, marker removed) rather than looping. Red under `mut_attempts_off_by_one` and `mut_attempts_unbounded` (through `next_spec`).
pub proof fn lemma_a_pack_id_tries_end_at_the_bound(attempt: u32)
    requires
        attempt < u32::MAX,
    ensures
        (upload_verdict_spec(Slot::Claimed, attempt as int, crate::attempts::bound_spec(Site::PackId) as int) == UploadVerdict::FreshId)
            == (next_spec(Site::PackId, (attempt + 1) as u32, true) is Again),
{
}

pub open spec fn bound_pack_reupload() -> u32 {
    crate::attempts::bound_spec(Site::PackReupload)
}

/// Fairness axiom `writers_finish`: an in-flight writer takes its next step (check, publish, release); its pack is stored.
pub open spec fn writers_finish(s: PS) -> bool {
    s.exists
}

/// Fairness axiom `successor_arrives`: a holder that died is superseded (a newer fence token on its volume, a later bless of its base,
/// which stamps a higher token into the base manifest) or its volume is gone. A bless that crashed and is never retried and whose base
/// is never removed is outside this axiom: its markers stay until an operator abandons the base (`glidefs gc --abandon-bless`).
pub open spec fn successor_arrives(stamp: Option<(u64, u64)>, holder: Holder, def: Def, token: (u64, u64)) -> bool {
    marker_reclaimable_spec(stamp, holder, def, token)
}

pub open spec fn markers(s: PS) -> int {
    s.pm + s.pu + s.pv + s.pb + s.rl + s.dm + s.rm
}

/// Liveness: every marker leaves. A live writer's marker goes at its release after it publishes; a dead writer's marker, once its holder
/// is superseded or gone, becomes reclaimable and the next marker listing removes it.
pub proof fn lemma_every_marker_is_eventually_removed(s: PS, stamp: Option<(u64, u64)>, holder: Holder, def: Def, token: (u64, u64), large: bool, w: int)
    requires
        inv(s),
        writers_finish(s),
    ensures
        s.rl > 0 ==> markers(step(s, Ev::WRelease)) == markers(s) - 1,
        s.pb > 0 ==> markers(step(step(s, Ev::WPublish), Ev::WRelease)) == markers(s) - 1,
        s.kind == Kind::Pack && s.pm > 0 ==> step(s, Ev::WUp).pm == s.pm - 1,
        s.kind == Kind::Pack && s.pu > 0 ==> step(s, Ev::WCheck { large }).pu == s.pu - 1,
        s.kind == Kind::Blob && s.pm > 0 ==> step(s, Ev::WCheck { large }).pm == s.pm - 1,
        (s.dm > 0 && successor_arrives(stamp, holder, def, token)) ==> step(s, Ev::WFence { from: Ph::Dm, stamp, holder, def, token }).dm == s.dm - 1
            && step(s, Ev::WFence { from: Ph::Dm, stamp, holder, def, token }).rm == s.rm + 1,
        col(s, w).gp == Gp::Claimed ==> step(s, Ev::GList { w }).rm == 0,
{
}

/// Liveness partner of `Rollback` (a validator's completeness): a fork whose source is found at the version it read commits.
pub proof fn lemma_a_fork_of_an_unchanged_source_commits()
    ensures
        fork_recheck(true, true) == CopyVerdict::Commit,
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

// ---------------------------------------------------------------------------------------------------------------------------------
// The marker-then-claims order of a layer or blob writer, as types (the shells `oci::layer_store::hold_layer_for_publish` and
// `oci::blob_pool::hold_blob_for_publish`). Theorem G's writer step is: PUT the marker, THEN read the claims, THEN `upload_verdict`.
// `Marked` is what the marker PUT yields and `Marked::verdict` the only way to a verdict, so a writer cannot reach the claims decision
// without having put its marker first; `Retract` is the only licence to remove the marker, minted by the verdict (a claim stands) or by an
// unreadable claims listing, so a marker is never removed on any other ground.
// ---------------------------------------------------------------------------------------------------------------------------------

/// One bless's (or publish's) identity on its OCI pending-publish markers: a marker key carries it, so two writers of one image or tag
/// name each hold their own marker and a writer removes only its own (`Release`). Minted only by [`Owner::fresh`], from process-random
/// entropy: no constructor takes a value, so no caller names an owner (it can only copy one it was given).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Owner(u64);

impl Owner {
    /// A new owner: 64 bits from the OS-seeded `RandomState` (no I/O of ours; the std hasher's keys are random per thread and advance per call).
    pub fn fresh() -> Owner {
        use std::hash::{BuildHasher, Hasher};
        Owner(std::collections::hash_map::RandomState::new().build_hasher().finish())
    }

    pub fn token(self) -> u64 {
        self.0
    }
}

/// The writer's marker PUT landed: made only by [`Marked::put`], which performs the PUT through a [`MarkerPut`] and maps its own `Ok`
/// (there is no constructor taking a result), and it carries the writer's [`Owner`].
#[derive(Debug)]
pub struct Marked(Owner);

/// The licence to PUT one writer's marker, minted only inside [`Marked::put`] (its field is private), so the store call that takes it
/// runs only on the `Marked::put` path. It names the [`Owner`] whose marker is written.
#[derive(Debug)]
pub struct PutMark(Owner);

impl PutMark {
    pub fn owner(&self) -> Owner {
        self.0
    }
}

/// The one store call that writes a writer's marker; it takes the [`PutMark`] only [`Marked::put`] mints. The only impl is the object store's
/// (`StoreMarkers`): a trait cannot be sealed across the kernels/glidefs crate boundary without also sealing the store's own impl, so
/// `gate-sites.py` (SEALED-IMPL) fails on any other `impl MarkerPut`, since a no-op impl would mint a [`Marked`] with no PUT.
pub trait MarkerPut {
    type Error;
    fn put_marker(&self, mark: PutMark, key: &str) -> impl std::future::Future<Output = Result<(), Self::Error>> + Send;
}

/// Licence to remove the writer's own marker (`{name}.{owner}.mk`) once the descriptor or manifests naming the blob are written, or the
/// writer fails. Minted only by [`Held::Proceed`]: a writer whose marker was retracted holds none, and a licence names one owner, so a
/// writer cannot remove another writer's marker of the same name.
#[derive(Debug, PartialEq, Eq)]
#[must_use = "a Release licenses removing the marker; dropping it strands the marker"]
pub struct Release(Owner);

impl Release {
    pub fn owner(&self) -> Owner {
        self.0
    }
}

/// Licence to remove the writer's marker: a claim stands (the writer retries or gives up) or the claims could not be read.
#[derive(Debug)]
#[must_use = "a Retract licenses removing the marker; dropping it strands the marker"]
pub struct Retract(Owner);

impl Retract {
    pub fn owner(&self) -> Owner {
        self.0
    }
}

/// What the claims decided for a writer that holds its marker.
#[derive(Debug)]
pub enum Held {
    /// No claim stands: the marker stays until the descriptor or manifests naming the blob are written.
    Proceed(Release),
    /// A claim stands and tries remain: remove the marker, then hold again.
    Retry(Retract),
    /// A claim stands and no tries remain: remove the marker, then fail.
    GiveUp(Retract),
}

impl Marked {
    /// PUT `owner`'s marker at `key` through `store`: `Ok` mints the handle (only the store's own `Ok` can), an `Err` passes through
    /// (nothing landed that this writer knows of).
    pub async fn put<S: MarkerPut>(store: &S, owner: Owner, key: &str) -> Result<Marked, S::Error> {
        store.put_marker(PutMark(owner), key).await.map(|()| Marked(owner))
    }

    /// Theorem G's writer verdict ([`upload_verdict`]) on the claims read after the marker.
    pub fn verdict(self, claim: Slot, attempt: u32, max: u32) -> Held {
        match upload_verdict(claim, attempt, max) {
            UploadVerdict::Proceed => Held::Proceed(Release(self.0)),
            UploadVerdict::FreshId => Held::Retry(Retract(self.0)),
            UploadVerdict::GiveUp => Held::GiveUp(Retract(self.0)),
        }
    }

    /// The claims could not be read: nothing is known, so the marker goes.
    pub fn claims_unreadable(self) -> Retract {
        Retract(self.0)
    }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// The licence to delete what the collector decided is dead. The store's bulk delete takes these and nothing else, so no key reaches a
// DELETE except through the kernel's verdict on it: pack (`delete_decision`, `batch_keys`), own claim (`claim_fate`), stale claim
// (`stale_claim_reapable`), pending-publish marker (`marker_reclaimable_at`), layer subtree (`delete_decision`).
// ---------------------------------------------------------------------------------------------------------------------------------

verus! {

/// The licence to delete the object `key` names: built only by the mint fns below, each from the kernel's verdict on that key (a private
/// field, no `Clone`/`Copy`: a licence is spent by the delete it was minted for). `K` is whatever names the object to the performer: a
/// `(chunk, pack)`, a `(chunk, pack, token)`, a marker's path.
///
/// No mint takes a verdict: each takes the FACTS its deciding fn reads (or, for a pack, the [`PackVerdict`] only [`PackVerdict::decide`] makes),
/// calls the deciding fn itself, and its `ensures` ties the licence to that fn's spec (`Some` exactly when the spec says delete). So a licence
/// comes only from the decision, and `mut_reclaim_unjudged` (every mint licenses its key whatever the decision) fails Verus.
///
/// Mutation `mut_reclaim_unjudged`: every mint licenses its key whatever the verdict (`kernels/tests/gc_claims.rs`).
pub struct Reclaim<K> {
    key: K,
}

impl<K> Reclaim<K> {
    /// The object this licence names.
    pub closed spec fn key_spec(&self) -> K {
        self.key
    }

    /// The object this licence names.
    pub fn key(&self) -> (k: &K)
        ensures
            *k == self.key_spec(),
    {
        &self.key
    }

    /// The licence to delete the pending-publish marker `key`: only when its holder cannot publish ([`marker_reclaimable_at`]).
    pub fn marker(key: K, stamp: Option<(u64, u64)>, holder: Holder, def: Def, token: (u64, u64), now_ms: u64) -> (r: Option<Reclaim<K>>)
        ensures
            r.is_some() == marker_reclaimable_at_spec(stamp, holder, def, token, now_ms as int),
            r.is_some() ==> r.unwrap().key_spec() == key,
    {
        if cfg!(feature = "mut_reclaim_unjudged") || marker_reclaimable_at(stamp, holder, def, token, now_ms) {
            Some(Reclaim { key })
        } else {
            None
        }
    }

    /// The licence to delete the layer subtree `key`: only when the pass's second look decides `Delete` ([`delete_decision`] over the facts it read:
    /// its own claim stands, no marker blocks, no root names the layer, every root was read). The decision is made here, from the facts.
    pub fn layer(key: K, claimed: bool, blocking: bool, in_manifest: bool, in_snapshot: bool, complete: bool) -> (r: Option<Reclaim<K>>)
        ensures
            r.is_some() == (delete_decision_spec(claimed, blocking, in_manifest, in_snapshot, complete) == FinalAction::Delete),
            r.is_some() ==> r.unwrap().key_spec() == key,
    {
        let d = delete_decision(claimed, blocking, in_manifest, in_snapshot, complete);
        if cfg!(feature = "mut_reclaim_unjudged") || match d { FinalAction::Delete => true, FinalAction::Release => false } {
            Some(Reclaim { key })
        } else {
            None
        }
    }
}

/// One pack's final decision of a pass, made only by [`PackVerdict::decide`] (the facts of its second look go to [`delete_decision`]) and narrowed
/// only by [`PackVerdict::within_lease`] (a Delete the lease window does not cover is released). Private fields, no `Clone`/`Copy`: a caller cannot
/// write a `Delete` in. [`Reclaim::packs`] turns a pass's verdicts into licences.
pub struct PackVerdict {
    chunk: u32,
    pack: u64,
    action: FinalAction,
}

impl PackVerdict {
    pub closed spec fn tuple_spec(&self) -> (u32, u64, FinalAction) {
        (self.chunk, self.pack, self.action)
    }

    /// The pack `(chunk, pack)`'s decision from the facts of the second look ([`delete_decision`]).
    pub fn decide(chunk: u32, pack: u64, claimed: bool, blocking: bool, in_manifest: bool, in_snapshot: bool, complete: bool) -> (v: PackVerdict)
        ensures
            v.tuple_spec() == (chunk, pack, delete_decision_spec(claimed, blocking, in_manifest, in_snapshot, complete)),
    {
        PackVerdict { chunk, pack, action: delete_decision(claimed, blocking, in_manifest, in_snapshot, complete) }
    }

    /// The lease window (`may_act`): a Delete the window does not cover is released (nothing is sent); a Release stays one. Only ever narrows.
    pub fn within_lease(&mut self, may_act: bool)
        ensures
            final(self).tuple_spec().0 == old(self).tuple_spec().0,
            final(self).tuple_spec().1 == old(self).tuple_spec().1,
            final(self).tuple_spec().2 == (if may_act { old(self).tuple_spec().2 } else { FinalAction::Release }),
    {
        if !may_act {
            self.action = FinalAction::Release;
        }
    }

    /// Whether this pack is decided `Delete`.
    pub fn is_delete(&self) -> (b: bool)
        ensures
            b == (self.tuple_spec().2 == FinalAction::Delete),
    {
        match self.action { FinalAction::Delete => true, FinalAction::Release => false }
    }

    /// The pack's `(chunk, pack)`.
    pub fn key(&self) -> (k: (u32, u64))
        ensures
            k == (self.tuple_spec().0, self.tuple_spec().1),
    {
        (self.chunk, self.pack)
    }

    fn tuple(&self) -> (t: (u32, u64, FinalAction))
        ensures
            t == self.tuple_spec(),
    {
        (self.chunk, self.pack, if cfg!(feature = "mut_reclaim_unjudged") { FinalAction::Delete } else { self.action })
    }
}

/// The verdicts as the `(chunk, pack, decision)` triples [`batch_keys`] reads.
pub open spec fn tuples_spec(vs: Seq<PackVerdict>) -> Seq<(u32, u64, FinalAction)> {
    vs.map_values(|v: PackVerdict| v.tuple_spec())
}

impl Reclaim<(u32, u64)> {
    /// The licences to delete the packs of a pass's final decisions: exactly the packs decided `Delete` ([`batch_keys`]), in order; `None` when none is.
    #[allow(clippy::len_zero)] // verus! exec code: the form Verus verifies
    pub fn packs(verdicts: &[PackVerdict]) -> (r: Option<Vec<Reclaim<(u32, u64)>>>)
        ensures
            r.is_some() == (delete_keys_spec(tuples_spec(verdicts@)).len() > 0),
            r.is_some() ==> r.unwrap()@.len() == delete_keys_spec(tuples_spec(verdicts@)).len(),
            r.is_some() ==> forall|k: int| 0 <= k < r.unwrap()@.len() ==> #[trigger] r.unwrap()@[k].key_spec() == delete_keys_spec(tuples_spec(verdicts@))[k],
    {
        let mut ds: Vec<(u32, u64, FinalAction)> = Vec::new();
        let mut i: usize = 0;
        while i < verdicts.len()
            invariant
                0 <= i <= verdicts.len(),
                ds@ == tuples_spec(verdicts@.take(i as int)),
            decreases verdicts.len() - i,
        {
            proof {
                assert(verdicts@.take(i as int + 1).drop_last() =~= verdicts@.take(i as int));
                assert(tuples_spec(verdicts@.take(i as int + 1)) =~= tuples_spec(verdicts@.take(i as int)).push(verdicts@[i as int].tuple_spec()));
            }
            ds.push(verdicts[i].tuple());
            i += 1;
        }
        assert(verdicts@.take(verdicts.len() as int) =~= verdicts@);
        let keys = batch_keys(&ds);
        let mut out: Vec<Reclaim<(u32, u64)>> = Vec::new();
        let mut j: usize = 0;
        while j < keys.len()
            invariant
                0 <= j <= keys.len(),
                out@.len() == j,
                forall|k: int| 0 <= k < j ==> #[trigger] out@[k].key_spec() == keys@[k],
            decreases keys.len() - j,
        {
            out.push(Reclaim { key: keys[j] });
            j += 1;
        }
        if out.len() == 0 {
            None
        } else {
            Some(out)
        }
    }

    /// The licence to delete the collector's own claim on pack (`chunk`, `pack`): only when no DELETE of the pack can still apply ([`claim_fate`]).
    pub fn own_claim(chunk: u32, pack: u64, outcome: DeleteOutcome) -> (r: Option<Reclaim<(u32, u64)>>)
        ensures
            r.is_some() == (claim_fate_spec(outcome) == ClaimFate::Clear),
            r.is_some() ==> r.unwrap().key_spec() == (chunk, pack),
    {
        let fate = claim_fate(outcome);
        if cfg!(feature = "mut_reclaim_unjudged") || match fate { ClaimFate::Clear => true, ClaimFate::Keep => false } {
            Some(Reclaim { key: (chunk, pack) })
        } else {
            None
        }
    }
}

impl Reclaim<(u32, u64, u64)> {
    /// The licence to delete the claim `token` left on pack (`chunk`, `pack`) by an earlier pass: only when the pack is gone and that pass can no
    /// longer act ([`stale_claim_reapable`]).
    pub fn stale_claim(chunk: u32, pack: u64, token: u64, pack_gone: bool, now_ms: u64) -> (r: Option<Reclaim<(u32, u64, u64)>>)
        ensures
            r.is_some() == stale_claim_reapable_spec(pack_gone, token as int, now_ms as int),
            r.is_some() ==> r.unwrap().key_spec() == (chunk, pack, token),
    {
        if cfg!(feature = "mut_reclaim_unjudged") || stale_claim_reapable(pack_gone, token, now_ms) {
            Some(Reclaim { key: (chunk, pack, token) })
        } else {
            None
        }
    }
}

/// The licence for the operator's `glidefs gc --abandon-bless`: no collector pass can still act on any prefix's lease. The abandon deletes the
/// layer claims a crashed collector left and the markers a bless held (the operator asserts no bless runs: the base's claim goes first, by `If-Match`,
/// so a late base PUT is refused); a collector pass running beside it could judge a pack against a marker that is no longer there. The
/// operator's other assertion is checked rather than trusted: [`Quiet::after_leases`] is `Some` only when every lease the store holds is past
/// its expiry by [`REAP_MARGIN_MS`] (`lone_lease_reapable`: no step starts after `expires - CLAIM_BUDGET_MS`), as of the clock it is given: the abandon
/// mints a fresh one before each group of deletes. Built only there (a private field, no `Clone`/`Copy`).
///
/// Mutation `mut_abandon_ignores_lease`: the licence is minted whatever the leases say (what `main` did: nothing was read).
pub struct Quiet {
    _sealed: (),
}

/// The expiries (ms) of every lease the abandon's deletes depend on, one slice per kind: the pack collector's `{prefix}/gc.lease`, the blob
/// collector's `{prefix}/gc.oci.lease`, the layer collector's `{db}/gc.layers.lease`, and the base's bless `{db}/bless-lease/bases/{name}` (a live bless
/// holds the claim the abandon drops). A struct with no default, so a kind left out is a compile error at the caller, not an inline omission (BUG 30
/// skipped the layer and blob kinds, BUG 31b the bless). A lease that is absent is not listed. Every kind is read as LONE: the abandon deletes only
/// where no collector or bless can still act ([`lone_lease_reapable_spec`]'s `lone` is true for each kind, so none is exempted by the flag).
#[derive(Clone, Copy)]
pub struct LeaseSet<'a> {
    pub pack: &'a [u64],
    pub blob: &'a [u64],
    pub layer: &'a [u64],
    pub bless: &'a [u64],
}

/// Every lease expiry in `leases` is a plausible clock reading (`< 2^62`; one beyond it never expires) and is past by the reap margin at `now_ms`.
pub open spec fn all_reapable_spec(leases: Seq<u64>, now_ms: int) -> bool {
    forall|i: int| 0 <= i < leases.len() ==> #[trigger] leases[i] < 0x4000_0000_0000_0000 && lone_lease_reapable_spec(true, now_ms, leases[i] as int)
}

/// Every lease of every kind is reapable.
pub open spec fn quiet_spec(s: LeaseSet<'_>, now_ms: int) -> bool {
    all_reapable_spec(s.pack@, now_ms) && all_reapable_spec(s.blob@, now_ms) && all_reapable_spec(s.layer@, now_ms)
        && (cfg!(feature = "mut_quiet_skips_bless") || all_reapable_spec(s.bless@, now_ms))
}

/// Whether every expiry in `leases` is reapable at `now_ms` (the exec form of [`all_reapable_spec`]).
fn all_reapable(leases: &[u64], now_ms: u64) -> (r: bool)
    ensures
        r == all_reapable_spec(leases@, now_ms as int),
{
    let mut i: usize = 0;
    while i < leases.len()
        invariant
            0 <= i <= leases.len(),
            forall|k: int| 0 <= k < i ==> #[trigger] leases@[k] < 0x4000_0000_0000_0000 && lone_lease_reapable_spec(true, now_ms as int, leases@[k] as int),
        decreases leases.len() - i,
    {
        if leases[i] >= 0x4000_0000_0000_0000 || !lone_lease_reapable(true, now_ms, leases[i]) {
            return false;
        }
        i += 1;
    }
    true
}

impl Quiet {
    /// `leases`: the expiry (ms) of every lease found, by kind. A lease whose expiry is not a plausible clock reading (`>= 2^62`) never expires.
    pub fn after_leases(leases: LeaseSet<'_>, now_ms: u64) -> (r: Option<Quiet>)
        ensures
            r.is_some() == quiet_spec(leases, now_ms as int),
    {
        if cfg!(feature = "mut_abandon_ignores_lease") {
            return Some(Quiet { _sealed: () });
        }
        if all_reapable(leases.pack, now_ms) && all_reapable(leases.blob, now_ms) && all_reapable(leases.layer, now_ms)
            && (cfg!(feature = "mut_quiet_skips_bless") || all_reapable(leases.bless, now_ms))
        {
            Some(Quiet { _sealed: () })
        } else {
            None
        }
    }
}

/// Liveness partner of [`Quiet::after_leases`] (a validator's completeness): no lease at all is quiet, and a set of leases each past the reap margin is.
pub proof fn lemma_no_lease_and_expired_leases_are_quiet(s: LeaseSet<'_>, now_ms: int)
    requires
        forall|i: int| 0 <= i < s.pack@.len() ==> #[trigger] s.pack@[i] < 0x4000_0000_0000_0000 && now_ms >= s.pack@[i] as int + 300000,
        forall|i: int| 0 <= i < s.blob@.len() ==> #[trigger] s.blob@[i] < 0x4000_0000_0000_0000 && now_ms >= s.blob@[i] as int + 300000,
        forall|i: int| 0 <= i < s.layer@.len() ==> #[trigger] s.layer@[i] < 0x4000_0000_0000_0000 && now_ms >= s.layer@[i] as int + 300000,
        forall|i: int| 0 <= i < s.bless@.len() ==> #[trigger] s.bless@[i] < 0x4000_0000_0000_0000 && now_ms >= s.bless@[i] as int + 300000,
    ensures
        quiet_spec(s, now_ms),
{
}

} // verus!

impl<K: std::fmt::Debug> std::fmt::Debug for Reclaim<K> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Reclaim").field("key", &self.key).finish()
    }
}

impl std::fmt::Debug for Quiet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Quiet")
    }
}

impl std::fmt::Debug for PackVerdict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PackVerdict").field("chunk", &self.chunk).field("pack", &self.pack).field("action", &self.action).finish()
    }
}
