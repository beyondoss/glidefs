//! Garbage collection CLI command (v4).
//!
//! Identifies and deletes orphaned packs in S3. Operates by comparing known
//! pack files (listed from S3) against live packs (referenced by binary GLVM
//! volume manifests). Packs referenced by no manifest or snapshot are dead and
//! eligible for deletion after a grace period.
//!
//! v4 simplification: pack IDs are read directly from the binary manifest via
//! `VolumeManifest::all_pack_ids()` — zero extra S3 fetches for chunk metas.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::Instant;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use futures::StreamExt;
use rand::seq::SliceRandom;
use object_store::path::Path as ObjectPath;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

use crate::block::content_store::{put_claim, ClaimEnd, ContentStore};
use glidefs_kernels::gc_liveness::{self, Def, DeleteOutcome, FinalAction, GcAction, Holder, Quiet, Reclaim};
use crate::block::pack::PackId;
use crate::block::volume_manifest::VolumeManifest;
use crate::config::Settings;

mod pass;
mod register;
mod state;

// ---------------------------------------------------------------------------
// GC State (persisted between runs for grace period tracking; where it is kept: `gc/state.rs`)
// ---------------------------------------------------------------------------

#[derive(Debug, Default, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct GcState {
    /// Pack key ("{chunk_idx:04}/{pack_id:016x}") -> first-seen-dead ISO 8601 timestamp.
    pub(crate) dead_packs: HashMap<String, String>,
    /// Layer digest (hex) -> its dead mark (`mark_value`), in the database's state; a dead `oci/` blob, under `oci/{prefix path}/{hex}`, in its
    /// pool's. A layer is dead when no `images/*` descriptor references it.
    #[serde(default)]
    pub(crate) dead_layers: HashMap<String, String>,
    /// `{prefix}/{volume}` -> when a run first saw that head `Creating` at that `(inc, ver)` (`gc_liveness::creating_first_seen`). The metadata store
    /// keeps no write time and `glidefs gc` is one run per process, so the first sight is kept here, where the next run reads it.
    #[serde(default)]
    pub(crate) creating_seen: HashMap<String, CreatingSeen>,
}

/// The head a collector run first saw `Creating`: its incarnation (hex) and version, and the clock (ms) of the first sight. A head written since
/// (another version) or created anew (another incarnation) is a different head and starts its age again.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct CreatingSeen {
    pub(crate) inc: String,
    pub(crate) ver: u64,
    pub(crate) at_ms: u64,
}

/// Format a composite key for a (chunk_idx, pack_id) pair.
fn pack_key(chunk_idx: u32, pack_id: PackId) -> String {
    format!("{chunk_idx:04}/{pack_id:016x}")
}

impl GcState {
    fn is_empty(&self) -> bool {
        self.dead_packs.is_empty() && self.dead_layers.is_empty() && self.creating_seen.is_empty()
    }

    #[cfg(test)]
    fn mark_dead_pack(&mut self, chunk_idx: u32, pack_id: PackId) {
        let key = pack_key(chunk_idx, pack_id);
        self.dead_packs
            .entry(key)
            .or_insert_with(|| Utc::now().to_rfc3339());
    }

    #[cfg(test)]
    fn mark_alive_pack(&mut self, chunk_idx: u32, pack_id: PackId) {
        self.dead_packs.remove(&pack_key(chunk_idx, pack_id));
    }

    #[cfg(test)]
    fn is_pack_eligible(
        &self,
        chunk_idx: u32,
        pack_id: PackId,
        grace_period: Duration,
    ) -> bool {
        let key = pack_key(chunk_idx, pack_id);
        Self::is_key_eligible(&self.dead_packs, &key, grace_period)
    }

    #[cfg(test)]
    fn is_key_eligible(map: &HashMap<String, String>, key: &str, grace_period: Duration) -> bool {
        let written = map.get(key).and_then(|v| v.split_once('@')).and_then(|(_, of)| of.parse().ok()).unwrap_or_else(Utc::now);
        mark_of(map.get(key), written, Utc::now(), grace_period).1
    }

    #[cfg(test)]
    fn is_layer_eligible(&self, digest_hex: &str, grace_period: Duration) -> bool {
        Self::is_key_eligible(&self.dead_layers, digest_hex, grace_period)
    }
}

// ---------------------------------------------------------------------------
// GC State Delta (collected per-prefix, merged after parallel execution)
// ---------------------------------------------------------------------------

#[derive(Debug, Default)]
pub(crate) struct GcStateDelta {
    /// Packs newly seen as dead: (key, timestamp)
    newly_dead_packs: Vec<(String, String)>,
    /// Marks to drop: the pack is referenced again, is gone, or the mark was of an earlier object under its key
    revived_packs: Vec<String>,
    /// Packs successfully deleted
    deleted_packs: Vec<String>,
    /// Layers (by hex digest) newly seen as dead: (digest, timestamp)
    newly_dead_layers: Vec<(String, String)>,
    /// Layer and blob marks to drop, for the same reasons
    revived_layers: Vec<String>,
    /// Layers successfully deleted
    deleted_layers: Vec<String>,
    /// `Creating` heads this run saw and has not reaped: the first sight to keep (`GcState::creating_seen`).
    creating_seen: Vec<(String, CreatingSeen)>,
    /// `Creating` heads of the state that this run found reaped, written since, `Live`, `Purging` or gone: their record goes.
    creating_forgotten: Vec<String>,
}

impl GcStateDelta {
    fn merge(&mut self, other: GcStateDelta) {
        self.newly_dead_packs.extend(other.newly_dead_packs);
        self.revived_packs.extend(other.revived_packs);
        self.deleted_packs.extend(other.deleted_packs);
        self.newly_dead_layers.extend(other.newly_dead_layers);
        self.revived_layers.extend(other.revived_layers);
        self.deleted_layers.extend(other.deleted_layers);
        self.creating_seen.extend(other.creating_seen);
        self.creating_forgotten.extend(other.creating_forgotten);
    }
}

impl GcState {
    pub(crate) fn apply_delta(&mut self, delta: GcStateDelta) {
        // A revived pack's mark is void; a pack marked in the same pass (restarted) takes its new timestamp.
        for key in delta.revived_packs {
            self.dead_packs.remove(&key);
        }
        for (key, ts) in delta.newly_dead_packs {
            self.dead_packs.entry(key).or_insert(ts);
        }
        for key in delta.deleted_packs {
            self.dead_packs.remove(&key);
        }
        for digest in delta.revived_layers {
            self.dead_layers.remove(&digest);
        }
        for (digest, ts) in delta.newly_dead_layers {
            self.dead_layers.entry(digest).or_insert(ts);
        }
        for digest in delta.deleted_layers {
            self.dead_layers.remove(&digest);
        }
        for key in delta.creating_forgotten {
            self.creating_seen.remove(&key);
        }
        for (key, seen) in delta.creating_seen {
            self.creating_seen.insert(key, seen);
        }
    }
}

// ---------------------------------------------------------------------------
// GC Statistics
// ---------------------------------------------------------------------------

#[derive(Debug, Default)]
struct GcStats {
    prefixes_scanned: usize,
    manifests_scanned: usize,
    manifest_errors: usize,
    /// Markers held by a base or bless scratch cache with no manifest (not published yet, or its holder is gone and nothing released them: a
    /// crashed bless; `glidefs gc --abandon-bless`), and markers whose holder name is no known kind. Both block their pack.
    markers_held_unpublished: usize,
    markers_unknown_holder: usize,
    /// Packs blocked because their marker listing errored (kept, retried next pass).
    markers_unreadable: usize,
    /// Dead markers whose delete failed (they stay, retried next pass).
    markers_undeleted: usize,
    /// Own claims that could not be written (the pass releases instead of deleting).
    claims_failed: usize,
    /// Collector leases taken (one per pass that claims a pack).
    leases_taken: usize,
    /// Lone `gc.lease` objects deleted once expired (a prefix its purge emptied).
    leases_reaped: usize,
    /// Lone leases not yet reapable (their pass may still act, or the margin has not passed): counted while they wait.
    leases_waiting: usize,
    /// Claims or deletes a pass did not start because its lease would expire first (left to the next pass).
    claims_expired: usize,
    /// `chunks/` passes whose pass record did not begin them (`gc_scan::record_begins`): every pack kept.
    chunks_record_not_begun: usize,
    /// `chunks/` passes whose own record was gone or unreadable at the recheck before the deletes (`gc_scan::record_stands`): every pack kept.
    chunks_record_lost: usize,
    /// `chunks/` pass records that could not be deleted: logged at error; the next process start of this collector id reaps it, and until then it
    /// defers the removal of snapshot objects (a leak, never a loss).
    chunks_record_undeleted: usize,
    /// Lone leases that could not be listed or deleted: logged at error, retried next pass.
    leases_unreaped: usize,
    /// Prefixes whose reconcile failed (the run's other prefixes still collected and their state deltas persisted); the run exits non-zero.
    prefix_failures: usize,
    /// Corrupt `gc.lease` objects met this run (a prefix's acquire or a lone-lease settle refused to act on one): an operator clears each.
    corrupt_leases: usize,
    /// Own layer or blob claims whose delete failed on every try (`attempts::Site::ClaimRelease`): only the owner's token may remove a claim
    /// and the next pass has a new token, so the claim stays and stops a bless or publish of that digest until an operator's abandon.
    claims_undeleted: usize,
    /// Packs decided `Delete` whose bulk DELETE the store did not confirm: they stay in the store (not counted as deleted) and the next pass reclaims them.
    pack_deletes_failed: usize,
    /// Own claims kept because their pack's DELETE failed or is unconfirmed (it may still land): they stay as tombstones, logged at warn.
    claims_kept: usize,
    stale_claims_removed: usize,
    stale_claims_undeleted: usize,
    /// Packs decided `Delete` whose DELETE was not sent because the circuit breaker is open (nothing in flight; the packs stay for the next pass).
    deletes_not_sent: usize,
    /// Claims refused because a claim already stood under this pass's token (two passes holding one token): counted in `claims_failed` too.
    token_collisions: usize,
    /// Deletes the shared budget refused (the item is left for the next pass).
    budget_denied: usize,
    live_packs: usize,
    known_packs: usize,
    dead_found: usize,
    eligible_for_deletion: usize,
    packs_deleted: usize,
    snapshots_checked: usize,
    // Shared-layer pool (layered OCI bless).
    live_layers: usize,
    dead_layers_found: usize,
    eligible_layers: usize,
    layers_deleted: usize,
    // The `oci/` blobs of an export (published OCI images).
    live_oci_blobs: usize,
    oci_blobs_dead_found: usize,
    oci_blobs_deleted: usize,
    // The snapshot index (`index/snapshots/`): entries read, those whose manifest is gone, those deleted.
    index_entries_checked: usize,
    index_orphans_found: usize,
    index_orphans_deleted: usize,
    /// Index entries the sweep could not judge (unreadable, unparsable, naming another key, manifest HEAD failed): left, retried next pass.
    index_unreadable: usize,
    /// Orphaned index entries whose conditional delete failed: left, retried next pass.
    index_deletes_failed: usize,
    /// Stale `Creating` heads deleted (a failed fork's child whose rollback was lost), and those that could not be read or deleted (retried next pass).
    creating_heads_reaped: usize,
    creating_heads_failed: usize,
    /// Bless claims on a base name deleted because their bless is dead (`gc_liveness::claim_reapable`), and those that could not be deleted: the
    /// scratch's markers stay (its packs are kept) and the claim is retried next pass.
    base_claims_reaped: usize,
    base_claims_failed: usize,
    /// Prefixes the total-wipe guard refused (no head, yet packs or snapshots): nothing in them was judged or deleted, and the run exits non-zero.
    total_wipe_refused: usize,
    /// Head listings the run's pools waited on that failed (`register`): those pools kept everything.
    head_listings_failed: usize,
    /// Root scans whose head listing held no head.
    empty_head_listings: usize,
    // The v5.1 `p/` pass (`gc_pass::Gc`, `gc/pass.rs`): passes that ended with a verdict, passes that did not (nothing deleted by them), and what the
    // last pass of each pool found and removed.
    passes_done: usize,
    pass_no_verdict: usize,
    pass_own_record_lost: usize,
    /// Pools (or `p/` passes) refused because the pool holds a key of no family this build knows ([`unknown_family`]).
    unknown_keys_refused: usize,
    pass_candidates: usize,
    pass_heads: usize,
    pass_packs_deleted: usize,
    pass_snapshots_removed: usize,
    pass_tombs_removed: usize,
    pass_deletes_failed: usize,
    pass_snapshots_waiting: usize,
    /// What the last pass of each pool left unnamed and undeleted (summed over pools): `glidefs_gc_pending_unnamed_packs` and its bytes (s4.6).
    pass_pending_unnamed: usize,
    pass_pending_unnamed_bytes: u64,
    /// Keys of a licensed delete the run's `--max-deletes` budget refused (left for the next run).
    pass_budget_denied: usize,
    /// `oci/` blobs decided dead whose DELETE failed: they stay, retried next run.
    blob_deletes_failed: usize,
    /// Scans of a pool's roots that did not finish (a root that cannot be read, a pass record that did not stand): everything they guard was kept.
    roots_incomplete: usize,
    /// Bytes of the packs and spills deleted.
    bytes_deleted: u64,
    /// State objects that could not be read, parsed, saved or removed, and those another run saved first (`gc/state.rs`).
    state_failures: usize,
    state_superseded: usize,
    // The run's coverage: set by `gc_orchestrate` alone.
    discovered: bool,
    pools_found: usize,
    pools_judged: usize,
    pools_unjudged: Vec<String>,
    /// The database-wide sweeps (layers, snapshot index) that did not run to the end.
    sweeps_unfinished: usize,
    stopped: bool,
}

impl GcStats {
    fn merge(&mut self, other: GcStats) {
        // The pattern names every count: a new one does not compile until it is merged. The coverage fields are set by `gc_orchestrate` alone.
        let GcStats {
            prefixes_scanned,
            manifests_scanned,
            manifest_errors,
            markers_held_unpublished,
            markers_unknown_holder,
            markers_unreadable,
            markers_undeleted,
            claims_failed,
            leases_taken,
            leases_reaped,
            leases_waiting,
            claims_expired,
            chunks_record_not_begun,
            chunks_record_lost,
            chunks_record_undeleted,
            leases_unreaped,
            prefix_failures,
            corrupt_leases,
            claims_undeleted,
            pack_deletes_failed,
            claims_kept,
            stale_claims_removed,
            stale_claims_undeleted,
            deletes_not_sent,
            token_collisions,
            budget_denied,
            live_packs,
            known_packs,
            dead_found,
            eligible_for_deletion,
            packs_deleted,
            snapshots_checked,
            live_layers,
            dead_layers_found,
            eligible_layers,
            layers_deleted,
            live_oci_blobs,
            oci_blobs_dead_found,
            oci_blobs_deleted,
            index_entries_checked,
            index_orphans_found,
            index_orphans_deleted,
            index_unreadable,
            index_deletes_failed,
            creating_heads_reaped,
            creating_heads_failed,
            base_claims_reaped,
            base_claims_failed,
            total_wipe_refused,
            head_listings_failed,
            empty_head_listings,
            passes_done,
            pass_no_verdict,
            pass_own_record_lost,
            unknown_keys_refused,
            pass_candidates,
            pass_heads,
            pass_packs_deleted,
            pass_snapshots_removed,
            pass_tombs_removed,
            pass_deletes_failed,
            pass_snapshots_waiting,
            pass_pending_unnamed,
            pass_pending_unnamed_bytes,
            pass_budget_denied,
            blob_deletes_failed,
            roots_incomplete,
            bytes_deleted,
            state_failures,
            state_superseded,
            discovered: _,
            pools_found: _,
            pools_judged: _,
            pools_unjudged: _,
            sweeps_unfinished,
            stopped: _,
        } = other;
        self.prefixes_scanned += prefixes_scanned;
        self.manifests_scanned += manifests_scanned;
        self.manifest_errors += manifest_errors;
        self.markers_held_unpublished += markers_held_unpublished;
        self.markers_unknown_holder += markers_unknown_holder;
        self.markers_unreadable += markers_unreadable;
        self.markers_undeleted += markers_undeleted;
        self.claims_failed += claims_failed;
        self.leases_taken += leases_taken;
        self.leases_reaped += leases_reaped;
        self.leases_waiting += leases_waiting;
        self.claims_expired += claims_expired;
        self.chunks_record_not_begun += chunks_record_not_begun;
        self.chunks_record_lost += chunks_record_lost;
        self.chunks_record_undeleted += chunks_record_undeleted;
        self.leases_unreaped += leases_unreaped;
        self.prefix_failures += prefix_failures;
        self.corrupt_leases += corrupt_leases;
        self.claims_undeleted += claims_undeleted;
        self.pack_deletes_failed += pack_deletes_failed;
        self.claims_kept += claims_kept;
        self.stale_claims_removed += stale_claims_removed;
        self.stale_claims_undeleted += stale_claims_undeleted;
        self.deletes_not_sent += deletes_not_sent;
        self.token_collisions += token_collisions;
        self.budget_denied += budget_denied;
        self.live_packs += live_packs;
        self.known_packs += known_packs;
        self.dead_found += dead_found;
        self.eligible_for_deletion += eligible_for_deletion;
        self.packs_deleted += packs_deleted;
        self.snapshots_checked += snapshots_checked;
        self.live_layers += live_layers;
        self.dead_layers_found += dead_layers_found;
        self.eligible_layers += eligible_layers;
        self.layers_deleted += layers_deleted;
        self.live_oci_blobs += live_oci_blobs;
        self.oci_blobs_dead_found += oci_blobs_dead_found;
        self.oci_blobs_deleted += oci_blobs_deleted;
        self.index_entries_checked += index_entries_checked;
        self.index_orphans_found += index_orphans_found;
        self.index_orphans_deleted += index_orphans_deleted;
        self.index_unreadable += index_unreadable;
        self.index_deletes_failed += index_deletes_failed;
        self.creating_heads_reaped += creating_heads_reaped;
        self.creating_heads_failed += creating_heads_failed;
        self.base_claims_reaped += base_claims_reaped;
        self.base_claims_failed += base_claims_failed;
        self.total_wipe_refused += total_wipe_refused;
        self.head_listings_failed += head_listings_failed;
        self.empty_head_listings += empty_head_listings;
        self.passes_done += passes_done;
        self.pass_no_verdict += pass_no_verdict;
        self.pass_own_record_lost += pass_own_record_lost;
        self.unknown_keys_refused += unknown_keys_refused;
        self.pass_candidates += pass_candidates;
        self.pass_heads += pass_heads;
        self.pass_packs_deleted += pass_packs_deleted;
        self.pass_snapshots_removed += pass_snapshots_removed;
        self.pass_tombs_removed += pass_tombs_removed;
        self.pass_deletes_failed += pass_deletes_failed;
        self.pass_snapshots_waiting += pass_snapshots_waiting;
        self.pass_pending_unnamed += pass_pending_unnamed;
        self.pass_pending_unnamed_bytes = self.pass_pending_unnamed_bytes.saturating_add(pass_pending_unnamed_bytes);
        self.pass_budget_denied += pass_budget_denied;
        self.blob_deletes_failed += blob_deletes_failed;
        self.roots_incomplete += roots_incomplete;
        self.bytes_deleted += bytes_deleted;
        self.state_failures += state_failures;
        self.state_superseded += state_superseded;
        self.sweeps_unfinished += sweeps_unfinished;
    }

    /// The one place that sorts a run's counts: what left something unjudged, and what else was tried and did not happen. Every other count is a
    /// safe outcome of a healthy run (kept because a publish is under way, waiting out a margin, left by `--max-deletes`) or part of one listed here.
    /// The pattern names every field: a new one does not compile until it is sorted.
    fn faults(&self) -> Faults {
        let GcStats {
            prefixes_scanned: _,
            manifests_scanned: _,
            manifest_errors,
            markers_held_unpublished: _,
            markers_unknown_holder,
            markers_unreadable,
            markers_undeleted,
            claims_failed,
            leases_taken: _,
            leases_reaped: _,
            leases_waiting: _,
            claims_expired,
            chunks_record_not_begun,
            chunks_record_lost,
            chunks_record_undeleted,
            leases_unreaped,
            prefix_failures,
            corrupt_leases: _,
            claims_undeleted,
            pack_deletes_failed,
            claims_kept,
            stale_claims_removed: _,
            stale_claims_undeleted,
            deletes_not_sent,
            token_collisions: _,
            budget_denied: _,
            live_packs: _,
            known_packs: _,
            dead_found: _,
            eligible_for_deletion: _,
            packs_deleted: _,
            snapshots_checked: _,
            live_layers: _,
            dead_layers_found: _,
            eligible_layers: _,
            layers_deleted: _,
            live_oci_blobs: _,
            oci_blobs_dead_found: _,
            oci_blobs_deleted: _,
            index_entries_checked: _,
            index_orphans_found: _,
            index_orphans_deleted: _,
            index_unreadable,
            index_deletes_failed,
            creating_heads_reaped: _,
            creating_heads_failed,
            base_claims_reaped: _,
            base_claims_failed,
            total_wipe_refused,
            head_listings_failed,
            empty_head_listings: _,
            passes_done: _,
            pass_no_verdict,
            pass_own_record_lost: _,
            unknown_keys_refused,
            pass_candidates: _,
            pass_heads: _,
            pass_packs_deleted: _,
            pass_snapshots_removed: _,
            pass_tombs_removed: _,
            pass_deletes_failed,
            pass_snapshots_waiting: _,
            pass_pending_unnamed: _,
            pass_pending_unnamed_bytes: _,
            pass_budget_denied,
            blob_deletes_failed,
            roots_incomplete,
            bytes_deleted: _,
            state_failures,
            state_superseded: _,
            discovered: _,
            pools_found: _,
            pools_judged: _,
            pools_unjudged: _,
            sweeps_unfinished: _,
            stopped: _,
        } = self;
        let present = |counts: &[(&'static str, usize)]| counts.iter().copied().filter(|(_, n)| *n > 0).collect();
        Faults {
            unjudged: present(&[
                ("total_wipe_refused", *total_wipe_refused),
                ("unknown_keys_refused", *unknown_keys_refused),
                ("head_listings_failed", *head_listings_failed),
                ("manifest_errors", *manifest_errors),
                ("claims_expired", *claims_expired),
                ("chunks_record_not_begun", *chunks_record_not_begun),
                ("chunks_record_lost", *chunks_record_lost),
                ("pass_no_verdict", *pass_no_verdict),
                ("roots_incomplete", *roots_incomplete),
            ]),
            failed: present(&[
                ("prefix_failures", *prefix_failures),
                ("markers_unknown_holder", *markers_unknown_holder),
                ("markers_unreadable", *markers_unreadable),
                ("markers_undeleted", *markers_undeleted),
                ("claims_failed", *claims_failed),
                ("claims_undeleted", *claims_undeleted),
                ("claims_kept", *claims_kept),
                ("pack_deletes_failed", *pack_deletes_failed),
                ("blob_deletes_failed", *blob_deletes_failed),
                ("deletes_not_sent", *deletes_not_sent),
                ("stale_claims_undeleted", *stale_claims_undeleted),
                ("chunks_record_undeleted", *chunks_record_undeleted),
                ("leases_unreaped", *leases_unreaped),
                ("creating_heads_failed", *creating_heads_failed),
                ("base_claims_failed", *base_claims_failed),
                ("index_unreadable", *index_unreadable),
                ("index_deletes_failed", *index_deletes_failed),
                // A key the delete budget refused is counted among a pass's failed deletes too: the limit is not a failure.
                ("pass_deletes_failed", pass_deletes_failed.saturating_sub(*pass_budget_denied)),
                ("state_failures", *state_failures),
            ]),
        }
    }

    /// `(complete, ok)`: whether every dead object the run may delete was looked at, and whether it may exit 0 (`gc_state::run_verdict`).
    fn verdict(&self) -> (bool, bool) {
        let faults = self.faults();
        glidefs_kernels::gc_state::run_verdict(
            self.pools_found,
            self.pools_judged,
            // A sweep that ran to its end may have left objects unjudged too (its lease expired), and no pool counts that.
            self.sweeps_unfinished == 0 && faults.unjudged.is_empty(),
            self.stopped,
            self.limit_reached(),
            faults.unjudged.is_empty() && faults.failed.is_empty(),
        )
    }

    /// Whether `--max-deletes` left something. A stopped run takes the budget away itself: what that refused is not the limit's.
    fn limit_reached(&self) -> bool {
        !self.stopped && self.budget_denied + self.pass_budget_denied > 0
    }
}

/// Counts of a run that are not zero, by name (`GcStats::faults`).
struct Faults {
    /// Something a root or a step guards was not judged: a pool with one of these is not covered.
    unjudged: Vec<(&'static str, usize)>,
    /// Tried and did not happen.
    failed: Vec<(&'static str, usize)>,
}

// ---------------------------------------------------------------------------
// Entry point
// ---------------------------------------------------------------------------

pub async fn run_gc(
    config_path: PathBuf,
    dry_run: bool,
    grace_period_str: String,
    max_deletes: usize,
    abandon_bless: Option<String>,
    pool_drained: Vec<String>,
    collector_id: Option<String>,
    quarantine: Vec<String>,
    metrics_file: Option<PathBuf>,
) -> Result<()> {
    use std::io::IsTerminal;
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or(tracing_subscriber::EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        // A log collector matches field names: no colour codes in what a task writes.
        .with_ansi(std::io::stderr().is_terminal())
        .init();

    let started = Instant::now();
    let stop = stop_on_signal()?;
    let abandoning = abandon_bless.is_some();
    let mut stats = GcStats::default();
    let result = async {
        run(config_path, dry_run, grace_period_str, max_deletes, abandon_bless, pool_drained, collector_id, quarantine, &stop, &mut stats).await?;
        if abandoning {
            return Ok(());
        }
        if let Some(path) = &metrics_file {
            write_metrics_file(path, gauge_of(&stats), (stats.prefix_failures, stats.corrupt_leases))?;
        }
        exit_verdict(&stats)
    }
    .await;
    if !abandoning {
        summarise(&stats, result.is_ok(), dry_run, started.elapsed());
    }
    result
}

/// Cancelled by SIGTERM (a stopped task) or SIGINT.
fn stop_on_signal() -> Result<CancellationToken> {
    use tokio::signal::unix::{SignalKind, signal};
    let stop = CancellationToken::new();
    let mut term = signal(SignalKind::terminate())?;
    let mut int = signal(SignalKind::interrupt())?;
    let cancel = stop.clone();
    tokio::spawn(async move {
        tokio::select! {
            _ = term.recv() => {}
            _ = int.recv() => {}
        }
        warn!("told to stop: finishing what is under way, saving, and exiting non-zero");
        cancel.cancel();
    });
    Ok(stop)
}

/// The run's last line, one per run. Its message and `field=value` pairs are a contract: the alarms of the scheduled job match them as text
/// (pinned by `the_summary_line_is_what_the_alarms_match`).
fn summarise(stats: &GcStats, ok: bool, dry_run: bool, took: Duration) {
    info!(
        ok,
        // A run that failed before it discovered the pools covered nothing.
        complete = stats.discovered && stats.verdict().0,
        limit_reached = stats.limit_reached(),
        stopped = stats.stopped,
        dry_run,
        pools_found = stats.pools_found,
        pools_judged = stats.pools_judged,
        pools_missed = stats.pools_found - stats.pools_judged,
        packs_deleted = stats.packs_deleted + stats.pass_packs_deleted,
        bytes_deleted = stats.bytes_deleted,
        deletes_left_over = if stats.limit_reached() { stats.budget_denied + stats.pass_budget_denied } else { 0 },
        failures = { let f = stats.faults(); f.unjudged.iter().chain(&f.failed).map(|(_, n)| n).sum::<usize>() },
        state_superseded = stats.state_superseded,
        seconds = took.as_secs(),
        "gc_run_summary"
    );
}

#[allow(clippy::too_many_arguments)]
async fn run(
    config_path: PathBuf,
    dry_run: bool,
    grace_period_str: String,
    max_deletes: usize,
    abandon_bless: Option<String>,
    pool_drained: Vec<String>,
    collector_id: Option<String>,
    quarantine: Vec<String>,
    stop: &CancellationToken,
    out: &mut GcStats,
) -> Result<()> {
    let grace_period = parse_duration(&grace_period_str)?;

    info!(
        dry_run,
        grace_period_secs = grace_period.as_secs(),
        max_deletes,
        "starting GC"
    );

    // Load config and create object store
    let settings = Settings::from_file(&config_path)
        .with_context(|| format!("Failed to load config from {}", config_path.display()))?;

    let url = settings.storage.url.clone();
    let opened = settings.open_store()?;
    // The collector deletes at a version (dead blesses' claims, index entries): a store with no such DELETE is refused here, before any pass.
    let cond_delete: Arc<dyn crate::metastore::CondDelete> = opened.required_ops()?;
    let index_delete = Some(&*cond_delete);
    let (object_store, path_from_url) = (opened.store, opened.path);
    let db_path = path_from_url.to_string();
    // The head register's store: the daemon's `[metastore]`, opened (and, on DynamoDB, paired) before anything is judged against it.
    // Opening waits for a table that does not answer: a stop ends the wait.
    let metadata = settings.metastore.clone().unwrap_or_default();
    let metadata_url = url.parse()?;
    let metastore = tokio::select! {
        opened = crate::metastore::open(
            &metadata,
            &metadata_url,
            settings.cloud_provider_env_vars(),
            Some(settings.storage.connect_timeout()),
            Some(settings.storage.request_timeout()),
        ) => opened?,
        () = stop.cancelled() => {
            out.stopped = true;
            anyhow::bail!("stopped while opening the metadata store");
        }
    };

    if let Some(base) = abandon_bless {
        let (removed, left) = tokio::select! {
            done = abandon_bless_markers(&object_store, &db_path, &base, &cond_delete) => done?,
            () = stop.cancelled() => anyhow::bail!("stopped while abandoning the bless of '{base}': rerun"),
        };
        println!("Abandoned {removed} pending-publish markers and claims of base '{base}' ({left} claim(s) left: not the claim read)");
        return Ok(());
    }

    // The `p/` collector's identity (DESIGN-v5.1 s5.1): configured, stable across restarts; the boot nonce is this process's.
    let collector_id = collector_id.context("--collector-id is required: it names this collector's pass records (P/gc.pass/{id}/), stable across restarts")?;
    let collector = pass::Collector::new(&collector_id, quarantine)?;

    let stats = gc_orchestrate(
        &object_store,
        &db_path,
        grace_period,
        max_deletes,
        dry_run,
        index_delete,
        Some(&metastore),
        &pool_drained,
        &cond_delete,
        &collector,
        stop,
    )
    .await?;

    // Report
    println!("\n--- GC Report ---");
    if dry_run {
        println!("MODE: DRY RUN (no deletions performed)");
    }
    println!("Prefixes scanned:        {}", stats.prefixes_scanned);
    println!("Manifests scanned:       {}", stats.manifests_scanned);
    println!("Stale creating heads:    {} reaped, {} failed", stats.creating_heads_reaped, stats.creating_heads_failed);
    println!("Dead bless claims:       {} reaped, {} failed", stats.base_claims_reaped, stats.base_claims_failed);
    println!("Total-wipe refusals:     {}", stats.total_wipe_refused);
    println!("Head listings failed:    {}", stats.head_listings_failed);
    println!("p/ passes with a verdict: {}", stats.passes_done);
    println!("p/ passes with none:     {} (own record lost: {}, keys this build does not know: {})", stats.pass_no_verdict, stats.pass_own_record_lost, stats.unknown_keys_refused);
    println!("p/ candidates listed:    {}", stats.pass_candidates);
    println!("p/ heads read:           {}", stats.pass_heads);
    println!("p/ packs deleted:        {}", stats.pass_packs_deleted);
    println!("p/ deletes failed:       {} (budget denied: {})", stats.pass_deletes_failed, stats.pass_budget_denied);
    println!("s/ snapshots removed:    {} (waiting on an open pass record: {}), tombs removed: {}", stats.pass_snapshots_removed, stats.pass_snapshots_waiting, stats.pass_tombs_removed);
    println!("Manifest parse errors:   {}", stats.manifest_errors);
    println!("Markers held by an unpublished base or scratch: {}", stats.markers_held_unpublished);
    println!("Markers with an unknown holder name: {}", stats.markers_unknown_holder);
    println!("Markers unreadable:      {}", stats.markers_unreadable);
    println!("Markers undeleted:       {}", stats.markers_undeleted);
    println!("Leases reaped:           {}", stats.leases_reaped);
    println!("Leases waiting:          {}", stats.leases_waiting);
    println!("Leases unreaped:         {}", stats.leases_unreaped);
    println!("Prefix failures:         {} ({} corrupt lease(s))", stats.prefix_failures, stats.corrupt_leases);
    println!("Claims past lease expiry:{}", stats.claims_expired);
    println!("Chunks record not begun: {}", stats.chunks_record_not_begun);
    println!("Chunks record lost:      {}", stats.chunks_record_lost);
    println!("Chunks record undeleted: {}", stats.chunks_record_undeleted);
    println!("Claims failed:           {}", stats.claims_failed);
    println!("Claims undeleted:        {}", stats.claims_undeleted);
    println!("Pack deletes failed:     {}", stats.pack_deletes_failed);
    println!("Claims kept (delete open): {}", stats.claims_kept);
    println!("Stale claims removed: {} (undeleted: {})", stats.stale_claims_removed, stats.stale_claims_undeleted);
    println!("Deletes not sent:        {}", stats.deletes_not_sent);
    println!("Budget denied:           {}", stats.budget_denied);
    println!("Token collisions:        {}", stats.token_collisions);
    println!("Live packs:              {}", stats.live_packs);
    println!("Snapshots checked:       {}", stats.snapshots_checked);
    println!("Known packs:             {}", stats.known_packs);
    println!("Dead packs found:        {}", stats.dead_found);
    println!("Eligible for deletion:   {}", stats.eligible_for_deletion);
    println!("Packs deleted:           {}", stats.packs_deleted);
    println!("Live layers:             {}", stats.live_layers);
    println!("Dead layers found:       {}", stats.dead_layers_found);
    println!("Eligible layers:         {}", stats.eligible_layers);
    println!("Layers deleted:          {}", stats.layers_deleted);
    println!("Index entries checked:   {}", stats.index_entries_checked);
    println!("Orphan index entries:    {}", stats.index_orphans_found);
    println!("Orphan entries deleted:  {}", stats.index_orphans_deleted);
    println!("Index entries unreadable:{}", stats.index_unreadable);
    println!("Index deletes failed:    {}", stats.index_deletes_failed);
    println!("Pools judged:            {} of {}", stats.pools_judged, stats.pools_found);
    println!("Bytes deleted:           {}", stats.bytes_deleted);
    println!("State objects:           {} failed, {} saved by another run first", stats.state_failures, stats.state_superseded);

    *out = stats;
    Ok(())
}

/// The run's exit status, from its report (`GcStats::verdict`): anything that left something unjudged or did not happen is the run's error
/// (non-zero exit), after every other prefix has collected and saved its state. Reaching `--max-deletes` alone is not.
fn exit_verdict(stats: &GcStats) -> Result<()> {
    if stats.verdict().1 {
        return Ok(());
    }
    if !stats.pools_unjudged.is_empty() {
        error!(pools = ?stats.pools_unjudged, "these pools were not judged to the end");
    }
    let faults = stats.faults();
    let mut why: Vec<String> = faults.unjudged.iter().chain(&faults.failed).map(|(name, n)| format!("{name}: {n}")).collect();
    if stats.prefix_failures > 0 {
        why.push(format!("{} prefix(es) were not collected ({} with a corrupt `gc.lease`: delete the lease object once no collector runs; see ARCHITECTURE.md, \"A corrupt lease\"); the other prefixes were collected and their state saved", stats.prefix_failures, stats.corrupt_leases));
    }
    if stats.total_wipe_refused > 0 {
        why.push(format!("{} pool prefix(es) refused: no head is listed, yet the pool holds packs or snapshots (nothing was deleted in them)", stats.total_wipe_refused));
    }
    anyhow::bail!(
        "the run failed: {} of {} pools judged, {} database-wide sweep(s) unfinished, stopped: {}; {}",
        stats.pools_judged,
        stats.pools_found,
        stats.sweeps_unfinished,
        stats.stopped,
        why.join("; ")
    );
}

/// The run's pending-unnamed gauge (DESIGN-v5.1 s4.6: "computed by every GC pass"): packs and spills no root names that the pass did not delete, and their
/// bytes. The kernel says whether it is a number to report: none unless every pool's last pass had a verdict (a pool without one has no number, and a partial
/// sum would read as complete). The spec's `{state}` label is not here: the spec names no values for it.
fn gauge_of(stats: &GcStats) -> Option<glidefs_kernels::gc_pass::Gauge> {
    glidefs_kernels::gc_pass::gauge(stats.passes_done, stats.pass_no_verdict, stats.total_wipe_refused, stats.pass_pending_unnamed, stats.pass_pending_unnamed_bytes)
}

fn metrics_text(g: &glidefs_kernels::gc_pass::Gauge) -> String {
    format!(
        "# HELP glidefs_gc_pending_unnamed_packs Packs and manifest spills no root names that the last GC pass did not delete (pending under their holder, quarantined or inside the margin)\n\
         # TYPE glidefs_gc_pending_unnamed_packs gauge\n\
         glidefs_gc_pending_unnamed_packs {}\n\
         # HELP glidefs_gc_pending_unnamed_pack_bytes The size of those objects in bytes\n\
         # TYPE glidefs_gc_pending_unnamed_pack_bytes gauge\n\
         glidefs_gc_pending_unnamed_pack_bytes {}\n",
        g.packs, g.bytes
    )
}

/// Write the metrics textfiles atomically: a temp file in the same directory, then a rename over the target (a scraper reads the old file or the new one,
/// never half of one). `path` holds the pending-unnamed gauges; without a gauge to report it is removed. `failures` (`prefix_failures`, `corrupt_leases`) go in
/// `{stem}.failures.prom` beside it (a textfile collector reads every `*.prom` of a directory) whenever there is one to report or an earlier run left the file: a zero clears
/// the alert (`glidefs_gc_prefix_failures`, `glidefs_gc_corrupt_leases`). Any failure is the run's error: a metric that silently stops updating is worse than a
/// failed run.
fn write_metrics_file(path: &Path, gauge: Option<glidefs_kernels::gc_pass::Gauge>, failures: (usize, usize)) -> Result<()> {
    let put = |target: &Path, text: String| -> Result<()> {
        let name = target.file_name().ok_or_else(|| anyhow::anyhow!("--metrics-file {} names no file", target.display()))?;
        let tmp = target.with_file_name(format!(".{}.tmp.{}", name.to_string_lossy(), std::process::id()));
        let write = || -> std::io::Result<()> {
            use std::io::Write;
            let mut f = std::fs::File::create(&tmp)?;
            f.write_all(text.as_bytes())?;
            f.sync_all()?;
            std::fs::rename(&tmp, target)
        };
        write().map_err(|e| {
            let cleanup = std::fs::remove_file(&tmp);
            anyhow::anyhow!("failed to write the metrics file {}: {e} (removing {}: {cleanup:?})", target.display(), tmp.display())
        })
    };
    match gauge {
        Some(gauge) => put(path, metrics_text(&gauge))?,
        None => match std::fs::remove_file(path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(anyhow::anyhow!("failed to remove the stale metrics file {}: {e}", path.display())),
        },
    }
    let stem = path.file_stem().ok_or_else(|| anyhow::anyhow!("--metrics-file {} names no file", path.display()))?;
    let failures_path = path.with_file_name(format!("{}.failures.prom", stem.to_string_lossy()));
    // Written when there is a failure to report, and when an earlier run left a file (the zero that clears its alert); a run that never failed leaves none.
    if failures == (0, 0) && !failures_path.exists() {
        return Ok(());
    }
    put(
        &failures_path,
        format!(
            "# HELP glidefs_gc_prefix_failures Prefixes the last GC run did not collect (alert: > 0; the run exited non-zero)\n\
             # TYPE glidefs_gc_prefix_failures gauge\n\
             glidefs_gc_prefix_failures {}\n\
             # HELP glidefs_gc_corrupt_leases Corrupt gc.lease objects the last GC run met (alert: > 0; an operator deletes each once no collector runs)\n\
             # TYPE glidefs_gc_corrupt_leases gauge\n\
             glidefs_gc_corrupt_leases {}\n",
            failures.0, failures.1
        ),
    )
}

// ---------------------------------------------------------------------------
// Orchestration: discover prefixes + reconcile each under a shared budget
// ---------------------------------------------------------------------------

/// How long the pools under way get to finish once the run is told to stop (a stopped Fargate task is killed after 30 s).
const STOP_DRAIN: Duration = Duration::from_secs(20);

/// Reconcile every export prefix under `db_path`, sharing a global delete
/// budget across all of them.
///
/// Using a single `AtomicUsize` budget (rather than dividing `max_deletes` per
/// prefix up front) avoids two failure modes:
/// * Per-prefix division can collapse to zero when `prefixes.len() > max_deletes`,
///   silently disabling all deletion.
/// * Per-prefix division also wastes budget on prefixes with nothing to delete.
#[allow(clippy::too_many_arguments)]
async fn gc_orchestrate(
    object_store: &Arc<dyn object_store::ObjectStore>,
    db_path: &str,
    grace_period: Duration,
    max_deletes: usize,
    dry_run: bool,
    index_delete: Option<&dyn crate::metastore::CondDelete>,
    metastore: Option<&Arc<dyn crate::metastore::MetaStore>>,
    pool_drained: &[String],
    cond_delete: &Arc<dyn crate::metastore::CondDelete>,
    collector: &pass::Collector,
    stop: &CancellationToken,
) -> Result<GcStats> {
    let (mut prefixes, heads) = tokio::select! {
        pools = discover_pools(&**object_store, metastore, db_path) => pools?,
        () = stop.cancelled() => return Ok(GcStats { stopped: true, ..GcStats::default() }),
    };
    info!(count = prefixes.len(), "discovered pools");
    // A run that reaches its delete or time limit leaves the pools it has not come to: each run starts elsewhere, so no pool is always last.
    prefixes.shuffle(&mut rand::thread_rng());

    let budget = Arc::new(AtomicUsize::new(max_deletes));
    let mut stats = GcStats { discovered: true, pools_found: prefixes.len(), ..GcStats::default() };
    collect_pools(&prefixes, heads.as_ref(), object_store, db_path, grace_period, &budget, dry_run, metastore, pool_drained, cond_delete, collector, stop, &mut stats).await;
    if !dry_run && !stop.is_cancelled() {
        state::remove_gone_pools(object_store, cond_delete, db_path, &prefixes, &mut stats).await;
    }

    // A refused pool stops every phase of the run that could delete for it: the db-wide layer and snapshot-index sweeps wait for the operator.
    if stats.total_wipe_refused + stats.unknown_keys_refused > 0 {
        error!(total_wipe = stats.total_wipe_refused, unknown_keys = stats.unknown_keys_refused, "REFUSED: a pool was refused: the layer pool and the snapshot index are not swept this run");
        stats.sweeps_unfinished += 2;
    } else if !stop.is_cancelled() {
        // Reconcile the shared layer pool (layered OCI bless). Layers live outside
        // `exports/`, so the per-prefix pass above never touches them; they are
        // ref-counted by `images/*` descriptors instead.
        let mut held = state::load(object_store, state::layers_key(db_path), &mut stats).await;
        match reconcile_layers(object_store, db_path, &held.state, grace_period, &budget, dry_run, stop).await {
            Ok((delta, layer_stats)) => {
                held.state.apply_delta(delta);
                stats.merge(layer_stats);
                state::save(object_store, cond_delete, held, dry_run, &mut stats).await;
            }
            Err(e) => {
                stats.sweeps_unfinished += 1;
                error!(error = %format!("{e:#}"), "the layer pool was not swept");
            }
        }

        // Sweep the snapshot index entries whose manifest is gone (see `reconcile_snapshot_index`).
        match reconcile_snapshot_index(object_store, db_path, grace_period, &budget, dry_run, index_delete, cond_delete, stop).await {
            Ok(index_stats) => stats.merge(index_stats),
            Err(e) => {
                stats.sweeps_unfinished += 1;
                error!(error = %format!("{e:#}"), "the snapshot index was not swept");
            }
        }
    }

    stats.stopped = stop.is_cancelled();
    Ok(stats)
}

/// Collect `pools` (all of the database's, or any part of them: pools share nothing but the delete budget), 16 at a time. Each reads its own
/// state, is collected and saves its state.
#[allow(clippy::too_many_arguments)]
async fn collect_pools(
    prefixes: &[String],
    heads: Option<&register::HeadKeys>,
    object_store: &Arc<dyn object_store::ObjectStore>,
    db_path: &str,
    grace_period: Duration,
    budget: &Arc<AtomicUsize>,
    dry_run: bool,
    metastore: Option<&Arc<dyn crate::metastore::MetaStore>>,
    pool_drained: &[String],
    cond_delete: &Arc<dyn crate::metastore::CondDelete>,
    collector: &pass::Collector,
    stop: &CancellationToken,
    stats: &mut GcStats,
) {
    // Every pool joins the run's register before any of them works (`register`: the listing a delete rests on waits for all of them).
    let register = metastore.map(|m| register::Register::new(Arc::clone(m)));
    let joined: Vec<_> = prefixes
        .iter()
        .map(|prefix| {
            let pool = prefix.rsplit_once("/exports/").map(|(_, pool)| pool);
            let meta = register.as_ref().zip(pool).map(|(r, pool)| r.join(pool));
            // What the first listing read of this pool; `None` (no metadata store: a test stand-in) is listed when read.
            let known = heads.zip(pool).map(|(h, pool)| h.get(pool).map_or_else(Vec::new, |keys| head_names(keys)));
            (prefix, pool, meta, known)
        })
        .collect();
    // With a register, its budget and turns bound the run; a test stand-in without one is bounded here.
    let in_flight = if register.is_some() { joined.len().max(1) } else { register::CONCURRENT_POOLS };
    let mut running = futures::stream::iter(joined)
        .map(|(prefix, pool, meta, known)| {
            let store = Arc::clone(object_store);
            let budget = Arc::clone(budget);
            let drained = pool.is_some_and(|pool| pool_drained.iter().any(|d| d == pool));
            let cond_delete = Arc::clone(cond_delete);
            async move {
                // A pool not started when the run is told to stop is not started.
                let turn = match &meta {
                    Some(meta) => tokio::select! {
                        biased;
                        () = stop.cancelled() => return (prefix, None),
                        turn = meta.take_turn() => turn,
                    },
                    None => Ok(()),
                };
                if stop.is_cancelled() {
                    return (prefix, None);
                }
                let mut stats = GcStats::default();
                let run = async {
                    turn?;
                    let store_meta = meta.clone().map(|m| m as Arc<dyn crate::metastore::MetaStore>);
                    let content_store = ContentStore::new(Arc::clone(&store), prefix, Arc::clone(&cond_delete)).with_metastore(store_meta);
                    let mut held = state::load(&store, state::pool_key(db_path, prefix), &mut stats).await;
                    let (delta, pool_stats) =
                        Box::pin(reconcile_prefix(&content_store, &held.state, grace_period, &budget, dry_run, drained, collector, stop, known.as_deref(), meta.as_deref())).await?;
                    held.state.apply_delta(delta);
                    stats.merge(pool_stats);
                    state::save(&store, &cond_delete, held, dry_run, &mut stats).await;
                    anyhow::Ok(())
                };
                let result = run.await;
                (prefix, Some((result, stats)))
            }
        })
        .buffer_unordered(in_flight);
    // One prefix's failure (a corrupt lease, a store error) fails THAT prefix: it is counted and logged at error, the run exits non-zero, and every
    // other prefix is collected and saves its own state (`reconcile_prefix` reads and judges nothing of another).
    let mut deadline = None;
    let mut unjudged: BTreeSet<&String> = prefixes.iter().collect();
    loop {
        let next = tokio::select! {
            biased;
            () = stop.cancelled(), if deadline.is_none() => {
                // No delete is chosen from here on.
                budget.store(0, Ordering::SeqCst);
                deadline = Some(tokio::time::Instant::now() + STOP_DRAIN);
                continue;
            }
            () = tokio::time::sleep_until(deadline.unwrap_or_else(tokio::time::Instant::now)), if deadline.is_some() => {
                warn!("the pools still under way are abandoned: they save nothing");
                break;
            }
            next = running.next() => next,
        };
        let Some((prefix, ran)) = next else { break };
        let Some((result, pool_stats)) = ran else { continue };
        if !stop.is_cancelled() && result.is_ok() && pool_stats.faults().unjudged.is_empty() {
            stats.pools_judged += 1;
            unjudged.remove(prefix);
        }
        stats.merge(pool_stats);
        match result {
            Ok(()) => {}
            Err(e) if cfg!(feature = "mut_gc_prefix_failure_aborts_run") => {
                error!(error = %e, "aborting");
                break;
            }
            Err(e) => {
                stats.prefix_failures += 1;
                let corrupt = e.downcast_ref::<crate::block::lease::CorruptLease>().is_some();
                if corrupt {
                    stats.corrupt_leases += 1;
                }
                error!(%prefix, corrupt_lease = corrupt, error = %format!("{e:#}"), "this prefix was not collected: its failure is the run's, the other prefixes are unaffected");
            }
        }
    }
    stats.pools_unjudged = unjudged.into_iter().cloned().collect();
    stats.head_listings_failed = register.map_or(0, |r| r.failed_listings());
}

/// How many index entries are read (a GET of the entry, a HEAD of its manifest) at once: the sweep's rate bound, beside the shared delete budget.
const INDEX_SWEEP_CONCURRENCY: usize = 8;
/// Packs a pass claims (claim, marker listing, dead-marker deletes) at once; the steps share nothing, and each checks the lease window itself.
const CLAIM_CONCURRENCY: usize = 16;

/// Sweep the orphaned snapshot index entries: `ix/{volume}/{inc}/{sequence}` whose manifest `exports/{pool}/s/{h}/{volume}/{inc}/{sequence}`
/// is absent. A delete order older than `purge_index` removed the manifest first, and a crash before the entry left one no purge lists (a purge finds
/// an entry through its manifest's listing, so the hot path never LISTs the shared index prefix). The decision is `purge_index::sweep_orphan`: only an
/// entry older than the grace period whose manifest the store answered is absent; an entry or manifest that cannot be read, or an entry that does not
/// name its own key, is left. Each delete passes `purge_gate` and takes a slot of the shared delete budget; reads are bounded by
/// [`INDEX_SWEEP_CONCURRENCY`]. Idempotent: a pass cut short leaves the rest for the next one. A listing that fails ends the pass with an error
/// (nothing is deleted from a listing that is not complete in order).
async fn reconcile_snapshot_index(
    object_store: &Arc<dyn object_store::ObjectStore>,
    db_path: &str,
    grace_period: Duration,
    budget: &AtomicUsize,
    dry_run: bool,
    index_delete: Option<&dyn crate::metastore::CondDelete>,
    cond_delete: &Arc<dyn crate::metastore::CondDelete>,
    stop: &CancellationToken,
) -> Result<GcStats> {
    use glidefs_kernels::purge_index::{ManifestState, sweep_orphan};
    let root = ObjectPath::from(format!("{db_path}/ix"));
    let grace = chrono::Duration::from_std(grace_period).unwrap_or(chrono::Duration::MAX);
    let now = Utc::now();
    let mut stats = GcStats::default();
    let mut results = object_store
        .list(Some(&root))
        .map(|listed| {
            let store = Arc::clone(object_store);
            let cond_delete = Arc::clone(cond_delete);
            async move {
                let meta = listed.map_err(|e| anyhow::anyhow!("failed to list the snapshot index: {e}"))?;
                let aged = now.signed_duration_since(meta.last_modified) >= grace;
                let (state, read_etag) = snapshot_manifest_state(&store, cond_delete, db_path, &meta.location).await;
                Ok::<_, anyhow::Error>((meta.location, state, aged, read_etag))
            }
        })
        .buffer_unordered(INDEX_SWEEP_CONCURRENCY);
    while let Some(item) = results.next().await {
        if stop.is_cancelled() {
            stats.sweeps_unfinished += 1;
            break;
        }
        let (path, state, aged, read_etag) = item?;
        stats.index_entries_checked += 1;
        if state == ManifestState::Absent {
            stats.index_orphans_found += 1;
        } else if state == ManifestState::Unknown {
            stats.index_unreadable += 1;
        }
        if !sweep_orphan(state, aged) {
            continue;
        }
        let Some(target) = glidefs_kernels::purge_gate::purge_gate_in(db_path, &format!("{db_path}/exports"), path.as_ref()) else {
            warn!(key = %path, "the snapshot index sweep was refused a key");
            continue;
        };
        if dry_run {
            info!(key = %path, "DRY RUN: would delete an orphaned snapshot index entry");
            continue;
        }
        if !try_claim_delete_slot(budget) {
            stats.budget_denied += 1;
            break;
        }
        // A volume name that is purged and created again restarts its snapshot sequences, so a cut can write this very key again after the
        // read above: the entry is deleted only while the store still holds the version the sweep decided on.
        let Some(read_etag) = read_etag else {
            stats.index_deletes_failed += 1;
            error!(key = %path, "the snapshot index entry's version is unknown; it is left");
            continue;
        };
        match delete_index_entry(object_store, index_delete, &target, &read_etag).await {
            Ok(false) => info!(key = %path, "a snapshot index entry changed since it was read; it is left"),
            Ok(true) => {
                stats.index_orphans_deleted += 1;
                info!(key = %path, "deleted an orphaned snapshot index entry (its manifest is gone)");
            }
            Err(e) => {
                if !cfg!(feature = "mut_gc_index_failure_uncounted") {
                    stats.index_deletes_failed += 1;
                }
                error!(key = %path, error = %e, "failed to delete an orphaned snapshot index entry");
            }
        }
    }
    Ok(stats)
}

/// Delete `key` only if its version is still `read_etag` (the one the sweep decided on): `Ok(false)` is an entry replaced since (a 412), `Ok(true)`
/// one deleted or already gone. The condition is the store's own: S3's `DeleteObject` with `If-Match` (`S3Delete`), because a volume name that is
/// purged and created again restarts its snapshot sequences, so a cut can write this very key after the read. A store with no conditional
/// DELETE fails closed: the entry is left (the next pass sees it again).
async fn delete_index_entry(
    _object_store: &Arc<dyn object_store::ObjectStore>,
    index_delete: Option<&dyn crate::metastore::CondDelete>,
    target: &glidefs_kernels::purge_gate::PurgeTarget,
    read_etag: &str,
) -> Result<bool, String> {
    // The key is the one the purge gate passed (`purge_gate_in` minted the target); nothing else names an entry here.
    let key = &ObjectPath::from(target.key());
    if let Some(d) = index_delete {
        return d.delete_if_match(key, read_etag).await;
    }
    #[cfg(test)]
    {
        // An in-memory store has no concurrent writer: a HEAD then the DELETE is exact there.
        return head_then_delete(_object_store, key, read_etag).await.map_err(|e| e.to_string());
    }
    #[cfg(not(test))]
    Err("this store has no conditional DELETE".into())
}

#[cfg(test)]
async fn head_then_delete(
    object_store: &Arc<dyn object_store::ObjectStore>,
    key: &ObjectPath,
    read_etag: &str,
) -> Result<bool, object_store::Error> {
    match object_store.head(key).await {
        Ok(meta) if meta.e_tag.as_deref() == Some(read_etag) => {}
        Ok(_) => return Ok(false),
        Err(object_store::Error::NotFound { .. }) => return Ok(true),
        Err(e) => return Err(e),
    }
    match object_store.delete(key).await {
        Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(true),
        Err(e) => Err(e),
    }
}

/// What the store says about the manifest of the snapshot index entry at `entry_path`: [`ManifestState::Unknown`] unless the entry was read, is the
/// entry its key names, and the manifest's HEAD answered. With it, the version (ETag) of the entry that was read.
async fn snapshot_manifest_state(
    object_store: &Arc<dyn object_store::ObjectStore>,
    cond_delete: Arc<dyn crate::metastore::CondDelete>,
    db_path: &str,
    entry_path: &ObjectPath,
) -> (glidefs_kernels::purge_index::ManifestState, Option<String>) {
    use crate::block::content_store::StoreHead;
    use glidefs_kernels::purge_index::ManifestState;
    let (bytes, etag) = match object_store.get(entry_path).await {
        Ok(r) => {
            let etag = r.meta.e_tag.clone();
            match r.bytes().await {
                Ok(b) => (b, etag),
                Err(e) => {
                    error!(key = %entry_path, error = %e, "cannot read the body of a snapshot index entry; it is left");
                    return (ManifestState::Unknown, None);
                }
            }
        }
        // Deleted since the listing (a purge, or another sweep).
        Err(object_store::Error::NotFound { .. }) => return (ManifestState::Present, None),
        Err(e) => {
            error!(key = %entry_path, error = %e, "cannot read a snapshot index entry; it is left");
            return (ManifestState::Unknown, None);
        }
    };
    let Ok(entry) = serde_json::from_slice::<crate::block::registry::SnapshotEntry>(&bytes) else {
        error!(key = %entry_path, "a snapshot index entry does not parse; it is left");
        return (ManifestState::Unknown, etag);
    };
    // The entry must be the one its key names, or its fields say nothing about this key.
    let key_is_its_own = crate::block::registry::snapshot_index_path(db_path, &crate::block::registry::snapshot_id(&entry.volume, entry.inc, entry.sequence)).is_some_and(|p| p.as_ref() == entry_path.as_ref());
    if !key_is_its_own || entry.pool.is_empty() || entry.pool.contains('/') {
        error!(key = %entry_path, "a snapshot index entry does not name its own key; it is left");
        return (ManifestState::Unknown, etag);
    }
    let cs = ContentStore::new(Arc::clone(object_store), &format!("{db_path}/exports/{}", entry.pool), cond_delete);
    match cs.head_snapshot_etag(&entry.volume, entry.inc, entry.sequence).await {
        Ok(StoreHead::Absent) => (ManifestState::Absent, etag),
        Ok(_) => (ManifestState::Present, etag),
        Err(e) => {
            error!(key = %entry_path, error = %e, "cannot HEAD a snapshot manifest; its index entry is left");
            (ManifestState::Unknown, etag)
        }
    }
}

// ---------------------------------------------------------------------------
// Shared layer-pool reconciliation (layered OCI bless)
// ---------------------------------------------------------------------------

/// Normalize an OCI digest to its hex form (the `layers/{hex}` path segment).
fn digest_hex(digest: &str) -> &str {
    digest.strip_prefix("sha256:").unwrap_or(digest)
}

/// Whether a claim or delete of the layer or blob `what` may start under a lease that expires at `expires_ms` (`gc_liveness::may_act`, the pack path's
/// fence): a pass that has run past its lease takes the lease's end as its own and leaves the rest to the next pass, counted and logged, never silently.
/// Red under `mut_layer_blob_unfenced` (the pass never re-checks: a lease another collector may already hold is still acted on).
fn lease_window_open(expires_ms: u64, stats: &mut GcStats, kind: &str, what: &str) -> bool {
    if cfg!(feature = "mut_layer_blob_unfenced") || gc_liveness::may_act(now_ms(), expires_ms) {
        return true;
    }
    stats.claims_expired += 1;
    error!(kind, what, "claim or delete skipped: the collector lease would expire first");
    false
}

/// Reconcile the global `layers/` pool: a layer is live iff some `images/*`
/// descriptor references its digest. Unreferenced layers are marked dead and,
/// after the grace period, their whole subtree is deleted.
///
/// The grace period is what makes this safe against the layered-bless write race
/// (layers are uploaded *before* the image descriptor): a freshly stored layer
/// briefly looks unreferenced, but the descriptor lands within seconds — long
/// before any sane grace period elapses — so the layer is revived, not deleted.
async fn reconcile_layers(
    object_store: &Arc<dyn object_store::ObjectStore>,
    db_path: &str,
    state: &GcState,
    grace_period: Duration,
    budget: &AtomicUsize,
    dry_run: bool,
    stop: &CancellationToken,
) -> Result<(GcStateDelta, GcStats)> {
    let lease_key = format!("{}/gc.layers.lease", db_path.trim_end_matches('/'));
    // The lease's expiry fences every claim and delete below (`lease_window_open`, as the pack path's `may_act`): a pass that runs past it leaves the rest.
    let (token, expires_ms) = if dry_run { (0, 0) } else { acquire_lease(object_store, &lease_key, now_ms()).await? };
    let live = collect_referenced_layers(object_store, db_path).await?;
    let present = list_layer_digests(object_store, db_path).await?;

    let mut delta = GcStateDelta::default();
    let mut stats = GcStats::default();

    // The mark of a layer that is gone leaves the state.
    delta.revived_layers.extend(state.dead_layers.keys().filter(|d| !present.contains_key(*d)).cloned());

    for (digest, written) in present {
        if stop.is_cancelled() {
            stats.sweeps_unfinished += 1;
            break;
        }
        if live.contains(&digest) {
            stats.live_layers += 1;
            // Referenced again — clear any stale dead mark.
            if state.dead_layers.contains_key(&digest) {
                delta.revived_layers.push(digest);
            }
            continue;
        }

        // Unreferenced layer.
        stats.dead_layers_found += 1;
        let (marked, grace_elapsed) = mark_of(state.dead_layers.get(&digest), written, Utc::now(), grace_period);
        if marked && grace_elapsed {
            if dry_run {
                stats.eligible_layers += 1;
                continue;
            }
            // One budget slot per layer keeps a single run's churn bounded.
            if !try_claim_delete_slot(budget) {
                stats.budget_denied += 1;
                continue;
            }
            if cfg!(feature = "mut_g14_today") {
                // Origin: delete on the first read of the descriptors, no claim, no markers, no second read.
                // The origin never claimed, listed no marker and read no second time: it decided on the first read alone (own claim "standing", no marker, not live, complete).
                if let Some(go) = Reclaim::layer(digest.clone(), true, false, false, false, true) {
                    let deleted = delete_layer_subtree(object_store, db_path, &go).await?;
                    stats.layers_deleted += deleted.min(1);
                }
                delta.deleted_layers.push(digest.clone());
                continue;
            }
            if !lease_window_open(expires_ms, &mut stats, "layer", &digest) {
                continue;
            }
            // Claim (own key), list the pending-publish markers, read the descriptors again, and only then delete: a bless that reused
            // the layer after our first read has its marker down (and lists the claims after it); one that wrote its descriptor and
            // removed its marker before our listing is seen by the second read (`gc_liveness::delete_decision`, the pack path's own).
            let claim_path = ObjectPath::from(crate::oci::layer_store::layer_claim_key(db_path, &digest, token));
            // Create-if-absent: the key carries this pass's token, so one that already stands means two passes hold the same token. The
            // claim is refused and nothing is touched (the delete decision then keeps the layer).
            let own_claim = match put_claim(object_store, &claim_path, token, if cfg!(feature = "mut_gc_claim_plain_put") { object_store::PutMode::Overwrite } else { object_store::PutMode::Create }).await {
                ClaimEnd::Held => true,
                ClaimEnd::Standing => {
                    stats.claims_failed += 1;
                    stats.token_collisions += 1;
                    error!(layer = %digest, token, "a layer claim already stands under this pass's token and is not its own: the claim is refused and nothing is touched");
                    false
                }
                ClaimEnd::Failed(e) => {
                    stats.claims_failed += 1;
                    error!(layer = %digest, error = %e, "failed to claim a layer");
                    false
                }
            };
            let markers_prefix = ObjectPath::from(format!("{}/layer-pending/{}", db_path.trim_end_matches('/'), digest));
            let blocking = blocks(object_store.list(Some(&markers_prefix)).next().await, &mut stats);
            let live_now = collect_referenced_layers(object_store, db_path).await?.contains(&digest);
            // The delete starts only inside the lease too: a claim made late is released, the layer stays for the next pass.
            let go = Reclaim::layer(digest.clone(), own_claim, blocking, live_now, false, true).filter(|_| lease_window_open(expires_ms, &mut stats, "layer", &digest));
            if let Some(go) = go {
                let deleted = delete_layer_subtree(object_store, db_path, &go).await?;
                info!(layer = %digest, objects = deleted, "deleted orphaned layer");
                stats.layers_deleted += 1;
                delta.deleted_layers.push(digest.clone());
            }
            // Only the owner removes a claim.
            if own_claim {
                if !remove_own_claim(object_store, &claim_path, token).await {
                    if !cfg!(feature = "mut_gc_claim_delete_uncounted") {
                        stats.claims_undeleted += 1;
                    }
                    error!(layer = %digest, "failed to remove the collector's own layer claim");
                }
            }
        } else if !marked {
            if state.dead_layers.contains_key(&digest) {
                delta.revived_layers.push(digest.clone());
            }
            delta.newly_dead_layers.push((digest, mark_value(Utc::now(), written)));
        }
    }

    Ok((delta, stats))
}

/// Collect the set of layer digests (hex) referenced by any `images/*` descriptor.
async fn collect_referenced_layers(
    object_store: &Arc<dyn object_store::ObjectStore>,
    db_path: &str,
) -> Result<HashSet<String>> {
    let names = crate::oci::layer_store::list_image_descriptors(object_store, db_path)
        .await
        .context("list image descriptors")?;
    let mut live = HashSet::new();
    for name in names {
        if let Some(desc) =
            crate::oci::layer_store::get_image_descriptor(object_store, db_path, &name)
                .await
                .with_context(|| format!("read image descriptor {name}"))?
        {
            for layer in &desc.layers {
                live.insert(digest_hex(layer).to_string());
            }
        }
    }
    Ok(live)
}

/// List the layer digests (hex) physically present under `{db_path}/layers/`, each with when its newest object was written.
async fn list_layer_digests(
    object_store: &Arc<dyn object_store::ObjectStore>,
    db_path: &str,
) -> Result<HashMap<String, DateTime<Utc>>> {
    let prefix_str = format!("{}/layers/", db_path.trim_end_matches('/'));
    let prefix = ObjectPath::from(prefix_str.clone());
    let mut digests = HashMap::<String, DateTime<Utc>>::new();
    let mut stream = object_store.list(Some(&prefix));
    while let Some(result) = stream.next().await {
        let meta = result?;
        let path_str = meta.location.to_string();
        if let Some(rel) = path_str.strip_prefix(&prefix_str)
            && let Some(slash) = rel.find('/')
        {
            let newest = digests.entry(rel[..slash].to_string()).or_insert(meta.last_modified);
            *newest = (*newest).max(meta.last_modified);
        }
    }
    Ok(digests)
}

/// Delete every object under `{db_path}/layers/{digest}/`, the digest the licence names ([`Reclaim::layer`]: only a layer the pass decided
/// `Delete`). Returns the count.
async fn delete_layer_subtree(
    object_store: &Arc<dyn object_store::ObjectStore>,
    db_path: &str,
    go: &Reclaim<String>,
) -> Result<usize> {
    let digest_hex = go.key();
    let prefix_str = format!("{}/layers/{}/", db_path.trim_end_matches('/'), digest_hex);
    let prefix = ObjectPath::from(prefix_str);
    let mut deleted = 0usize;
    let mut stream = object_store.list(Some(&prefix));
    let mut paths = Vec::new();
    while let Some(result) = stream.next().await {
        paths.push(result?.location);
    }
    for path in paths {
        match object_store.delete(&path).await {
            Ok(()) => deleted += 1,
            Err(object_store::Error::NotFound { .. }) => {}
            Err(e) => return Err(e).context("delete layer object"),
        }
    }
    Ok(deleted)
}

/// Remove the collector's own claim at `path`: a failed delete is tried again up to `attempts::Site::ClaimRelease` times (only this pass's
/// token may remove it, so no later pass can). `false` after the last failure: the caller counts it (`claims_undeleted`) and the claim stays
/// until an operator's abandon. NotFound is a delete already done.
async fn remove_own_claim(store: &Arc<dyn object_store::ObjectStore>, path: &ObjectPath, token: u64) -> bool {
    use glidefs_kernels::attempts::{next_try, Next, Site};
    // Only the owner's token removes a claim (`claim_removable`), and a claim key ends in its owner's token.
    let expected_suffix = format!("/{token}");
    let owner = path.filename().and_then(|f| f.parse::<u64>().ok());
    if !path.as_ref().ends_with(&expected_suffix) || !owner.is_some_and(|o| gc_liveness::claim_removable(o, token, false)) {
        warn!(key = %path, token, "refused to remove a claim that is not this collector's own");
        return false;
    }
    let mut failed = 0u32;
    loop {
        match store.delete(path).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => return true,
            Err(e) => {
                failed += 1;
                let again = !cfg!(feature = "mut_gc_claim_delete_no_retry") && next_try(Site::ClaimRelease, failed, true) == Next::Again;
                if !again {
                    error!(key = %path, error = %e, tries = failed, "the collector's own claim could not be removed");
                    return false;
                }
                tokio::time::sleep(Duration::from_millis(50 * u64::from(failed))).await;
            }
        }
    }
}

/// Atomically claim one delete slot from the shared budget.
/// Returns true if a slot was claimed (caller may delete), false if exhausted.
fn try_claim_delete_slot(budget: &AtomicUsize) -> bool {
    budget
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |v| {
            // `then` is lazy so we don't compute `v - 1` (and underflow) when v == 0.
            (v > 0).then(|| v - 1)
        })
        .is_ok()
}

// ---------------------------------------------------------------------------
// S3 prefix discovery
// ---------------------------------------------------------------------------

/// Discover all unique S3 prefixes under `{db_path}/exports/`.
///
/// Walks the object listing with `list_with_offset`, skipping past each export's
/// subtree once seen by jumping to the next key strictly greater than every key
/// under `{prefix}/...` (using `0x30` = '0', the next byte after '/' = `0x2F`).
///
/// We avoid `list_with_delimiter` here because its pagination is an
/// implementation detail of each backend — a non-paginating implementation
/// would silently truncate at the first page and skip exports alphabetically
/// beyond it. `list*` streams, by trait contract, must yield all matching keys.
/// On real S3, `list_with_offset` is translated to `start-after`, so this is
/// still O(exports) round-trips, not O(total_objects).
async fn discover_s3_prefixes(
    object_store: &dyn object_store::ObjectStore,
    db_path: &str,
) -> Result<Vec<String>> {
    let exports_prefix_str = format!("{}/exports/", db_path.trim_end_matches('/'));
    let exports_prefix = ObjectPath::from(exports_prefix_str.clone());

    let mut prefixes = Vec::new();
    // Start the offset just below any conceivable key under `exports/`. The
    // empty path means "no offset" on first call.
    let mut offset = exports_prefix.clone();
    let mut first = true;

    loop {
        let mut stream = if first {
            first = false;
            object_store.list(Some(&exports_prefix))
        } else {
            object_store.list_with_offset(Some(&exports_prefix), &offset)
        };

        let entry = stream.next().await;
        drop(stream);

        let Some(result) = entry else {
            break;
        };
        let meta = result?;
        let path_str = meta.location.to_string();
        let Some(rel) = path_str.strip_prefix(&exports_prefix_str) else {
            // List returned something outside our prefix — defensive break.
            break;
        };
        // Skip stray top-level files (no slash → no export directory).
        let Some(slash) = rel.find('/') else {
            // Try to skip past this key.
            offset = meta.location;
            continue;
        };
        let name = &rel[..slash];
        prefixes.push(format!("{}{}", exports_prefix_str, name));
        // Skip the entire subtree by jumping to `{exports/}{name}0`: '/' is
        // 0x2F and '0' is 0x30, so this comes strictly after every key under
        // `{exports/}{name}/...` but before any sibling whose name starts
        // with a byte ≥ '0'.
        offset = ObjectPath::from(format!("{}{}0", exports_prefix_str, name));
    }

    prefixes.sort();
    prefixes.dedup();
    Ok(prefixes)
}

/// The pool prefixes a run visits (`gc_liveness::pool_visited`): those the object store lists ([`discover_s3_prefixes`]) and those the metadata
/// store holds a head for, with the head keys that listing read. The heads are listed after the objects, so a pool the objects show has its head
/// in the listing unless it was purged. Either listing failing is the run's error: a short answer would leave a pool unvisited while the run
/// reported success.
async fn discover_pools(
    object_store: &dyn object_store::ObjectStore,
    metastore: Option<&Arc<dyn crate::metastore::MetaStore>>,
    db_path: &str,
) -> Result<(Vec<String>, Option<register::HeadKeys>)> {
    let listed: BTreeSet<String> = discover_s3_prefixes(object_store, db_path).await?.into_iter().collect();
    let heads = match metastore {
        Some(m) => Some(register::list_heads(&**m).await.context("the heads could not be listed to find the pools that hold one")?),
        None => None,
    };
    let db = db_path.trim_end_matches('/');
    let registered: BTreeSet<String> = heads.iter().flat_map(|h| h.keys()).map(|pool| format!("{db}/exports/{pool}")).collect();
    let pools = listed.union(&registered).filter(|p| gc_liveness::pool_visited(listed.contains(*p), registered.contains(*p))).cloned().collect();
    Ok((pools, heads))
}

/// The volume names of a listing's head keys.
fn head_names(keys: &[String]) -> Vec<String> {
    keys.iter().filter_map(|k| k.rsplit_once('/').map(|(_, name)| name.to_string())).collect()
}

/// `known`, the names an earlier listing of this run read, or else the register listed now.
async fn names_of<'a>(heads: &crate::head::HeadRegister, known: Option<&'a [String]>) -> Result<std::borrow::Cow<'a, [String]>, crate::head::Error> {
    Ok(match known {
        Some(names) => names.into(),
        None => heads.names().await?.into(),
    })
}

// ---------------------------------------------------------------------------
// S3 pack listing (test-only, reconcile_prefix streams inline)
// ---------------------------------------------------------------------------

/// List all v4 pack files across chunk directories.
///
/// Scans `{base_path}/chunks/` and parses filenames matching
/// `{idx:04}/{pack_id:016x}.pack`. Returns `(chunk_idx, pack_id)` pairs.
#[cfg(test)]
async fn list_all_packs(
    content_store: &ContentStore,
) -> Result<HashSet<(u32, PackId)>> {
    let base = content_store.base_path();
    let chunks_prefix_str = format!("{}/chunks/", base);
    let chunks_prefix = ObjectPath::from(chunks_prefix_str.clone());

    let mut packs = HashSet::new();
    let mut stream = content_store.object_store().list(Some(&chunks_prefix));

    while let Some(result) = stream.next().await {
        let meta = result?;
        let path_str = meta.location.to_string();
        let Some(rel) = path_str.strip_prefix(&chunks_prefix_str) else {
            continue;
        };
        let Some(slash_pos) = rel.find('/') else {
            continue;
        };
        let Ok(chunk_idx) = rel[..slash_pos].parse::<u32>() else {
            continue;
        };
        let filename = &rel[slash_pos + 1..];
        if let Some(hex_str) = filename.strip_suffix(".pack")
            && hex_str.len() == 16
            && let Ok(pack_id) = u64::from_str_radix(hex_str, 16)
        {
            packs.insert((chunk_idx, pack_id));
        }
    }

    Ok(packs)
}

// ---------------------------------------------------------------------------
// Reconciliation (two-pass, snapshot-count-independent memory)
// ---------------------------------------------------------------------------

/// Operator-driven: remove the pending-publish markers of a base whose bless crashed and is never retried (and the layer claims left by a
/// crashed collector). The operator asserts no bless of
/// the base is running (a live one could still publish, which is what a marker guards); this is the same removal a newer bless's publish
/// makes by superseding them. It deletes the layer claims and the bless's own claim (below) but no pack: the packs become collectable by the next pass, which claims, lists markers,
/// rescans and deletes only what nothing names.
///
/// What the operator asserts about collectors is CHECKED, not trusted, and checked again before every group of deletes: every collector lease
/// (each prefix's `gc.lease` and `gc.oci.lease`, and the db's `gc.layers.lease`) is read and a group runs only when none was live at that read
/// ([`Quiet::after_leases`]: each expired by the reap margin; an unparseable lease refuses), so a collector that takes a lease after one read is
/// seen by the next one and stops the abandon (the deletes already made stay made; rerun once its lease has expired). A layer collector holds
/// `gc.layers.lease` for its whole pass and claims only after taking it, so a claim of a collector whose lease is past by the margin is a crashed
/// collector's: the layer claims deleted here are only such. What is NOT closed: the lease is a fence, not a lock (`acquire_lease` takes it over
/// whatever stands), so nothing here keeps a collector from taking its lease between a read and the group of deletes it licenses. That window is
/// one group wide. A collector that starts inside it and claims a layer can have its claim deleted from under it, and then only the absence of a
/// running bless (the operator's assertion, not checked) keeps the layer's key from being revived. The deletes in a group are of the bless's
/// markers (`marker_reclaimable_at` reads them: a marker held back a pack or layer, and its removal is the abandon's purpose), the layer claims
/// and the bless's own `If-Match` claim. A collector that started inside the window and only reads markers reads them after its own claim, as for
/// any crashed bless.
pub(crate) async fn abandon_bless_markers(store: &Arc<dyn object_store::ObjectStore>, db_path: &str, base: &str, cond_delete: &Arc<dyn crate::metastore::CondDelete>) -> Result<(usize, usize)> {
    let prefixes = discover_s3_prefixes(&**store, db_path).await?;
    abandon_markers(store, db_path, base, cond_delete, &prefixes).await
}

/// Read every collector lease and mint the [`Quiet`] licence for the group of deletes that follows: `Err` when a lease is unreadable, corrupt
/// or not expired by the margin. The leases are those of EVERY collector whose claims or markers the abandon deletes: each prefix's pack
/// collector (`{prefix}/gc.lease`) and blob collector (`{prefix}/gc.oci.lease`), and the layer collector's (`{db}/gc.layers.lease`, one per db:
/// the layer sweep holds no `gc.lease`, so reading only those left a live layer collector's claim deletable, BUG 30).
async fn quiet_now(store: &Arc<dyn object_store::ObjectStore>, db_path: &str, base: &str, prefixes: &[String]) -> Result<Quiet> {
    // The one table of lease keys the abandon depends on, by kind: `LeaseSet` has a field per kind, so a kind left out does not compile.
    let db = db_path.trim_end_matches('/');
    let mut pack = Vec::new();
    let mut blob = Vec::new();
    for prefix in prefixes {
        pack.push(format!("{prefix}/gc.lease"));
        blob.push(format!("{prefix}/gc.oci.lease"));
    }
    let layer = vec![format!("{db}/gc.layers.lease")];
    // The bless's own fence lease (`bless.rs`, `lease::install_scratch_token`): a bless inside its lease holds the claim this abandon drops.
    let bless = vec![format!("{db_path}/bless-lease/bases/{base}")];
    let pack = read_lease_expiries(store, pack).await?;
    // BUG 30's mutant leaves the blob and layer kinds unread.
    let blob = if cfg!(feature = "mut_abandon_skips_blob_and_layer_leases") { Vec::new() } else { read_lease_expiries(store, blob).await? };
    let layer = if cfg!(feature = "mut_abandon_skips_blob_and_layer_leases") { Vec::new() } else { read_lease_expiries(store, layer).await? };
    let bless = if cfg!(feature = "mut_abandon_skips_bless_lease") { Vec::new() } else { read_lease_expiries(store, bless).await? };
    Quiet::after_leases(gc_liveness::LeaseSet { pack: &pack, blob: &blob, layer: &layer, bless: &bless }, now_ms()).ok_or_else(|| anyhow::anyhow!("a collector or bless lease has not expired: a pass may still act on it, so nothing more was abandoned; rerun after it has (its expiry plus {} s)", gc_liveness::REAP_MARGIN_MS / 1000))
}

/// The expiry of each lease in `keys` that exists: `Err` when one is unreadable or corrupt (the abandon needs to know no collector or bless runs).
async fn read_lease_expiries(store: &Arc<dyn object_store::ObjectStore>, keys: Vec<String>) -> Result<Vec<u64>> {
    let mut out = Vec::new();
    for key in keys {
        match store.get(&ObjectPath::from(key.clone())).await {
            Ok(r) => out.push(crate::block::lease::parse_lease(&r.bytes().await?).with_context(|| format!("the lease {key} is corrupt: nothing more was abandoned (delete it once no collector or bless runs)"))?.1),
            Err(object_store::Error::NotFound { .. }) => {}
            Err(e) => return Err(e).with_context(|| format!("cannot read the lease {key}: the abandon needs to know no collector or bless runs")),
        }
    }
    Ok(out)
}

/// Delete `keys` under the [`Quiet`] licence just minted for them; each delete's error is the call's.
async fn delete_quiet(store: &Arc<dyn object_store::ObjectStore>, keys: Vec<ObjectPath>, _quiet: &Quiet) -> Result<usize> {
    let n = keys.len();
    for key in keys {
        store.delete(&key).await?;
    }
    Ok(n)
}

/// Drop the bless claim of `token` on `name` under the [`Quiet`] licence just minted for it (`ContentStore::drop_base_claim`, `If-Match`): the licence is a
/// parameter, so the abandon's claim delete cannot run without one, as [`delete_quiet`]'s cannot.
async fn drop_claim_quiet(cs: &ContentStore, name: &str, token: u64, _quiet: &Quiet) -> Result<bool, crate::block::content_store::ContentStoreError> {
    cs.drop_base_claim(name, token).await
}

/// The deletes of [`abandon_bless_markers`]: each group is licensed by a [`Quiet`] minted from a fresh read of the leases just before it.
async fn abandon_markers(store: &Arc<dyn object_store::ObjectStore>, db_path: &str, base: &str, cond_delete: &Arc<dyn crate::metastore::CondDelete>, prefixes: &[String]) -> Result<(usize, usize)> {
    // The base's own markers and those of its bless scratch caches (`bless-oci-{base}`, `bless-erofs-{base}`): a scratch cache has no
    // definition, so a crashed bless's scratch markers stand until this removes them (`marker_reclaimable`: no manifest is "not published yet").
    let owners = [format!("bases/{base}"), format!("bless-oci-{base}"), format!("bless-erofs-{base}")];
    let mut removed = 0usize;
    // Claims read but not deleted by this call (a base landed since, or another bless holds the name).
    let mut left = 0usize;
    // The bless's own layer markers (`layer-pending/{hex}/{image}.{owner}.mk`, or the older `{image}.mk`) and, the operator asserting no collector is running, the layer
    // claims a crashed collector left (they would stop that layer's bless: a layer's path is its digest, so it has no fresh id).
    for (prefix, only_image) in [("layer-pending", true), ("layer-claims", false)] {
        let dir = ObjectPath::from(format!("{}/{}/", db_path.trim_end_matches('/'), prefix));
        let mut stream = store.list(Some(&dir));
        let mut keys = Vec::new();
        while let Some(meta) = stream.next().await {
            let key = meta?.location;
            if !only_image || key.filename().is_some_and(|f| crate::oci::layer_store::marker_file_is_for(f, base)) {
                keys.push(key);
            }
        }
        drop(stream);
        let quiet = quiet_now(store, db_path, base, prefixes).await?;
        removed += delete_quiet(store, keys, &quiet).await?;
    }
    for prefix in prefixes {
        // A crashed `oci-distribution` publish's markers on its blobs (`oci/pending/{hex}/{tag}.{owner}.mk`, or the older `{tag}.mk`; the tag being the name given): the
        // blobs become collectable by the next pass, which keeps any a manifest names.
        let pending = ObjectPath::from(crate::oci::blob_pool::pending_prefix(&format!("{prefix}/oci")));
        let mut stream = store.list(Some(&pending));
        let mut marks = Vec::new();
        while let Some(meta) = stream.next().await {
            let key = meta?.location;
            if key.filename().is_some_and(|f| crate::oci::layer_store::marker_file_is_for(f, base)) {
                marks.push(key);
            }
        }
        drop(stream);
        let quiet = quiet_now(store, db_path, base, prefixes).await?;
        removed += delete_quiet(store, marks, &quiet).await?;
        let chunks = ObjectPath::from(format!("{}/chunks/", prefix));
        let mut stream = store.list(Some(&chunks));
        // The claim of the base's bless goes FIRST, before any marker: a late base PUT must be refused before the packs can go. It goes by the same
        // `If-Match` delete the bless's own end and the collector use (`drop_base_claim`), at the version read here: a base that landed since, or
        // another bless's claim, is not the claim read, and is left. An object there that is not a claim (a published base) stays.
        let mut keys = Vec::new();
        let cs = ContentStore::new(Arc::clone(store), prefix, Arc::clone(cond_delete));
        if let Some((bytes, _)) = cs.get_bless_slot(&format!("bases/{base}")).await?
            && let Some(token) = crate::block::base_trailer::claim_token(&bytes)
        {
            let quiet = quiet_now(store, db_path, base, prefixes).await?;
            if drop_claim_quiet(&cs, &format!("bases/{base}"), token, &quiet).await? {
                removed += 1;
            } else {
                warn!(base, token, "the claim read is no longer there (a base landed, or another bless took the name): left");
                left += 1;
            }
        }
        while let Some(meta) = stream.next().await {
            let key = meta?.location;
            let name = key.to_string();
            if let Some(owner) = name.rsplit_once(".pack.").and_then(|(_, r)| r.strip_suffix(".mk"))
                && parse_marker_token(owner).is_some_and(|(volume, _, _)| owners.contains(&volume))
            {
                keys.push(key);
            }
        }
        drop(stream);
        let quiet = quiet_now(store, db_path, base, prefixes).await?;
        removed += delete_quiet(store, keys, &quiet).await?;
    }
    Ok((removed, left))
}

/// Take the collector lease at `key`: `{token} {expires_ms}`, advanced by a conditional PUT. The token rises over the last one while the
/// lease stands and is seeded from the clock (`gc_liveness::next_token`), so it also exceeds every token issued before a lease that was
/// deleted: tokens never repeat. Returns this collector's token.
#[cfg(not(test))]
fn lease_ttl_ms() -> u64 {
    gc_liveness::LEASE_TTL_MS
}

#[cfg(test)]
thread_local! {
    /// A test's lease lifetime (the test's thread runs its whole pass).
    static LEASE_TTL_OVERRIDE_MS: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
fn lease_ttl_ms() -> u64 {
    LEASE_TTL_OVERRIDE_MS
        .with(|c| c.get())
        .unwrap_or(gc_liveness::LEASE_TTL_MS)
}

pub(crate) use crate::block::lease::now_ms;
use crate::block::lease::parse_lease;

/// Take the lease at the clock `now_ms`: `(token, expires_ms)`.
pub(crate) async fn acquire_lease(store: &Arc<dyn object_store::ObjectStore>, key: &str, now_ms: u64) -> Result<(u64, u64)> {
    crate::block::lease::acquire_lease(store, key, now_ms, lease_ttl_ms()).await
}

/// The total-wipe guard of one pool (D24, DESIGN-v5.1 s9.2 "Liveness partner of the total-wipe guard (CE-10b)"; `gc_pass::total_wipe`): the pool's
/// register lists no head (`HeadRegister::names`, the `h/` listing), yet its prefix holds a pack or a snapshot, and the pool is not drained. An
/// empty register over such a pool (a mis-scoped `[metastore]`, a pool written before the register moved) would read every pack as unreferenced,
/// so the pool has no verdict: `Some(stats)` with the refusal counted and logged, and the caller runs no phase of it. A register or a listing that
/// cannot be read is no verdict either (counted as a refusal). `pool_drained` is the operator's `PoolDrained{pool}` (`--pool-drained`), honoured
/// only when the register listing is empty (s9.2: "which the step accepts only when h/ is empty in this pass's own listing"): the guard releases
/// by itself at the pool's first head.
async fn total_wipe_refusal(content_store: &ContentStore, pool_drained: bool, known: Option<&[String]>) -> Option<GcStats> {
    let base = content_store.base_path();
    let mut stats = GcStats::default();
    // What the guard reads: the register's listing, then (only if it is empty) whether a pack or a snapshot is listed. Any read that fails is a
    // refusal (no verdict), never a fall-through to the phases.
    let read: Result<(usize, usize, usize), String> = async {
        let heads = content_store.heads().map_err(|e| format!("the head register is unavailable: {e}"))?;
        // A retirement occupies its old key. Only a head can release the total-wipe guard.
        let names = names_of(&heads, known).await.map_err(|e| format!("the head register could not be listed: {e}"))?;
        for name in names.iter() {
            match heads.read_raw(name).await {
                Ok(Some(_)) => return Ok((1, 0, 0)),
                Ok(None) => {}
                Err(e) => {
                    stats.manifest_errors += 1;
                    return Err(format!("the head register could not be read: {e}"));
                }
            }
        }
        let chunks = format!("{base}/chunks/");
        let mut listing = content_store.object_store().list(Some(&ObjectPath::from(chunks.clone())));
        let mut packs = 0usize;
        while let Some(item) = listing.next().await {
            let meta = item.map_err(|e| format!("the pool's packs could not be listed: {e}"))?;
            if let Some(ChunkKey::Pack(_)) = meta.location.to_string().strip_prefix(&chunks).and_then(classify_chunk_key) {
                packs = 1;
                break;
            }
        }
        drop(listing);
        let snapshots = match content_store.object_store().list(Some(&ObjectPath::from(format!("{base}/s/")))).next().await {
            None => 0,
            Some(Ok(_)) => 1,
            Some(Err(e)) => return Err(format!("the pool's snapshots could not be listed: {e}")),
        };
        Ok((0, packs, snapshots))
    }
    .await;
    match read {
        Err(why) => {
            error!(prefix = %base, "REFUSED: {why}: no phase of this pool runs");
            stats.total_wipe_refused += 1;
            stats.prefixes_scanned += 1;
            Some(stats)
        }
        Ok((heads, packs, snapshots)) => {
            if !cfg!(feature = "mut_gc_total_wipe_unguarded") && glidefs_kernels::gc_pass::total_wipe(heads, packs, snapshots, pool_drained) {
                error!(
                    prefix = %base,
                    "REFUSED: the head register lists no head, yet this pool holds packs or snapshots: nothing is judged or deleted (wrong [metastore] scope, or a pool written before the register moved; `--pool-drained` releases a drained pool)"
                );
                stats.total_wipe_refused += 1;
                stats.prefixes_scanned += 1;
                return Some(stats);
            }
            None
        }
    }
}

/// The first segments of the keys a pool holds (`{pool}/{segment}[/..]`): `key_grammar`'s families and the oci tree. A key of any other may be a
/// root (a newer build's snapshot, say) that this build cannot read, so nothing in its pool is judged.
const POOL_FAMILIES: [&str; 12] = ["chunks", "gc.lease", "gc.oci.lease", "gc.pass", "h", "m", "manifests", "oci", "p", "s", "so", "store.pair"];

/// The first key family in the pool at `base` that this build does not know. One LIST per family present, each skipping the family before it.
pub(crate) async fn unknown_family(store: &dyn object_store::ObjectStore, base: &str) -> object_store::Result<Option<String>> {
    if cfg!(feature = "mut_gc_unknown_keys_unchecked") {
        return Ok(None);
    }
    let root = format!("{}/", base.trim_end_matches('/'));
    let pool = ObjectPath::from(root.as_str());
    let mut after: Option<ObjectPath> = None;
    loop {
        let mut listing = match &after {
            None => store.list(Some(&pool)),
            Some(key) => store.list_with_offset(Some(&pool), key),
        };
        let Some(first) = listing.next().await else { return Ok(None) };
        let key = first?.location;
        let Some(rel) = key.as_ref().strip_prefix(&root) else { return Ok(None) };
        let family = rel.split('/').next().unwrap_or(rel);
        if !POOL_FAMILIES.contains(&family) {
            return Ok(Some(family.to_string()));
        }
        // `0` is the byte after `/`: the next key is past everything under `{family}/`, and before every family it is a prefix of.
        after = Some(if rel == family { key } else { ObjectPath::from(format!("{root}{family}0")) });
    }
}

/// Reconcile a single S3 prefix: find and delete orphaned packs.
///
/// Two-pass algorithm with memory independent of snapshot count:
///
/// **Pass 1**: Build live set from live manifests only (bounded by volume size).
/// Stream S3 pack list, collect packs not in live set → `maybe_dead` HashSet.
///
/// **Pass 2**: Stream snapshot manifests one at a time. For each, remove any
/// referenced packs from `maybe_dead`. Whatever survives is truly dead.
///
/// Memory: O(live_manifest_packs + maybe_dead + claimed_budget).
/// Snapshot manifests are never held simultaneously.
/// The shared `budget` is decremented atomically as deletes are claimed, so
/// the total across concurrent prefixes never exceeds the global cap.
/// One export prefix: its packs, then the blobs of its `oci/` tree.
async fn reconcile_prefix(
    content_store: &ContentStore,
    state: &GcState,
    grace_period: Duration,
    budget: &AtomicUsize,
    dry_run: bool,
    pool_drained: bool,
    collector: &pass::Collector,
    stop: &CancellationToken,
    known: Option<&[String]>,
    meter: Option<&register::PoolRegister>,
) -> Result<(GcStateDelta, GcStats)> {
    match unknown_family(&**content_store.object_store(), content_store.base_path()).await {
        Ok(None) => {}
        Ok(Some(family)) => {
            error!(prefix = %content_store.base_path(), family, "REFUSED: this pool holds keys this build does not know, which may name what it would delete: no phase of this pool runs (run the collector of the build that wrote them)");
            return Ok((GcStateDelta::default(), GcStats { unknown_keys_refused: 1, prefixes_scanned: 1, ..GcStats::default() }));
        }
        Err(e) => anyhow::bail!("the pool's key families could not be listed: {e}"),
    }
    // The guard runs before every phase of the pool (the `p/` pass, the Creating reaper, the `chunks/` packs, the oci blobs): a refusal stops them all.
    if let Some(stats) = total_wipe_refusal(content_store, pool_drained, known).await {
        return Ok((GcStateDelta::default(), stats));
    }
    // `chunks/` (base and layer packs, s9.5) is collected by the claim collector; `p/` and `m/` (a volume's packs and DynamoDB spills) by the
    // `gc_pass` state machine (s9.2). The two share no key and no state; the claim collector goes first because its tests schedule writes
    // between its own reads (`scan_tests`).
    let (mut delta, mut stats) = reconcile_chunk_packs(content_store, state, grace_period, budget, dry_run, collector, stop, known, pool_drained, meter).await?;
    pass::collect(content_store, collector, budget, dry_run, pool_drained, &mut stats, meter).await;
    let (blob_delta, blob_stats) = reconcile_oci_blobs(content_store.object_store(), content_store.base_path(), state, grace_period, budget, dry_run, stop).await?;
    delta.merge(blob_delta);
    stats.merge(blob_stats);
    Ok((delta, stats))
}

/// Reconcile `{base}/oci/blobs/sha256/`: a blob is live iff some `oci/manifests/` manifest names it (`glidefs_kernels::oci_blobs`, theorem G's
/// decisions with this naming). An unnamed blob is marked dead (in `dead_layers`, under `oci/{base}/{hex}`) and, once the grace is over and no
/// publisher's marker stands, claimed, re-checked against the manifests and deleted. A manifest that cannot be read keeps every blob.
/// Whether a marker listing's first item holds a claim back: a marker stands, or the listing failed (kept, and counted).
fn blocks(first: Option<object_store::Result<object_store::ObjectMeta>>, stats: &mut GcStats) -> bool {
    if let Some(Err(e)) = &first {
        stats.markers_unreadable += 1;
        error!(error = %e, "the markers could not be listed: kept");
    }
    first.is_some()
}

async fn reconcile_oci_blobs(
    store: &Arc<dyn object_store::ObjectStore>,
    base: &str,
    state: &GcState,
    grace_period: Duration,
    budget: &AtomicUsize,
    dry_run: bool,
    stop: &CancellationToken,
) -> Result<(GcStateDelta, GcStats)> {
    use crate::oci::blob_pool;
    use glidefs_kernels::oci_blobs::{blob_action, blob_delete, blob_named};
    let mut delta = GcStateDelta::default();
    let mut stats = GcStats::default();
    let oci_base = format!("{}/oci", base.trim_end_matches('/'));
    let present = blob_pool::list_blobs(store, &oci_base).await?;
    let state_key = |hex: &str| format!("oci/{base}/{hex}");
    // The mark of a blob that is gone leaves the state.
    let held: HashSet<String> = present.iter().map(|(hex, _)| state_key(hex)).collect();
    delta.revived_layers.extend(state.dead_layers.keys().filter(|k| k.starts_with(&state_key("")) && !held.contains(*k)).cloned());
    if present.is_empty() {
        return Ok((delta, stats));
    }
    let markers = blob_pool::marked_blobs(store, &oci_base).await?;
    let (all, complete) = blob_pool::scan_manifests(store, &oci_base).await;
    if !complete {
        stats.roots_incomplete += 1;
        warn!(prefix = %base, "an oci manifest could not be read: keeping every oci blob in the prefix");
    }
    let mut to_claim: Vec<String> = Vec::new();
    for (hex, written) in present {
        let key = state_key(&hex);
        let named = blob_named(&all, hex.as_bytes());
        let (marked, elapsed) = mark_of(state.dead_layers.get(&key), written, Utc::now(), grace_period);
        let grace_elapsed = if marked { elapsed } else { grace_period.is_zero() };
        match blob_action(named, complete, markers.contains(&hex), marked, grace_elapsed) {
            GcAction::Hold => {}
            GcAction::Keep => {
                stats.live_oci_blobs += 1;
                if marked {
                    delta.revived_layers.push(key);
                }
            }
            GcAction::Mark => {
                stats.oci_blobs_dead_found += 1;
                if state.dead_layers.contains_key(&key) {
                    delta.revived_layers.push(key.clone());
                }
                delta.newly_dead_layers.push((key, mark_value(Utc::now(), written)));
            }
            GcAction::Wait => stats.oci_blobs_dead_found += 1,
            GcAction::Claim => {
                stats.oci_blobs_dead_found += 1;
                if dry_run {
                    stats.oci_blobs_deleted += 1;
                } else if try_claim_delete_slot(budget) {
                    to_claim.push(hex);
                } else {
                    stats.budget_denied += 1;
                }
            }
        }
    }
    if to_claim.is_empty() {
        return Ok((delta, stats));
    }

    // Claim (own key), list the markers, read the manifests again, and only then delete (`gc_liveness::delete_decision`).
    let (token, expires_ms) = acquire_lease(store, &format!("{}/gc.oci.lease", base.trim_end_matches('/')), now_ms()).await?;
    let mut claimed: Vec<(String, bool, bool)> = Vec::new();
    for hex in to_claim {
        if stop.is_cancelled() || !lease_window_open(expires_ms, &mut stats, "oci blob", &hex) {
            continue;
        }
        let claim_path = ObjectPath::from(blob_pool::blob_claim_key(&oci_base, &hex, token));
        let own_claim = match put_claim(store, &claim_path, token, if cfg!(feature = "mut_gc_claim_plain_put") { object_store::PutMode::Overwrite } else { object_store::PutMode::Create }).await {
            ClaimEnd::Held => true,
            ClaimEnd::Standing => {
                stats.claims_failed += 1;
                stats.token_collisions += 1;
                error!(blob = %hex, token, "a blob claim already stands under this pass's token and is not its own: the claim is refused and nothing is touched");
                false
            }
            ClaimEnd::Failed(e) => {
                stats.claims_failed += 1;
                error!(blob = %hex, error = %e, "failed to claim an oci blob");
                false
            }
        };
        let prefix = ObjectPath::from(format!("{oci_base}/pending/{hex}"));
        let blocking = blocks(store.list(Some(&prefix)).next().await, &mut stats);
        claimed.push((hex, own_claim, blocking));
    }
    let (second, complete2) = blob_pool::scan_manifests(store, &oci_base).await;
    if !complete2 {
        stats.roots_incomplete += 1;
    }
    for (hex, own_claim, blocking) in claimed {
        let named_now = blob_named(&second, hex.as_bytes());
        let claim_path = ObjectPath::from(blob_pool::blob_claim_key(&oci_base, &hex, token));
        let deleted = if blob_delete(own_claim, blocking, named_now, complete2) == FinalAction::Delete && lease_window_open(expires_ms, &mut stats, "oci blob", &hex) {
            match store.delete(&ObjectPath::from(blob_pool::blob_key(&oci_base, &hex))).await {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => true,
                Err(e) => {
                    warn!(blob = %hex, error = %e, "failed to delete an unnamed oci blob");
                    stats.blob_deletes_failed += 1;
                    false
                }
            }
        } else {
            false
        };
        if deleted {
            info!(blob = %hex, prefix = %base, "deleted unnamed oci blob");
            stats.oci_blobs_deleted += 1;
            delta.deleted_layers.push(state_key(&hex));
        }
        // Only the owner removes a claim.
        if own_claim {
            if !remove_own_claim(store, &claim_path, token).await {
                if !cfg!(feature = "mut_gc_claim_delete_uncounted") {
                    stats.claims_undeleted += 1;
                }
                error!(blob = %hex, "failed to remove the collector's own blob claim");
            }
        }
    }
    Ok((delta, stats))
}

async fn reconcile_chunk_packs(
    content_store: &ContentStore,
    state: &GcState,
    grace_period: Duration,
    budget: &AtomicUsize,
    dry_run: bool,
    collector: &pass::Collector,
    stop: &CancellationToken,
    known: Option<&[String]>,
    pool_drained: bool,
    meter: Option<&register::PoolRegister>,
) -> Result<(GcStateDelta, GcStats)> {
    let mut stats = GcStats::default();
    let mut delta = GcStateDelta::default();
    let pass_start = Utc::now();
    let lease_key = format!("{}/gc.lease", content_store.base_path());
    // This collector's token (unique per pass, taken below once there is a pack to claim): its claim keys carry it. Safety does not read the
    // lease: collectors never contend and never remove each other's claims, so any number of them may run at once; the lease only makes
    // tokens unique.

    // The listing: every pack with when its object was written, the claims of earlier passes, and the markers standing.
    let mut packs: HashMap<(u32, PackId), ListedPack> = HashMap::new();
    let mut marked_packs: HashSet<(u32, PackId)> = HashSet::new();
    let mut earlier_claims: Vec<(u32, PackId, u64)> = Vec::new();
    let base = content_store.base_path();
    let chunks_prefix_str = format!("{}/chunks/", base);
    let chunks_prefix = ObjectPath::from(chunks_prefix_str.clone());
    let mut stream = content_store.object_store().list(Some(&chunks_prefix));
    while let Some(result) = stream.next().await {
        // Charged as it lists: past the run's budget the pool waits here.
        if let Some(meter) = meter
            && packs.len() % register::HOLD_EVERY == register::HOLD_EVERY - 1
        {
            meter.hold(packs.len()).await?;
        }
        let meta = result?;
        let path_str = meta.location.to_string();
        let Some(rel) = path_str.strip_prefix(&chunks_prefix_str) else {
            continue;
        };
        match classify_chunk_key(rel) {
            Some(ChunkKey::Pack(key)) => {
                stats.known_packs += 1;
                packs.insert(key, ListedPack { written: meta.last_modified, size: meta.size, in_manifest: false, in_snapshot: false });
            }
            Some(ChunkKey::Marker(key)) => {
                marked_packs.insert(key);
            }
            // The claims of earlier passes (this pass has not claimed yet): judged for removal once the deletes are done.
            Some(ChunkKey::Claim(key, token)) => earlier_claims.push((key.0, key.1, token)),
            None => {}
        }
    }

    if let Some(meter) = meter {
        meter.hold(packs.len()).await?;
    }

    // A fork child head left `Creating` by a failed rollback pins the packs its manifest names as a root: stale ones go before the scan.
    if !dry_run {
        let (reaped, failed, seen) = reap_stale_creating_heads_at(content_store, state, now_ms(), known).await;
        // Mutation `mut_gc_creating_delta_dropped`: the first sights are not kept, so no run leaves a record for the next one.
        if !cfg!(feature = "mut_gc_creating_delta_dropped") {
            delta.merge(seen);
        }
        stats.creating_heads_reaped += reaped;
        stats.creating_heads_failed += failed;
        let (reaped, failed) = reap_stale_base_claims_at(content_store, now_ms()).await;
        stats.base_claims_reaped += reaped;
        stats.base_claims_failed += failed;
    }

    // First scan: which unnamed packs are worth claiming. Snapshots then manifests, in the kernel's order; a root that cannot be read ends
    // the scans and the pass is incomplete.
    let complete = scan_roots(content_store, &mut packs, &mut stats, known).await;
    if !complete {
        stats.roots_incomplete += 1;
        error!("a manifest or snapshot could not be read — keeping every pack in the prefix");
    }
    // The mark of a pack that is gone leaves the state.
    let listed_keys: HashSet<String> = packs.keys().map(|&(c, p)| pack_key(c, p)).collect();
    delta.revived_packs.extend(state.dead_packs.keys().filter(|k| !listed_keys.contains(*k)).cloned());

    let db = base.rsplit_once("/exports/").map(|(db, _)| db.to_string()).unwrap_or_default();
    let mut to_claim: Vec<(u32, PackId)> = Vec::new();
    for (&(chunk_idx, pack_id), listed) in &packs {
        let key = pack_key(chunk_idx, pack_id);
        // A mark counts only for the object it was made of. The grace is a tuning input: safety does not read it.
        let (marked, elapsed) = mark_of(state.dead_packs.get(&key), listed.written, pass_start, grace_period);
        let grace_elapsed = if marked { elapsed } else { grace_period.is_zero() };
        // A marker blocks unless its holder was superseded or its volume is gone; only unnamed packs with markers are looked into.
        let blocked = if marked_packs.contains(&(chunk_idx, pack_id)) && !listed.in_manifest && !listed.in_snapshot {
            match markers_block(content_store, chunk_idx, pack_id, &mut stats, false).await {
                Ok((blocking, _)) => blocking,
                Err(e) => {
                    stats.markers_unreadable += 1;
                    warn!(chunk_idx, pack_id, error = %e, "pack kept: its markers could not be listed or judged");
                    true
                }
            }
        } else {
            marked_packs.contains(&(chunk_idx, pack_id))
        };
        let action = gc_liveness::gc_action(listed.in_manifest, listed.in_snapshot, complete, blocked, marked, grace_elapsed);
        match action {
            GcAction::Hold => {}
            GcAction::Wait => stats.dead_found += 1,
            GcAction::Keep => {
                if listed.in_manifest {
                    stats.live_packs += 1;
                }
                if gc_liveness::revive(listed.in_manifest, listed.in_snapshot, marked) {
                    delta.revived_packs.push(key);
                }
            }
            GcAction::Mark => {
                stats.dead_found += 1;
                if state.dead_packs.contains_key(&key) {
                    delta.revived_packs.push(key.clone());
                }
                delta.newly_dead_packs.push((key, mark_value(pass_start, listed.written)));
            }
            GcAction::Claim => {
                stats.dead_found += 1;
                stats.eligible_for_deletion += 1;
                if try_claim_delete_slot(budget) {
                    to_claim.push((chunk_idx, pack_id));
                } else {
                    stats.budget_denied += 1;
                }
            }
        }
    }

    if dry_run {
        for &(chunk_idx, pack_id) in &to_claim {
            info!(chunk_idx, pack_id, "would delete orphaned pack (dry-run)");
        }
        stats.packs_deleted += to_claim.len();
        stats.bytes_deleted += to_claim.iter().map(|k| packs[k].size).sum::<u64>();
        if packs.is_empty() && marked_packs.is_empty() {
            settle_lease(content_store, now_ms(), true, &mut stats).await;
        }
        stats.prefixes_scanned += 1;
        return Ok((delta, stats));
    }

    // The lease is taken only to claim (`gc_liveness::lease_needed`): its CREATE would resurrect a prefix a purge removed since the listing.
    let leased = gc_liveness::lease_needed(dry_run, to_claim.len());
    let (token, expires_ms) = if leased { acquire_lease(content_store.object_store(), &lease_key, now_ms()).await? } else { (0, 0) };
    if leased {
        stats.leases_taken += 1;
    }

    // Claim every chosen pack, then list its markers (removing those whose holder cannot publish): from here a writer that finds the
    // pack stored sees the claim and retries. The packs are independent (no step reads another pack's claim), so the loop runs
    // `CLAIM_CONCURRENCY` wide; each step keeps its own stats and they are merged.
    let claim_one = |(chunk_idx, pack_id): (u32, PackId)| {
        async move {
            let mut stats = GcStats::default();
            // A run told to stop claims nothing more.
            if stop.is_cancelled() {
                return (None, stats);
            }
            // A step starts only if it ends before the lease expires (`gc_liveness::may_act`): the rest is left to the next pass.
            if !gc_liveness::may_act(now_ms(), expires_ms) {
                stats.claims_expired += 1;
                error!(chunk_idx, pack_id, "claim skipped: the collector lease would expire first");
                return (None, stats);
            }
            // The collector's own claim key: no other collector's claim stops it, none of its own is ever removed by another.
            let own_claim = match content_store.claim_pack(chunk_idx, pack_id, token).await {
                Ok(()) => true,
                Err(e) => {
                    stats.claims_failed += 1;
                    if matches!(e, crate::block::content_store::ContentStoreError::PackClaimStanding { .. }) {
                        stats.token_collisions += 1;
                    }
                    error!(chunk_idx, pack_id, error = %e, "failed to claim a pack");
                    false
                }
            };
            let blocking = match markers_block(content_store, chunk_idx, pack_id, &mut stats, true).await {
                Ok((blocking, reclaim)) => {
                    for key in content_store.delete_reclaimable_markers(&reclaim).await {
                        stats.markers_undeleted += 1;
                        warn!(chunk_idx, pack_id, marker = %key, "failed to delete a dead marker");
                    }
                    blocking
                }
                Err(e) => {
                    stats.markers_unreadable += 1;
                    warn!(chunk_idx, pack_id, error = %e, "pack kept: its markers could not be listed or judged");
                    true
                }
            };
            (Some(((chunk_idx, pack_id), own_claim, blocking)), stats)
        }
    };
    let mut claimed: Vec<((u32, PackId), bool, bool)> = Vec::new();
    let mut claims = futures::stream::iter(to_claim.iter().copied()).map(claim_one).buffer_unordered(CLAIM_CONCURRENCY);
    while let Some((step, step_stats)) = claims.next().await {
        stats.merge(step_stats);
        claimed.extend(step);
    }
    drop(claims);

    // Second scan, after the claims and the marker listing: the delete rests on this one.
    let mut second: HashMap<(u32, PackId), ListedPack> = claimed
        .iter()
        .map(|&(key, _, _)| (key, ListedPack { written: pass_start, size: 0, in_manifest: false, in_snapshot: false }))
        .collect();
    // It reads the heads, then the snapshots, then the manifests
    // (`gc_scan::scan_after`; `thm_no_named_pack_is_collected`: no copy epoch, no re-LIST). Its preconditions, each held in production:
    // O1 the pass record stands before the heads are listed, so a snapshot tombed during the scan is not removed until it ends (below);
    // O2 no copy from a tag or a head to a head (CT 3.5); O3 a base is never dropped while a head or snapshot names it (G9): only its own failed promote or bless scratch deletes one (`delete_base_if`,
    // `end_scratch`), and a purge deletes only the disk's own manifest (`purge_gate`);
    // O4 no writer publishes into a claimed pack (Theorem G: the claims above); O5 a cut lands its snapshot under its head's flush lock
    // (`WriteCache::snapshot_owned`, `put_cut_manifest`), as does a self-tag (`publish_self_tag`).
    let mut record: Option<PassRecord> = None;
    let complete2 = if second.is_empty() {
        true
    } else {
        match PassRecord::begin(content_store, collector, token, &db).await {
            Err(why) => {
                stats.chunks_record_not_begun += 1;
                error!(%why, "every pack kept: the chunks pass record did not begin the pass");
                false
            }
            Ok(r) => {
                let mut rescan = GcStats::default();
                let mut scanned = scan_roots(content_store, &mut second, &mut rescan, None).await;
                // The total-wipe guard again, over the listing the delete rests on: the pool's last head may have gone during the run.
                if !cfg!(feature = "mut_gc_round_listing_unguarded")
                    && rescan.empty_head_listings > 0
                    && glidefs_kernels::gc_pass::total_wipe(0, second.len(), 0, pool_drained)
                {
                    stats.total_wipe_refused += 1;
                    scanned = false;
                    error!(prefix = %base, "REFUSED: the head register lists no head any more, yet this pool holds packs: every pack kept (`--pool-drained` releases a drained pool)");
                }
                // F5: a delete follows a read of the own record that found it.
                let stands = r.stands(content_store).await;
                if !stands {
                    stats.chunks_record_lost += 1;
                    error!("every pack kept: the chunks pass record is gone or unreadable");
                }
                record = Some(r);
                scanned && stands
            }
        }
    };
    if !complete2 {
        stats.roots_incomplete += 1;
    }
    let mut decisions: Vec<gc_liveness::PackVerdict> = Vec::with_capacity(claimed.len());
    for &((chunk_idx, pack_id), own_claim, blocking) in &claimed {
        let listed = &second[&(chunk_idx, pack_id)];
        decisions.push(gc_liveness::PackVerdict::decide(chunk_idx, pack_id, own_claim, blocking, listed.in_manifest, listed.in_snapshot, complete2));
    }
    // The Delete decisions go in batches of at most `DELETE_BATCH` keys (one request each), sent one after another. The lease window is read
    // before each batch is sent (`gc_liveness::may_act`): a batch that would end after the lease expires is not sent, and every pack in it
    // is released (nothing was sent, so its claim is removed below and the pack stays for the next pass).
    let mut deleted_keys: HashSet<(u32, PackId)> = HashSet::new();
    let mut unsettled: HashSet<(u32, PackId)> = HashSet::new();
    for batch in decisions.chunks_mut(gc_liveness::DELETE_BATCH) {
        let window_open = !batch.iter().any(|d| d.is_delete()) || gc_liveness::may_act(now_ms(), expires_ms);
        for d in batch.iter_mut() {
            if !window_open && d.is_delete() {
                stats.claims_expired += 1;
                let (chunk_idx, pack_id) = d.key();
                error!(chunk_idx, pack_id, "delete skipped: the collector lease would expire first");
            }
            d.within_lease(window_open);
        }
        // Exactly the packs decided `Delete` (`gc_liveness::batch_keys`), per-key results. A pack the store did not confirm gone may still be
        // deleted by a request that lands late: it is counted, logged at error, never counted as deleted, and its claim stays (below).
        let deleted = content_store.delete_decided_packs(batch).await;
        stats.pack_deletes_failed += deleted.failed.len();
        for &(chunk_idx, pack_id) in &deleted.failed {
            warn!(chunk_idx, pack_id, errors = ?deleted.errors, "failed to delete pack: it may still be deleted, so its claim stays");
        }
        // The circuit breaker is open: nothing was sent for these, so nothing is in flight (their claims go, the packs stay for the next pass).
        stats.deletes_not_sent += deleted.unsent.len();
        for &(chunk_idx, pack_id) in &deleted.unsent {
            error!(chunk_idx, pack_id, errors = ?deleted.errors, "delete not sent: the store's circuit breaker is open");
        }
        deleted_keys.extend(deleted.gone.iter().copied());
        unsettled.extend(deleted.failed.iter().copied());
    }
    // The pass is over: its record goes, so it no longer defers a snapshot's removal. One that cannot be deleted stays (counted, logged at error):
    // the store retries it (`end_pass_record`), the next process start of this collector id reaps it (`gc_pass::Ph::StaleList`) at the latest, and until then snapshot objects wait, never packs.
    if let Some(r) = record.take() {
        if !r.end(content_store).await {
            stats.chunks_record_undeleted += 1;
        }
    }
    // The collector drops its own claims, and only those, in one bulk request: after a DELETE the store confirmed, or when nothing was sent
    // for the pack (released). A pack whose DELETE failed or is unconfirmed KEEPS its claim: the request may yet apply, and the claim stands
    // until the DELETE has definitely finished (a paused collector still holds the key; clearing it would let a writer reuse the key and
    // lose the pack). A claim another collector left (crashed, slow) stays: it retires the key for writers and blocks no collector. One that
    // cannot be removed stays for good (the next pass has a new token): it is counted and logged at error, never dropped quietly.
    let mut own: Vec<Reclaim<(u32, PackId)>> = Vec::new();
    for &(key, own_claim, _) in &claimed {
        if !own_claim {
            continue;
        }
        let outcome = if deleted_keys.contains(&key) {
            DeleteOutcome::Confirmed
        } else if unsettled.contains(&key) {
            DeleteOutcome::Unconfirmed
        } else {
            DeleteOutcome::NotSent
        };
        match Reclaim::own_claim(key.0, key.1, outcome) {
            Some(go) => own.push(go),
            None => stats.claims_kept += 1,
        }
    }
    if !own.is_empty() {
        let cleared = content_store.clear_own_claims(&own, token).await;
        for &(chunk_idx, pack_id) in &cleared.failed {
            if !cfg!(feature = "mut_gc_claim_delete_uncounted") {
                stats.claims_undeleted += 1;
            }
            error!(chunk_idx, pack_id, errors = ?cleared.errors, "failed to remove the collector's own pack claim");
        }
    }
    for &(key @ (chunk_idx, pack_id), _, _) in &claimed {
        if deleted_keys.contains(&key) {
            delta.deleted_packs.push(pack_key(chunk_idx, pack_id));
            stats.packs_deleted += 1;
            stats.bytes_deleted += packs.get(&key).map_or(0, |p| p.size);
        } else if !unsettled.contains(&key) {
            info!(chunk_idx, pack_id, "pack not deleted: a marker or a root holds it");
        }
    }

    // Claims of earlier passes (kept because their DELETE was unconfirmed, or left by a crash) go once their pack is gone and their pass can no
    // longer act (`gc_liveness::stale_claim_reapable`); nothing else removes them. A pack is gone if this pass's DELETE was confirmed or the
    // listing at the start of the pass did not have it. A claim that cannot be removed stays, counted and logged at error.
    let reapable: Vec<Reclaim<(u32, PackId, u64)>> = earlier_claims
        .iter()
        .filter_map(|&(c, p, t)| Reclaim::stale_claim(c, p, t, deleted_keys.contains(&(c, p)) || !packs.contains_key(&(c, p)), now_ms()))
        .collect();
    if !reapable.is_empty() {
        let cleared = content_store.clear_stale_claims(&reapable).await;
        stats.stale_claims_removed += reapable.len() - cleared.failed.len();
        stats.stale_claims_undeleted += cleared.failed.len();
        for &(chunk_idx, pack_id) in &cleared.failed {
            error!(chunk_idx, pack_id, errors = ?cleared.errors, "failed to remove a stale pack claim");
        }
    }

    // A prefix with no chunk objects may hold only a lease a purge stranded (this pass's own is left to the next pass, once it expires).
    if packs.is_empty() && marked_packs.is_empty() {
        settle_lease(content_store, now_ms(), false, &mut stats).await;
    }
    stats.prefixes_scanned += 1;
    Ok((delta, stats))
}

/// Delete the prefix's `gc.lease` when it is all the prefix holds and it has expired by the margin (`gc_liveness::lone_lease_reapable`).
/// No pass can still act on it (a pass starts a step only before its expiry), a create writes its definition or first object before
/// anything else so a prefix a create has begun lists more than the lease, and a delete that races a pass that took the lease since costs
/// nothing: the next token is seeded from the clock and exceeds every token of the deleted lease (`next_token`). A lone lease that is not
/// yet reapable is counted (`leases_waiting`). A failed list, read or delete is counted (`leases_unreaped`) and logged at error; the next
/// pass retries. `dry_run` only counts what it would reap.
async fn settle_lease(
    content_store: &ContentStore,
    now_ms: u64,
    dry_run: bool,
    stats: &mut GcStats,
) {
    let base = content_store.base_path().to_string();
    let lease = ObjectPath::from(format!("{base}/gc.lease"));
    let prefix = ObjectPath::from(base.clone());
    let mut list = content_store.object_store().list(Some(&prefix));
    let mut others = Vec::new();
    while let Some(item) = list.next().await {
        match item {
            Ok(m) => {
                others.push(m.location);
                if others.len() > 1 {
                    break;
                }
            }
            Err(e) => {
                stats.leases_unreaped += 1;
                tracing::error!(prefix = %base, error = %e, "could not list a prefix to settle its collector lease");
                return;
            }
        }
    }
    drop(list);
    let expected_lone = others.len() == 1 && others[0] == lease;
    // The kernel decides even for a prefix that is not lone (the lease is then not read: its expiry cannot make it reapable).
    let expires_ms = if !expected_lone {
        0
    } else {
        match content_store.object_store().get(&lease).await {
            Ok(r) => match r.bytes().await {
                Ok(b) => match parse_lease(&b) {
                    Ok(l) => l.1,
                    Err(e) => {
                        stats.leases_unreaped += 1;
                        stats.corrupt_leases += 1;
                        tracing::error!(prefix = %base, error = %e, "a lone collector lease is corrupt: left in place");
                        return;
                    }
                },
                Err(e) => {
                    stats.leases_unreaped += 1;
                    tracing::error!(prefix = %base, error = %e, "could not read a lone collector lease");
                    return;
                }
            },
            Err(object_store::Error::NotFound { .. }) => return,
            Err(e) => {
                stats.leases_unreaped += 1;
                tracing::error!(prefix = %base, error = %e, "could not read a lone collector lease");
                return;
            }
        }
    };
    if !gc_liveness::lone_lease_reapable(
        expected_lone,
        now_ms,
        expires_ms.min(0x3FFF_FFFF_FFFF_FFFF),
    ) {
        if expected_lone {
            stats.leases_waiting += 1;
        }
        return;
    }
    if dry_run {
        stats.leases_reaped += 1;
        return;
    }
    match content_store.object_store().delete(&lease).await {
        Ok(()) | Err(object_store::Error::NotFound { .. }) => {
            stats.leases_reaped += 1;
            info!(prefix = %base, "deleted a lone expired collector lease");
        }
        Err(e) => {
            stats.leases_unreaped += 1;
            tracing::error!(prefix = %base, error = %e, "could not delete a lone collector lease");
        }
    }
}

/// The `chunks/` pass's record: the same `P/gc.pass/{collector}/{boot}/{pass}` object `gc_pass` writes (`gc/pass.rs`), so a `p/` pass that lists the open
/// records defers the removal of a snapshot object while this pass reads the snapshots (s9.4, `snap_f`). It shares the collector id and boot, so
/// the `p/` pass's process-start reap of the collector's own earlier records (`Ph::StaleList`) also clears one a crash left. Its `pass` number
/// sets the top bit of the pass's lease token, so it can never be a `p/` pass's (1, 2, ...). The body is the key (as `gc_pass`'s: a read-back after
/// an ambiguous PUT can tell the record is ours).
struct PassRecord {
    path: ObjectPath,
}

impl PassRecord {
    fn path_of(content_store: &ContentStore, collector: &pass::Collector, token: u64, db: &str) -> ObjectPath {
        use glidefs_kernels::key_grammar::{Fam, KeyArgs, build};
        let args = KeyArgs { fam: Fam::GcPass, h: 0, vol: &[], inc: collector.boot, tok: 0, seq: token | (1 << 63), cid: 0, x: collector.id.as_bytes() };
        let key = build(content_store.base_path().as_bytes(), db.as_bytes(), &args);
        ObjectPath::from(String::from_utf8(key).expect("a pass record key is UTF-8"))
    }

    /// PUT the record create-only; `Ok` only if the pass may begin (`gc_scan::record_begins`).
    async fn begin(content_store: &ContentStore, collector: &pass::Collector, token: u64, db: &str) -> std::result::Result<Self, &'static str> {
        use glidefs_kernels::gc_pass::PutEnd;
        use glidefs_kernels::gc_scan::{ReadBack, record_begins};
        use object_store::{PutMode, PutOptions, PutPayload};
        let path = Self::path_of(content_store, collector, token, db);
        let store = content_store.object_store();
        let end = match store.put_opts(&path, PutPayload::from(path.to_string().into_bytes()), PutOptions::from(PutMode::Create)).await {
            Ok(_) => PutEnd::Applied,
            Err(object_store::Error::AlreadyExists { .. }) => PutEnd::Exists,
            Err(object_store::Error::Precondition { .. }) => PutEnd::Refused,
            // Any other answer may have landed: the read-back decides.
            Err(e) => {
                warn!(key = %path, error = %e, "the chunks pass record PUT is ambiguous");
                PutEnd::Ambiguous
            }
        };
        let back = if end == PutEnd::Ambiguous { Self::read_back(store, &path).await } else { ReadBack::Gone };
        if record_begins(end, back) { Ok(Self { path }) } else { Err("the record was not written") }
    }

    async fn read_back(store: &Arc<dyn object_store::ObjectStore>, path: &ObjectPath) -> glidefs_kernels::gc_scan::ReadBack {
        use glidefs_kernels::gc_scan::ReadBack;
        match store.get(path).await {
            Ok(r) => match r.bytes().await {
                Ok(b) if b.as_ref() == path.to_string().as_bytes() => ReadBack::Found,
                Ok(_) => ReadBack::Gone,
                Err(_) => ReadBack::Unreadable,
            },
            Err(object_store::Error::NotFound { .. }) => ReadBack::Gone,
            Err(_) => ReadBack::Unreadable,
        }
    }

    /// The recheck before any delete: the own record is read and found (`gc_scan::record_stands`).
    async fn stands(&self, content_store: &ContentStore) -> bool {
        glidefs_kernels::gc_scan::record_stands(Self::read_back(content_store.object_store(), &self.path).await)
    }

    /// Delete the record (idempotent: a record already gone is success). `false`: the store did not confirm it gone: it is owed, counted and
    /// retried by the store (`ContentStore::end_pass_record`), and the next process start of this collector id reaps it at the latest.
    async fn end(self, content_store: &ContentStore) -> bool {
        !content_store.end_pass_record(&self.path).await
    }
}

/// Scan the heads, then the snapshots, then the manifests, in the order [`glidefs_kernels::gc_scan::scan_after`] gives; set the flags of the packs
/// each names. `false`: a root could not be read (the scans then stop and the pass keeps every pack).
async fn scan_roots(
    content_store: &ContentStore,
    packs: &mut HashMap<(u32, PackId), ListedPack>,
    stats: &mut GcStats,
    known: Option<&[String]>,
) -> bool {
    use glidefs_kernels::gc_scan::{scan_after, Class};
    let mut complete = true;
    let mut prev = None;
    while let Some(class) = scan_after(prev) {
        if complete {
            complete = match class {
                Class::Heads => scan_heads(content_store, packs, stats, known).await,
                Class::Snapshots => scan_snapshots(content_store, packs, stats).await,
                Class::Manifests => scan_manifests(content_store, packs, stats).await,
            };
        }
        prev = Some(class);
    }
    complete
}

/// Read one manifest: the packs it names. A manifest that is gone is `Ok(None)`.
async fn read_manifest(
    store: &std::sync::Arc<dyn object_store::ObjectStore>,
    location: &ObjectPath,
    name: &str,
) -> Result<Option<Vec<(u32, PackId)>>> {
    let response = match store.get(location).await {
        Ok(r) => r,
        Err(object_store::Error::NotFound { .. }) => {
            warn!(manifest = %name, "manifest disappeared during GC");
            return Ok(None);
        }
        Err(e) => return Err(anyhow::anyhow!("failed to fetch manifest {}: {}", name, e)),
    };
    let data = response.bytes().await.map_err(|e| anyhow::anyhow!("failed to read manifest {} bytes: {}", name, e))?;
    // A bless's claim on a base name names no pack: a root with nothing in it (it is read as one).
    if crate::block::base_trailer::claim_token(&data).is_some() {
        return Ok(Some(Vec::new()));
    }
    match VolumeManifest::deserialize_stored(&data) {
        Ok(vm) => Ok(Some(vm.chunk_packs())),
        Err(e) => Err(anyhow::anyhow!("failed to parse volume manifest {}: {}", name, e)),
    }
}

enum ChunkKey {
    Pack((u32, PackId)),
    Marker((u32, PackId)),
    /// A collector's claim on the pack key, with its token.
    Claim((u32, PackId), u64),
}

/// What a key under `chunks/` is: `{chunk}/{pack}.pack`, `{chunk}/{pack}.pack.claim`, `{chunk}/{pack}.pack.{owner}[.{try}].mk`.
fn classify_chunk_key(rel: &str) -> Option<ChunkKey> {
    let (chunk, file) = rel.split_once('/')?;
    let chunk_idx = chunk.parse::<u32>().ok()?;
    let (hex, rest) = file.split_once(".pack")?;
    if hex.len() != 16 {
        return None;
    }
    let key = (chunk_idx, u64::from_str_radix(hex, 16).ok()?);
    match rest {
        "" => Some(ChunkKey::Pack(key)),
        r if r.starts_with('.') && r.ends_with(".mk") => Some(ChunkKey::Marker(key)),
        r => Some(ChunkKey::Claim(key, r.strip_prefix(".claim.")?.parse().ok()?)),
    }
}

/// Whether a marker on the pack blocks its deletion, and the markers that do not (their holder cannot publish: a newer fence token holds
/// the volume, or the volume is gone): `gc_liveness::marker_reclaimable` decides each.
///
/// `reap`: this call will delete the markers it returns (the claim step), so a scratch's marker it judges reclaimable is reclaimable only once the
/// scratch's claim on its base name is deleted (`ContentStore::drop_base_claim`): a base PUT that lands after is refused by the store, so what the
/// pack's deletion follows can never be named by a late base. A claim that cannot be deleted keeps the marker (counted, retried next pass).
async fn markers_block(
    content_store: &ContentStore,
    chunk_idx: u32,
    pack_id: PackId,
    stats: &mut GcStats,
    reap: bool,
) -> Result<(bool, Vec<Reclaim<ObjectPath>>)> {
    let mut blocking = false;
    let mut reclaim = Vec::new();
    for (key, token) in content_store.list_markers(chunk_idx, pack_id).await? {
        let licence = match parse_marker_token(&token) {
            Some((volume, generation, lease)) => {
                // Where the holder's stamp is kept is the kernel's call (`stamp_source`): a volume's is its head, a base's its manifest object, and a
                // bless scratch cache has neither (a base writer: no head, no scratch manifest). A record that exists but does not parse is
                // unreadable: it blocks (warned; the root scan counts it in manifest_errors and, being incomplete, keeps every pack too). One read
                // decides both. A base has no definition: an absent manifest there means "not published yet", never "gone".
                let holder = gc_liveness::holder_of(volume.as_bytes());
                let (stamp, unparsed) = match gc_liveness::stamp_source(holder) {
                    gc_liveness::StampSource::Manifest => match content_store.get_manifest(&volume).await? {
                        Some((data, _)) => match VolumeManifest::deserialize(&data) {
                            Ok(vm) => (Some((vm.generation, vm.lease_revision)), false),
                            Err(e) => {
                                warn!(volume, chunk_idx, pack_id, error = %e, "marker kept: the volume's manifest does not parse");
                                // Mutant: an unparsable holder manifest reads as "no manifest", so the definition decides.
                                (None, !cfg!(feature = "mut_gc_unparsed_manifest_reclaims"))
                            }
                        },
                        None => (None, false),
                    },
                    gc_liveness::StampSource::Head => match content_store.heads()?.read(&volume).await {
                        Ok(Some(r)) => (Some(((r.head().tok >> 64) as u64, r.head().tok as u64)), false),
                        Ok(None) => (None, false),
                        // A head that does not decode is unreadable like an unparsable manifest: it blocks and the pass counts it.
                        Err(e @ (crate::head::Error::Corrupt { .. } | crate::head::Error::LegacyHead { .. })) => {
                            warn!(volume, chunk_idx, pack_id, error = %e, "marker kept: the volume's head does not decode");
                            (None, !cfg!(feature = "mut_gc_unparsed_manifest_reclaims"))
                        }
                        // A head that cannot be read now says nothing about the volume: the marker cannot be judged (the caller keeps the pack and counts it).
                        Err(e) => return Err(crate::block::content_store::ContentStoreError::from(e).into()),
                    },
                    gc_liveness::StampSource::Nowhere => (None, false),
                };
                // What kind of holder this is is the kernel's call (`holder_of`): only a volume has a definition to read (any other kind is
                // passed `Def::Found`, which the kernel ignores for it); a base and a bless scratch cache with no manifest have not
                // published yet; an unknown shape blocks.
                // A volume's definition is its head (T4.1), which the read above answered: found, or a 404 (the volume is gone). A head the store
                // could not answer for returned `Err` above (the pack stays, `markers_unreadable`), so the definition is never `Unknown` here.
                let definition = if unparsed || holder != Holder::Volume || stamp.is_some() { Def::Found } else { Def::Absent };
                if holder == Holder::Unknown {
                    stats.markers_unknown_holder += 1;
                    warn!(volume, chunk_idx, pack_id, "marker kept: the holder's name is none of a volume, a base or a bless scratch cache");
                }
                if stamp.is_none() && matches!(holder, Holder::Base | Holder::Scratch) {
                    stats.markers_held_unpublished += 1;
                }
                // The licence to delete the marker is the kernel's verdict ([`Reclaim::marker`]); an unparsed record never licenses.
                let licence = if unparsed { None } else { Reclaim::marker(key.clone(), stamp, holder, definition, (generation, lease), now_ms()) };
                if licence.is_some() && reap && holder == Holder::Scratch && let Some(base) = scratch_base_of(&volume) {
                    // The claim goes before the marker. The scratch's token (`scratch_token`, its `.0`) is the claim's.
                    match content_store.drop_base_claim(&format!("bases/{base}"), generation).await {
                        Ok(_) => licence,
                        Err(e) => {
                            stats.base_claims_failed += 1;
                            warn!(volume, chunk_idx, pack_id, error = %e, "marker kept: the dead bless's claim on its base name could not be deleted");
                            None
                        }
                    }
                } else {
                    licence
                }
            }
            None => None,
        };
        if let Some(licence) = licence {
            reclaim.push(licence);
        } else {
            blocking = true;
        }
    }
    Ok((blocking, reclaim))
}

/// `{hex of the volume name}@{generation:x}.{lease:x}`, then `.{try}` (`marker_release::try_segment`; a marker from before tries has none).
fn parse_marker_token(token: &str) -> Option<(String, u64, u64)> {
    let (hex, fence) = token.rsplit_once('@')?;
    let fence = fence.get(..glidefs_kernels::marker_release::fence_len(fence.as_bytes()))?;
    let (g, l) = fence.split_once('.')?;
    let bytes = (0..hex.len()).step_by(2).map(|i| u8::from_str_radix(hex.get(i..i + 2)?, 16).ok()).collect::<Option<Vec<u8>>>()?;
    Some((String::from_utf8(bytes).ok()?, u64::from_str_radix(g, 16).ok()?, u64::from_str_radix(l, 16).ok()?))
}

/// A dead mark's value: when it was made and the write time of the pack object it was made of (`{ts}@{written}`).
fn mark_value(at: DateTime<Utc>, written: DateTime<Utc>) -> String {
    format!("{}@{}", at.to_rfc3339(), written.to_rfc3339())
}

/// Whether the stored mark is one of the object written at `written`, and whether it has aged the grace period (`gc_state::mark_age`).
fn mark_of(value: Option<&String>, written: DateTime<Utc>, now: DateTime<Utc>, grace_period: Duration) -> (bool, bool) {
    let Some(value) = value else { return (false, false) };
    let ms = |t: DateTime<Utc>| u64::try_from(t.timestamp_millis()).unwrap_or(0);
    let of_this = mark_of_object(value, written);
    let Some(at) = of_this.or_else(|| value.split('@').next().and_then(|at| at.parse().ok())) else { return (false, false) };
    glidefs_kernels::gc_state::mark_age(of_this.is_some(), ms(at), ms(now), u64::try_from(grace_period.as_millis()).unwrap_or(u64::MAX))
}

/// The time of a mark made of this very object. A plain timestamp (a mark from before objects were recorded) counts for any object.
fn mark_of_object(value: &str, written: DateTime<Utc>) -> Option<DateTime<Utc>> {
    match value.split_once('@') {
        Some((at, of)) => (of.parse::<DateTime<Utc>>().ok()? == written).then(|| at.parse().ok()).flatten(),
        None => value.parse().ok(),
    }
}

/// A pack the pass listed, and what the scans found naming it.
struct ListedPack {
    written: DateTime<Utc>,
    size: u64,
    in_manifest: bool,
    in_snapshot: bool,
}

/// Scan every live manifest 16-wide (the bases and the self-tags); mark the listed packs each names. `false`: a manifest could not be read (a manifest
/// that vanished between the listing and its read is deleted, not unreadable).
async fn scan_manifests(
    content_store: &ContentStore,
    packs: &mut HashMap<(u32, PackId), ListedPack>,
    stats: &mut GcStats,
) -> bool {
    let manifests_prefix_str = format!("{}/manifests/", content_store.base_path());
    let manifests_prefix = ObjectPath::from(manifests_prefix_str.clone());
    let store = std::sync::Arc::clone(content_store.object_store());
    let mut results = content_store
        .object_store()
        .list(Some(&manifests_prefix))
        .map(move |result| {
            let store = std::sync::Arc::clone(&store);
            let prefix = manifests_prefix_str.clone();
            async move {
                let meta = result.map_err(|e| anyhow::anyhow!("failed to list manifests: {}", e))?;
                let path_str = meta.location.to_string();
                let name = match path_str.strip_prefix(&prefix) {
                    Some(r) if !r.is_empty() && !crate::block::content_store::is_manifest_sidecar(r) => r.to_string(),
                    // skip legacy sidecars (.boot-set, .hot-set) + non-manifest entries
                    _ => return Ok::<_, anyhow::Error>(None),
                };
                read_manifest(&store, &meta.location, &name).await
            }
        })
        .buffer_unordered(16);
    while let Some(result) = results.next().await {
        match result {
            Ok(Some(pack_ids)) => {
                for id in pack_ids {
                    if let Some(listed) = packs.get_mut(&id) {
                        listed.in_manifest = true;
                    }
                }
                stats.manifests_scanned += 1;
            }
            Ok(None) => {}
            Err(e) => {
                warn!("{}", e);
                stats.manifest_errors += 1;
                return false;
            }
        }
    }
    true
}

/// The base a bless scratch cache's holder name is for (`bless-oci-{base}`, `bless-erofs-{base}`).
fn scratch_base_of(holder: &str) -> Option<&str> {
    holder.strip_prefix("bless-oci-").or_else(|| holder.strip_prefix("bless-erofs-"))
}

/// Delete every bless claim on a base name whose bless is dead (`gc_liveness::claim_reapable`: its token a TTL and a margin old). A crashed bless leaves
/// its claim (the bless that ran to its end dropped it), and with no pack of its own uploaded no marker would ever lead the collector to it. The delete is
/// `If-Match` on the version read (`ContentStore::drop_base_claim`), so a base published over it is never touched. A claim that cannot be read or
/// deleted is counted and left for the next pass: the name stays held, and its packs stay marked.
pub(crate) async fn reap_stale_base_claims_at(content_store: &ContentStore, now_ms: u64) -> (usize, usize) {
    let (mut reaped, mut failed) = (0, 0);
    let prefix_str = format!("{}/manifests/bases/", content_store.base_path());
    let store = std::sync::Arc::clone(content_store.object_store());
    let mut list = store.list(Some(&ObjectPath::from(prefix_str.clone())));
    while let Some(entry) = list.next().await {
        let Ok(meta) = entry else { return (reaped, failed + 1) };
        // Only an object the size of a claim could be one: the others are not read.
        if !crate::block::base_trailer::is_claim_size(meta.size as usize) {
            continue;
        }
        let Some(base) = meta.location.as_ref().strip_prefix(&prefix_str).map(str::to_string) else { continue };
        let name = format!("bases/{base}");
        match content_store.get_bless_slot(&name).await {
            Ok(Some((bytes, _))) => match crate::block::base_trailer::claim_token(&bytes) {
                Some(token) if gc_liveness::claim_reapable(token, now_ms) => match content_store.drop_base_claim(&name, token).await {
                    Ok(false) => {}
                    Ok(true) => {
                        warn!(base, token, "deleted the claim of a dead bless (its bless crashed, or ran past the scratch TTL)");
                        reaped += 1;
                    }
                    Err(e) => {
                        warn!(base, error = %e, "a dead bless's claim could not be deleted: retried next pass");
                        failed += 1;
                    }
                },
                _ => {}
            },
            Ok(None) => {}
            Err(e) => {
                warn!(base, error = %e, "a base claim could not be read to judge it: retried next pass");
                failed += 1;
            }
        }
    }
    (reaped, failed)
}

/// Delete every head still `Creating` after `CREATING_REAP_MS` (`gc_liveness::creating_head_reapable`: its create died or its rollback delete failed
/// and was forgotten with its process; a live create is `Live` or rolled back in seconds). The delete is conditional on the version judged
/// (`HeadRegister::reap_creating`). A head that cannot be read or deleted is counted and left for the next pass; it stays a root meanwhile.
///
/// A head's age is the time since a run first saw it at this `(inc, ver)` (`gc_liveness::creating_first_seen`): the store keeps no write time, so
/// the first sight is kept in the pool's state (`GcState::creating_seen`), because `glidefs gc` is one run per process and a memory that dies with
/// it would read every head as just seen. The returned delta carries the first sights to keep and the records to drop. **Axiom** for the liveness
/// lemma (`lemma_a_recorded_head_is_reaped_by_a_later_run`): the collector keeps running and its saves are not all superseded.
pub(crate) async fn reap_stale_creating_heads_at(content_store: &ContentStore, state: &GcState, now_ms: u64, known: Option<&[String]>) -> (usize, usize, GcStateDelta) {
    let mut delta = GcStateDelta::default();
    let (mut reaped, mut failed) = (0, 0);
    let Ok(heads) = content_store.heads() else { return (0, 0, delta) };
    let names = match names_of(&heads, known).await {
        Ok(n) => n,
        Err(e) => {
            warn!(error = %e, "the heads could not be listed to find stale Creating ones: retried next pass");
            return (reaped, failed + 1, delta);
        }
    };
    let prefix = format!("{}/", content_store.base_path());
    // The keys whose record stays: a head judged `Creating` this run and not reaped, or one this run could not read.
    let mut kept: std::collections::HashSet<String> = std::collections::HashSet::new();
    for name in names.iter() {
        let key = format!("{prefix}{name}");
        match heads.read(&name).await {
            Ok(Some(r)) if r.head().life == crate::head::HeadLife::Creating => {
                let (inc, ver) = (r.head().inc, r.head().ver);
                let inc_hex = format!("{inc:032x}");
                // A record of another incarnation or version is another head's: this one is first seen now.
                let recorded = state.creating_seen.get(&key).filter(|s| s.inc == inc_hex && s.ver == ver).map(|s| s.at_ms);
                let first = gc_liveness::creating_first_seen(recorded, now_ms);
                let age_ms = gc_liveness::creating_age(first, now_ms);
                if !gc_liveness::creating_head_reapable(true, age_ms) {
                    delta.creating_seen.push((key.clone(), CreatingSeen { inc: inc_hex, ver, at_ms: first }));
                    kept.insert(key);
                    continue;
                }
                match heads.reap_creating(&name, inc, ver).await {
                    Ok(true) => {
                        warn!(volume = %name, age_ms, "deleted a stale Creating head (its create died or its rollback was lost)");
                        reaped += 1;
                    }
                    Ok(false) => {}
                    Err(e) => {
                        warn!(volume = %name, error = %e, "a stale Creating head could not be deleted: retried next pass");
                        delta.creating_seen.push((key.clone(), CreatingSeen { inc: inc_hex, ver, at_ms: first }));
                        kept.insert(key);
                        failed += 1;
                    }
                }
            }
            Ok(_) => {}
            Err(e) => {
                warn!(volume = %name, error = %e, "a head could not be read to judge it: retried next pass");
                kept.insert(key);
                failed += 1;
            }
        }
    }
    // A record of this prefix whose head is no longer `Creating` (reaped, gone, `Live`, `Purging`) is dropped: the file holds heads still to age.
    delta.creating_forgotten.extend(state.creating_seen.keys().filter(|k| k.starts_with(&prefix) && !kept.contains(*k)).cloned());
    (reaped, failed, delta)
}

/// Every volume's manifest is its head's (`h/{h}/{vol}`, DESIGN-v5.1 s2): each head is a root, and the `chunks/` packs its manifest names are live.
/// The heads are listed and read through the head register (the daemon's metadata store, S3 Standard or DynamoDB), never from the object store.
/// `false`: a head could not be listed, read or decoded (the pass is incomplete and keeps every pack).
async fn scan_heads(
    content_store: &ContentStore,
    packs: &mut HashMap<(u32, PackId), ListedPack>,
    stats: &mut GcStats,
    known: Option<&[String]>,
) -> bool {
    let heads = match content_store.heads() {
        Ok(h) => h,
        Err(e) => {
            warn!("the head register is unavailable: {e}");
            stats.manifest_errors += 1;
            return false;
        }
    };
    let names = match names_of(&heads, known).await {
        Ok(n) => n,
        Err(e) => {
            warn!("failed to list heads: {e}");
            stats.manifest_errors += 1;
            return false;
        }
    };
    let before = stats.manifests_scanned;
    for name in names.iter() {
        let outcome: Result<Option<Vec<(u32, PackId)>>> = async {
            let Some(read) = heads.read(&name).await.map_err(|e| anyhow::anyhow!("failed to read head {name}: {e}"))? else { return Ok(None) };
            let vm = VolumeManifest::deserialize(&read.body.manifest).map_err(|e| anyhow::anyhow!("failed to parse the manifest of head {name}: {e}"))?;
            Ok(Some(vm.chunk_packs()))
        }
        .await;
        match outcome {
            Ok(Some(ids)) => {
                for id in ids {
                    if let Some(listed) = packs.get_mut(&id) {
                        listed.in_manifest = true;
                    }
                }
                stats.manifests_scanned += 1;
            }
            Ok(None) => {}
            Err(e) => {
                warn!("{}", e);
                stats.manifest_errors += 1;
                return false;
            }
        }
    }
    if stats.manifests_scanned == before {
        stats.empty_head_listings += 1;
    }
    true
}

/// Scan every snapshot manifest 16-wide, one at a time held; mark the listed packs each names. `false`: one could not be read.
async fn scan_snapshots(
    content_store: &ContentStore,
    packs: &mut HashMap<(u32, PackId), ListedPack>,
    stats: &mut GcStats,
) -> bool {
    let snap_prefix = ObjectPath::from(format!("{}/s/", content_store.base_path()));
    let store = std::sync::Arc::clone(content_store.object_store());
    let mut results = content_store
        .object_store()
        .list(Some(&snap_prefix))
        .map(move |result| {
            let store = std::sync::Arc::clone(&store);
            async move {
                let path = result.map_err(|e| anyhow::anyhow!("failed to list snapshots: {}", e))?.location;
                // `s/` also holds tombs (`{inc}.purged`, `{seq}.tomb`): a marker, not a manifest. Any other name may be a root this build cannot read.
                match path.filename() {
                    Some(f) if f.parse::<u64>().is_ok() => {}
                    Some(f) if f.ends_with(".purged") || f.ends_with(".tomb") => return Ok(None),
                    _ => anyhow::bail!("{path} is under s/ and is no snapshot or tomb this build knows"),
                }
                let response = match store.get(&path).await {
                    Ok(r) => r,
                    // Deleted between the listing and the read.
                    Err(object_store::Error::NotFound { .. }) => return Ok(None),
                    Err(e) => return Err(anyhow::anyhow!("failed to fetch snapshot manifest {}: {}", path, e)),
                };
                let data = response
                    .bytes()
                    .await
                    .map_err(|e| anyhow::anyhow!("failed to read snapshot manifest {} bytes: {}", path, e))?;
                let vm = VolumeManifest::deserialize_stored(&data).map_err(|e| anyhow::anyhow!("corrupt snapshot manifest {}: {}", path, e))?;
                Ok(Some(vm.chunk_packs()))
            }
        })
        .buffer_unordered(16);
    while let Some(result) = results.next().await {
        match result {
            Ok(Some(pack_ids)) => {
                for id in pack_ids {
                    if let Some(listed) = packs.get_mut(&id) {
                        listed.in_snapshot = true;
                    }
                }
                stats.snapshots_checked += 1;
            }
            Ok(None) => {}
            Err(e) => {
                warn!("{}", e);
                return false;
            }
        }
    }
    true
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Parse a human-friendly duration string like "24h", "1h", "30m", "7d".
fn parse_duration(s: &str) -> Result<Duration> {
    let s = s.trim();
    if let Some(hours) = s.strip_suffix('h') {
        Ok(Duration::from_secs(hours.parse::<u64>()? * 3600))
    } else if let Some(minutes) = s.strip_suffix('m') {
        Ok(Duration::from_secs(minutes.parse::<u64>()? * 60))
    } else if let Some(days) = s.strip_suffix('d') {
        Ok(Duration::from_secs(days.parse::<u64>()? * 86400))
    } else if let Some(secs) = s.strip_suffix('s') {
        Ok(Duration::from_secs(secs.parse::<u64>()?))
    } else {
        anyhow::bail!(
            "invalid duration '{}': use suffix h/m/s/d (e.g. '24h')",
            s
        )
    }
}

// ---------------------------------------------------------------------------
// Public API for testing
// ---------------------------------------------------------------------------

/// The root scan of the heads alone: whether it completed, and how many heads it read.
#[cfg(test)]
pub(crate) async fn scan_heads_for_test(content_store: &ContentStore) -> (bool, usize) {
    let mut packs = HashMap::new();
    let mut stats = GcStats::default();
    let complete = scan_heads(content_store, &mut packs, &mut stats, None).await;
    (complete, stats.manifests_scanned)
}

#[cfg(any(test, feature = "test-utils"))]
#[allow(dead_code)]
/// Run GC reconciliation on a single content store prefix.
/// Exposed for integration testing.
pub async fn reconcile_prefix_for_test(
    content_store: &ContentStore,
    state: &mut GcState,
    grace_period: Duration,
    max_deletes: usize,
    dry_run: bool,
) -> Result<GcTestReport> {
    // The total-wipe guard refuses a pool that holds packs or snapshots and whose register lists no head: a test that arranges roots as
    // `manifests/` objects (bases, scratches) gets one empty-manifest head, so the guard is not what it exercises (`reconcile_prefix_bare_for_test` is).
    let holds_data = {
        let base = content_store.base_path();
        let mut any = false;
        for dir in ["chunks", "snapshots"] {
            let prefix = ObjectPath::from(format!("{base}/{dir}"));
            any |= content_store.object_store().list(Some(&prefix)).next().await.is_some();
        }
        any
    };
    if let (true, Ok(heads)) = (holds_data, content_store.heads()) {
        if heads.names().await.map(|n| n.is_empty()).unwrap_or(false) {
            let empty = VolumeManifest::new(1024 * 1024 * 1024, 131072).serialize().unwrap();
            heads
                .create_unheld("anchor-head", crate::block::fence::compose_token(1, 0), crate::head::HeadLife::Live, bytes::Bytes::from_static(b"{}"), empty.into())
                .await
                .unwrap();
        }
    }
    reconcile_prefix_bare_for_test(content_store, state, grace_period, max_deletes, dry_run, false).await
}

#[cfg(any(test, feature = "test-utils"))]
#[allow(dead_code)]
/// `reconcile_prefix_for_test` with the register as it stands (the total-wipe guard sees what production sees).
pub async fn reconcile_prefix_bare_for_test(
    content_store: &ContentStore,
    state: &mut GcState,
    grace_period: Duration,
    max_deletes: usize,
    dry_run: bool,
    pool_drained: bool,
) -> Result<GcTestReport> {
    let budget = AtomicUsize::new(max_deletes);
    let collector = pass::Collector::new("test-collector", Vec::new())?;
    let (delta, stats) = reconcile_prefix(
        content_store,
        state,
        grace_period,
        &budget,
        dry_run,
        pool_drained,
        &collector,
        &CancellationToken::new(),
        None,
        None,
    )
    .await?;
    state.apply_delta(delta);
    Ok(GcTestReport { stats })
}

#[cfg(any(test, feature = "test-utils"))]
#[allow(dead_code)]
/// Create a new empty GC state for testing.
pub fn new_gc_state_for_test() -> GcState {
    GcState::default()
}

#[cfg(any(test, feature = "test-utils"))]
#[allow(dead_code)]
/// Inject a dead pack into GC state with a specific timestamp for testing.
pub fn inject_dead_pack_for_test(
    state: &mut GcState,
    chunk_idx: u32,
    pack_id: PackId,
    timestamp: DateTime<Utc>,
) {
    let key = pack_key(chunk_idx, pack_id);
    state.dead_packs.insert(key, timestamp.to_rfc3339());
}

#[cfg(any(test, feature = "test-utils"))]
#[allow(dead_code)]
/// Test report from reconciliation.
pub struct GcTestReport {
    stats: GcStats,
}

#[cfg(any(test, feature = "test-utils"))]
#[allow(dead_code)]
impl GcTestReport {
    pub fn total_wipe_refused(&self) -> usize {
        self.stats.total_wipe_refused
    }
    /// Passes of the `p/` collector that had no verdict.
    pub fn pass_no_verdict(&self) -> usize {
        self.stats.pass_no_verdict
    }
    pub fn pass_packs_deleted(&self) -> usize {
        self.stats.pass_packs_deleted
    }
    pub fn manifests_scanned(&self) -> usize {
        self.stats.manifests_scanned
    }
    pub fn manifest_errors(&self) -> usize {
        self.stats.manifest_errors
    }
    pub fn live_packs(&self) -> usize {
        self.stats.live_packs
    }
    pub fn known_packs(&self) -> usize {
        self.stats.known_packs
    }
    /// Packs kept because their marker listing errored.
    pub fn markers_unreadable(&self) -> usize {
        self.stats.markers_unreadable
    }
    pub fn leases_taken(&self) -> usize {
        self.stats.leases_taken
    }
    pub fn leases_reaped(&self) -> usize {
        self.stats.leases_reaped
    }
    pub fn leases_waiting(&self) -> usize {
        self.stats.leases_waiting
    }
    pub fn claims_expired(&self) -> usize {
        self.stats.claims_expired
    }
    pub fn chunks_record_not_begun(&self) -> usize {
        self.stats.chunks_record_not_begun
    }

    pub fn chunks_record_lost(&self) -> usize {
        self.stats.chunks_record_lost
    }

    pub fn chunks_record_undeleted(&self) -> usize {
        self.stats.chunks_record_undeleted
    }
    pub fn leases_unreaped(&self) -> usize {
        self.stats.leases_unreaped
    }
    /// Markers kept because their volume's definition could not be read (not a 404).
    pub fn markers_held_unpublished(&self) -> usize {
        self.stats.markers_held_unpublished
    }

    pub fn markers_unknown_holder(&self) -> usize {
        self.stats.markers_unknown_holder
    }


    pub fn dead_found(&self) -> usize {
        self.stats.dead_found
    }
    /// Own claims that could not be written (the pack is kept).
    pub fn claims_failed(&self) -> usize {
        self.stats.claims_failed
    }
    /// Own claims that could not be removed (they stay for good).
    pub fn claims_undeleted(&self) -> usize {
        self.stats.claims_undeleted
    }
    /// Packs whose DELETE was not sent because the circuit breaker was open.
    pub fn deletes_not_sent(&self) -> usize {
        self.stats.deletes_not_sent
    }
    /// Own claims kept because their pack's DELETE was not confirmed.
    pub fn claims_kept(&self) -> usize {
        self.stats.claims_kept
    }

    pub fn stale_claims_removed(&self) -> usize {
        self.stats.stale_claims_removed
    }
    /// Packs decided `Delete` whose bulk DELETE the store did not confirm (they stay for the next pass).
    pub fn pack_deletes_failed(&self) -> usize {
        self.stats.pack_deletes_failed
    }
    /// Claims refused because one already stood under the pass's token.
    pub fn token_collisions(&self) -> usize {
        self.stats.token_collisions
    }
    pub fn eligible_for_deletion(&self) -> usize {
        self.stats.eligible_for_deletion
    }
    pub fn packs_deleted(&self) -> usize {
        self.stats.packs_deleted
    }
    pub fn deleted_count(&self) -> usize {
        self.stats.packs_deleted
    }
    pub fn oci_blobs_deleted(&self) -> usize {
        self.stats.oci_blobs_deleted
    }
    pub fn live_oci_blobs(&self) -> usize {
        self.stats.live_oci_blobs
    }
}

#[cfg(test)]
mod scan_tests;
#[cfg(test)]
mod pass_tests;
#[cfg(test)]
mod state_tests;

/// The collector the tests that call `gc_orchestrate` run as.
#[cfg(test)]
fn test_collector() -> pass::Collector {
    pass::Collector::new("test-collector", Vec::new()).unwrap()
}
#[cfg(test)]
#[path = "gc_cost_test.rs"]
mod gc_cost;

#[cfg(test)]
mod tests {
    /// The state a run stored at `key`; empty when there is no object.
    async fn stored_state(s3: &Arc<dyn object_store::ObjectStore>, key: &ObjectPath) -> GcState {
        match s3.get(key).await {
            Ok(r) => serde_json::from_slice(&r.bytes().await.unwrap()).unwrap(),
            Err(object_store::Error::NotFound { .. }) => GcState::default(),
            Err(e) => panic!("{e}"),
        }
    }

    use crate::block::pack_ref::PackRef;
    /// The sweep's delete spares an entry written again since it was read (a recreated volume's cut reaching the same sequence), and
    /// removes one that is unchanged (the in-memory stand-in for the conditional DELETE).
    #[tokio::test]
    async fn the_index_sweep_never_deletes_an_entry_written_since_it_was_read() {
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let key = ObjectPath::from("db/index/snapshots/vol@1.json");
        store.put(&key, bytes::Bytes::from_static(b"old").into()).await.unwrap();
        let read = store.get(&key).await.unwrap().meta.e_tag.clone().unwrap();
        store.put(&key, bytes::Bytes::from_static(b"fresh").into()).await.unwrap();
        assert!(!head_then_delete(&store, &key, &read).await.unwrap(), "a replaced entry is left");
        assert!(store.get(&key).await.is_ok(), "the fresh entry survives");
        let now = store.head(&key).await.unwrap().e_tag.unwrap();
        assert!(head_then_delete(&store, &key, &now).await.unwrap());
        assert!(matches!(store.get(&key).await, Err(object_store::Error::NotFound { .. })), "an unchanged orphan is deleted");
    }

    use super::*;
    use std::sync::Arc;

    use object_store::memory::InMemory;

    use crate::block::content_store::ContentStore;
    use crate::block::pack::PackId;
    use crate::block::volume_manifest::VolumeManifest;

    #[test]
    fn test_parse_duration_hours() {
        assert_eq!(parse_duration("24h").unwrap(), Duration::from_secs(86400));
        assert_eq!(parse_duration("1h").unwrap(), Duration::from_secs(3600));
    }

    #[test]
    fn test_parse_duration_minutes() {
        assert_eq!(parse_duration("30m").unwrap(), Duration::from_secs(1800));
    }

    #[test]
    fn test_parse_duration_days() {
        assert_eq!(parse_duration("7d").unwrap(), Duration::from_secs(604800));
    }

    #[test]
    fn test_parse_duration_seconds() {
        assert_eq!(parse_duration("60s").unwrap(), Duration::from_secs(60));
    }

    #[test]
    fn test_parse_duration_invalid() {
        assert!(parse_duration("24").is_err());
        assert!(parse_duration("abc").is_err());
    }

    fn stats_with(done: usize, no_verdict: usize, pending: usize, bytes: u64) -> GcStats {
        GcStats { passes_done: done, pass_no_verdict: no_verdict, pass_pending_unnamed: pending, pass_pending_unnamed_bytes: bytes, ..GcStats::default() }
    }

    /// Row 2.8: `--metrics-file` writes the gauges as a Prometheus textfile, atomically (no temp file is left, the old file is replaced whole), and with no
    /// verdict to report it removes the file rather than leave a stale number. red under `mut_gauge_reported_without_a_verdict` (the no-verdict run writes).
    #[test]
    fn a_run_without_a_verdict_reports_no_pending_gauge() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("glidefs_gc.prom");
        write_metrics_file(&path, gauge_of(&stats_with(2, 0, 3, 4096)), (0, 0)).unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.contains("# TYPE glidefs_gc_pending_unnamed_packs gauge\nglidefs_gc_pending_unnamed_packs 3\n"), "{text}");
        assert!(text.contains("# TYPE glidefs_gc_pending_unnamed_pack_bytes gauge\nglidefs_gc_pending_unnamed_pack_bytes 4096\n"), "{text}");
        assert!(!text.contains('{'), "no label: the spec names no {{state}} values");
        let left: Vec<_> = std::fs::read_dir(dir.path()).unwrap().map(|e| e.unwrap().file_name().to_string_lossy().into_owned()).collect();
        assert_eq!(left, ["glidefs_gc.prom"], "the temp file was renamed over the target, none is left");
        // A pool without a verdict: no number, so the old one is removed.
        write_metrics_file(&path, gauge_of(&stats_with(1, 1, 9, 9)), (0, 0)).unwrap();
        assert!(!path.exists(), "a stale number is never left standing");
        write_metrics_file(&path, gauge_of(&stats_with(1, 1, 9, 9)), (0, 0)).unwrap();
    }

    /// A metrics file that cannot be written fails the run (a metric that silently stops updating is worse).
    #[test]
    fn an_unwritable_metrics_file_fails_the_run() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("missing-dir").join("glidefs_gc.prom");
        assert!(write_metrics_file(&path, gauge_of(&stats_with(1, 0, 0, 0)), (0, 0)).is_err());
    }

    #[test]
    fn test_gc_state_eligibility() {
        let mut state = GcState::default();
        let chunk_idx = 0u32;
        let pack_id: PackId = 0x1234567890ABCDEF;

        // Not in state -> not eligible
        assert!(!state.is_pack_eligible(chunk_idx, pack_id, Duration::from_secs(3600)));

        // Mark dead with a timestamp in the past
        let old_ts = Utc::now() - chrono::Duration::hours(25);
        state
            .dead_packs
            .insert(pack_key(chunk_idx, pack_id), old_ts.to_rfc3339());

        // Should be eligible (dead > 24h)
        assert!(state.is_pack_eligible(chunk_idx, pack_id, Duration::from_secs(86400)));

        // Should NOT be eligible with longer grace period
        assert!(!state.is_pack_eligible(chunk_idx, pack_id, Duration::from_secs(100 * 3600)));
    }

    #[test]
    fn test_gc_state_mark_alive_removes() {
        let mut state = GcState::default();
        let chunk_idx = 0u32;
        let pack_id: PackId = 0xCAFEBABE;
        state.mark_dead_pack(chunk_idx, pack_id);
        assert!(
            state
                .dead_packs
                .contains_key(&pack_key(chunk_idx, pack_id))
        );

        state.mark_alive_pack(chunk_idx, pack_id);
        assert!(
            !state
                .dead_packs
                .contains_key(&pack_key(chunk_idx, pack_id))
        );
    }

    #[test]
    fn test_pack_key_format() {
        assert_eq!(pack_key(0, 0xDEADBEEF01234567), "0000/deadbeef01234567");
        assert_eq!(pack_key(42, 0x0000000000000001), "0042/0000000000000001");
    }

    #[tokio::test]
    async fn test_gc_reconciliation_deletes_orphaned_packs() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let content_store = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");

        // Create 3 packs: pack_a (live), pack_b (dead), pack_c (dead)
        let pack_a: PackId = 0xAAAAAAAAAAAAAAAA;
        let pack_b: PackId = 0xBBBBBBBBBBBBBBBB;
        let pack_c: PackId = 0xCCCCCCCCCCCCCCCC;

        let chunk_idx = 0u32;

        // Upload chunk packs to S3
        content_store
            .put_chunk_pack(chunk_idx, pack_a, vec![0u8; 100])
            .await
            .unwrap();
        content_store
            .put_chunk_pack(chunk_idx, pack_b, vec![0u8; 100])
            .await
            .unwrap();
        content_store
            .put_chunk_pack(chunk_idx, pack_c, vec![0u8; 100])
            .await
            .unwrap();

        // Create a VolumeManifest referencing only pack_a
        let mut vm = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        vm.append_pack(chunk_idx, PackRef::Chunk(pack_a), None);
        content_store
            .put_manifest("vm1", vm.serialize().unwrap(), None)
            .await
            .unwrap();

        // Run GC with 1h grace period
        let mut state = new_gc_state_for_test();
        // Pre-inject dead packs with old timestamp so they're eligible
        let old_ts = Utc::now() - chrono::Duration::hours(25);
        inject_dead_pack_for_test(&mut state, chunk_idx, pack_b, old_ts);
        inject_dead_pack_for_test(&mut state, chunk_idx, pack_c, old_ts);

        let report = reconcile_prefix_for_test(
            &content_store,
            &mut state,
            Duration::from_secs(3600), // 1h grace
            100,
            false, // not dry run
        )
        .await
        .unwrap();

        assert_eq!(report.manifests_scanned(), 2, "the manifest and the anchor head");
        assert_eq!(report.live_packs(), 1, "only pack_a is live");
        assert_eq!(report.known_packs(), 3, "all 3 chunk packs known");
        assert_eq!(report.dead_found(), 2, "pack_b and pack_c are dead");
        assert_eq!(report.eligible_for_deletion(), 2, "both past grace period");
        assert_eq!(report.packs_deleted(), 2, "both should be deleted");

        // Verify dead packs were removed from GC state
        assert!(!state
            .dead_packs
            .contains_key(&pack_key(chunk_idx, pack_b)));
        assert!(!state
            .dead_packs
            .contains_key(&pack_key(chunk_idx, pack_c)));
    }

    /// An empty head register over a pool that holds packs (a mis-scoped `[metastore]`, a pool written before the register moved) is refused: no
    /// verdict, nothing marked or deleted, the refusal counted (and `run_gc` exits non-zero on it). The guard is `gc_pass::total_wipe`. Red under
    /// `mut_gc_total_wipe_unguarded` (the guard is dropped and the packs, past their grace, are deleted).
    #[tokio::test]
    async fn test_gc_refuses_a_pool_with_packs_and_an_empty_head_register() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let written = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");
        let (live, dead): (PackId, PackId) = (0xAAAAAAAAAAAAAAAA, 0xBBBBBBBBBBBBBBBB);
        for pid in [live, dead] {
            written.put_chunk_pack(0, pid, vec![0u8; 100]).await.unwrap();
        }
        let mut vm = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        vm.append_pack(0, PackRef::Chunk(live), None);
        let made = written
            .heads()
            .unwrap()
            .create_unheld("vm1", crate::block::fence::compose_token(1, 0), crate::head::HeadLife::Live, bytes::Bytes::from_static(b"{}"), vm.serialize().unwrap().into())
            .await
            .unwrap();
        assert!(matches!(made, crate::head::Created::Created(..)));

        // The collector's register is a different (empty) one: it reads no head for this pool.
        let other: Arc<dyn crate::metastore::MetaStore> = Arc::new(crate::metastore::objects::ObjectMetaStore::new(
            Arc::clone(&s3),
            Arc::new(crate::metastore::StoreCondDelete(Arc::clone(&s3))),
            ObjectPath::from("elsewhere"),
        ));
        let blind = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1").with_metastore(Some(other));

        let mut state = new_gc_state_for_test();
        let old_ts = Utc::now() - chrono::Duration::hours(25);
        inject_dead_pack_for_test(&mut state, 0, live, old_ts);
        inject_dead_pack_for_test(&mut state, 0, dead, old_ts);
        let report = reconcile_prefix_bare_for_test(&blind, &mut state, Duration::from_secs(3600), 100, false, false).await.unwrap();
        assert_eq!(report.total_wipe_refused(), 1, "the pool is refused");
        assert_eq!(report.packs_deleted(), 0, "nothing is deleted");
        assert!(blind.heads().unwrap().retire_absent("retired", crate::head::Retire(7)).await.unwrap());
        let report = reconcile_prefix_bare_for_test(&blind, &mut state, Duration::from_secs(3600), 100, false, false).await.unwrap();
        assert_eq!(report.total_wipe_refused(), 1, "a marker cannot release the guard");
        assert_eq!(report.packs_deleted(), 0);
        for pid in [live, dead] {
            let key = ObjectPath::from(format!("test/exports/vm1/chunks/{:04}/{:016x}.pack", 0, pid));
            assert!(s3.head(&key).await.is_ok(), "pack {pid:x} is still stored");
        }

        // The register that holds the head still collects: the guard refuses only the empty one.
        let report = reconcile_prefix_bare_for_test(&written, &mut state, Duration::from_secs(3600), 100, false, false).await.unwrap();
        assert_eq!((report.total_wipe_refused(), report.packs_deleted()), (0, 1), "the dead pack goes under the real register");
    }

    /// The refusal stops every phase for the pool, and the layer and index sweeps of the run: with an empty register over a pool that holds a pack,
    /// an unnamed oci blob, an orphan layer and an index entry, a run deletes none of them (red under `mut_gc_total_wipe_unguarded`). `--pool-drained`
    /// for that pool (its register still empty) is the exit: the same run then reclaims the pack and the blob. A drained pool that has a head is
    /// not drained (the listing decides): see the next test.
    #[tokio::test]
    async fn test_gc_refusal_stops_every_phase_and_pool_drained_releases_it() {
        use crate::oci::blob_pool::blob_key;
        use crate::oci::layer_store::{ensure_layer_stored, put_image_descriptor, ImageDescriptor};
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let pool = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");
        pool.put_chunk_pack(0, 0xAAAAAAAAAAAAAAAA, vec![0u8; 100]).await.unwrap();
        let oci = "test/exports/vm1/oci";
        s3.put(&ObjectPath::from(blob_key(oci, "orphan")), vec![1u8].into()).await.unwrap();
        s3.put(&ObjectPath::from(blob_key(oci, "cfg")), vec![1u8].into()).await.unwrap();
        s3.put(&ObjectPath::from(format!("{oci}/manifests/latest")), br#"{"schemaVersion":2,"config":{"digest":"sha256:cfg","size":1},"layers":[]}"#.to_vec().into())
            .await
            .unwrap();
        let orphan = format!("sha256:{}", "cc".repeat(32));
        let mut b = tar::Builder::new(Vec::new());
        let mut h = tar::Header::new_gnu();
        h.set_path("f").unwrap();
        h.set_size(4);
        h.set_mode(0o644);
        h.set_entry_type(tar::EntryType::Regular);
        h.set_cksum();
        b.append(&h, &b"abcd"[..]).unwrap();
        ensure_layer_stored(&s3, "test", &orphan, std::io::Cursor::new(b.into_inner().unwrap()), crate::block::content_store::test_cond_delete(&s3)).await.unwrap();
        put_image_descriptor(&s3, "test", "img", &ImageDescriptor { image_ref: "i".into(), config_digest: "sha256:c".into(), layers: vec![], layer_sizes: vec![] })
            .await
            .unwrap();
        s3.put(&ObjectPath::from("test/index/snapshots/vm9@1.json"), vec![1u8].into()).await.unwrap();
        let before = all_keys(&s3).await;

        let empty: Arc<dyn crate::metastore::MetaStore> = Arc::new(crate::metastore::objects::ObjectMetaStore::new(
            Arc::clone(&s3),
            Arc::new(crate::metastore::StoreCondDelete(Arc::clone(&s3))),
            ObjectPath::from("register"),
        ));
        let stats = gc_orchestrate(&s3, "test", Duration::ZERO, 100, false, None, Some(&empty), &[], &crate::block::content_store::test_cond_delete(&s3), &test_collector(), &CancellationToken::new()).await.unwrap();
        assert_eq!(stats.total_wipe_refused, 1);
        assert_eq!(
            (stats.packs_deleted, stats.oci_blobs_deleted, stats.layers_deleted, stats.index_entries_checked, stats.creating_heads_reaped),
            (0, 0, 0, 0, 0),
            "no phase deleted or swept anything"
        );
        assert_eq!(all_keys(&s3).await, before, "the store is untouched");

        // A pool named drained, whose register is empty: released.
        let stats = gc_orchestrate(&s3, "test", Duration::ZERO, 100, false, None, Some(&empty), &["vm1".to_string()], &crate::block::content_store::test_cond_delete(&s3), &test_collector(), &CancellationToken::new()).await.unwrap();
        assert_eq!(stats.total_wipe_refused, 0);
        assert_eq!((stats.packs_deleted, stats.oci_blobs_deleted), (1, 1), "the drained pool's pack and unnamed blob are reclaimed");
    }

    /// A register that cannot be listed fails the run before any pool is visited: no phase of any pool, no layer or index sweep.
    #[tokio::test]
    async fn test_gc_refuses_a_pool_whose_register_cannot_be_listed() {
        struct Down;
        #[async_trait::async_trait]
        impl crate::metastore::MetaStore for Down {
            async fn create(&self, _: &str, _: bytes::Bytes) -> crate::metastore::Result<crate::metastore::Created> {
                Err(crate::metastore::Failure::Ambiguous("down".into()))
            }
            async fn put_if(&self, _: &str, _: &str, _: bytes::Bytes) -> crate::metastore::Result<crate::metastore::Cas> {
                Err(crate::metastore::Failure::Ambiguous("down".into()))
            }
            async fn delete_if(&self, _: &str, _: &str) -> crate::metastore::Result<bool> {
                Err(crate::metastore::Failure::Ambiguous("down".into()))
            }
            async fn get(&self, _: &str) -> crate::metastore::Result<Option<crate::metastore::Versioned>> {
                Err(crate::metastore::Failure::Ambiguous("down".into()))
            }
            async fn list(&self, _: &str) -> crate::metastore::Result<Vec<String>> {
                Err(crate::metastore::Failure::Ambiguous("down".into()))
            }
            fn backend(&self) -> &'static str {
                "down"
            }
            fn max_value_bytes(&self) -> usize {
                1024
            }
        }
        use crate::oci::layer_store::{ensure_layer_stored, put_image_descriptor, ImageDescriptor};
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1").put_chunk_pack(0, 0xAAAAAAAAAAAAAAAA, vec![0u8; 100]).await.unwrap();
        let orphan = format!("sha256:{}", "cc".repeat(32));
        let mut b = tar::Builder::new(Vec::new());
        let mut h = tar::Header::new_gnu();
        h.set_path("f").unwrap();
        h.set_size(4);
        h.set_mode(0o644);
        h.set_entry_type(tar::EntryType::Regular);
        h.set_cksum();
        b.append(&h, &b"abcd"[..]).unwrap();
        ensure_layer_stored(&s3, "test", &orphan, std::io::Cursor::new(b.into_inner().unwrap()), crate::block::content_store::test_cond_delete(&s3)).await.unwrap();
        put_image_descriptor(&s3, "test", "img", &ImageDescriptor { image_ref: "i".into(), config_digest: "sha256:c".into(), layers: vec![], layer_sizes: vec![] })
            .await
            .unwrap();
        s3.put(&ObjectPath::from("test/index/snapshots/vm9@1.json"), vec![1u8].into()).await.unwrap();
        let down: Arc<dyn crate::metastore::MetaStore> = Arc::new(Down);
        let objects = || async { s3.list(None).map(|m| m.unwrap().location).collect::<Vec<_>>().await };
        let before = objects().await;
        let err = gc_orchestrate(&s3, "test", Duration::ZERO, 100, false, None, Some(&down), &[], &crate::block::content_store::test_cond_delete(&s3), &test_collector(), &CancellationToken::new()).await.expect_err("the run fails");
        assert!(format!("{err:#}").contains("the heads could not be listed"), "{err:#}");
        assert_eq!(objects().await, before, "nothing was written or deleted");
    }

    /// `PoolDrained` is accepted only while the register listing is empty: a pool that has a head is judged by its roots whatever is named
    /// drained (the pack the head names stays).
    #[tokio::test]
    async fn test_gc_pool_drained_is_ignored_while_the_register_lists_a_head() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let cs = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");
        let live: PackId = 0xAAAAAAAAAAAAAAAA;
        cs.put_chunk_pack(0, live, vec![0u8; 100]).await.unwrap();
        let mut vm = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        vm.append_pack(0, PackRef::Chunk(live), None);
        cs.heads()
            .unwrap()
            .create_unheld("vm1", crate::block::fence::compose_token(1, 0), crate::head::HeadLife::Live, bytes::Bytes::from_static(b"{}"), vm.serialize().unwrap().into())
            .await
            .unwrap();
        let stats = gc_orchestrate(&s3, "test", Duration::ZERO, 100, false, None, None, &["vm1".to_string()], &crate::block::content_store::test_cond_delete(&s3), &test_collector(), &CancellationToken::new()).await.unwrap();
        assert_eq!((stats.total_wipe_refused, stats.packs_deleted, stats.live_packs), (0, 0, 1));
    }

    /// A disk forked from a snapshot disk keeps every pack it names after the snapshot disk is deleted and the collector runs
    /// (`pack_liveness::thm_a_snapshot_child_disk_does_not_depend_on_its_snapshot_disk`; `mut_gc_ignores_manifests` and
    /// `mut_gc_reclaims_named` turn its proof red). The child's manifest is a copy of the snapshot disk's, put in the store at the fork.
    #[tokio::test]
    async fn a_snapshot_child_disk_keeps_its_packs_after_the_snapshot_disk_is_deleted() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let content_store = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/pool");
        let chunk_idx = 0u32;
        let (shared, parent_only): (PackId, PackId) = (0x1111_1111_1111_1111, 0x2222_2222_2222_2222);
        for pack in [shared, parent_only] {
            content_store.put_chunk_pack(chunk_idx, pack, vec![0u8; 100]).await.unwrap();
        }
        let mut parent = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        parent.append_pack(chunk_idx, PackRef::Chunk(shared), None);
        parent.append_pack(chunk_idx, PackRef::Chunk(parent_only), None);
        content_store.put_manifest("snapshot-disk", parent.serialize().unwrap(), None).await.unwrap();
        // The fork: the child's manifest is the snapshot disk's, then the child names only what it keeps.
        let mut child = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        child.append_pack(chunk_idx, PackRef::Chunk(shared), None);
        content_store.put_manifest("child", child.serialize().unwrap(), None).await.unwrap();

        // The snapshot disk is deleted (a purge removes its manifest, never a pack), then the collector runs with no grace.
        content_store.delete_manifest("test", "snapshot-disk").await.unwrap();
        let mut state = new_gc_state_for_test();
        let report = reconcile_prefix_for_test(&content_store, &mut state, Duration::ZERO, 100, false).await.unwrap();

        assert_eq!(report.packs_deleted(), 1, "only the pack no manifest names is reclaimed");
        assert!(content_store.head_chunk_pack(chunk_idx, PackRef::Chunk(shared)).await.unwrap(), "the child's pack is still readable");
        assert!(!content_store.head_chunk_pack(chunk_idx, PackRef::Chunk(parent_only)).await.unwrap());
    }

    /// A clone of a snapshot keeps every pack the snapshot named after its source is deleted: the source's manifest and snapshots go (a purge
    /// removes no pack) and the collector runs with no grace, twice (`snapshot_objects::thm_a_clone_holds_the_snapshots_files_after_its_source_is_gone`;
    /// `mut_gc_reclaims_named` and `mut_gc_ignores_manifests` turn the proof of the verdict it calls red). The clone's manifest is the snapshot's
    /// copy, put in the store at the fork; only a pack neither it nor any snapshot names is reclaimed.
    #[tokio::test]
    async fn a_snapshot_clone_keeps_its_packs_after_the_source_and_its_snapshots_are_deleted() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let content_store = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/pool");
        let chunk_idx = 0u32;
        let (captured, later, other_snapshot, nobody): (PackId, PackId, PackId, PackId) =
            (0x1111_1111_1111_1111, 0x2222_2222_2222_2222, 0x3333_3333_3333_3333, 0x4444_4444_4444_4444);
        for pack in [captured, later, other_snapshot, nobody] {
            content_store.put_chunk_pack(chunk_idx, pack, vec![0u8; 100]).await.unwrap();
        }
        // The source's snapshot 1 names `captured`; the source then wrote `later` (live manifest only); snapshot 2 names `other_snapshot`.
        let mut at_cut = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        at_cut.append_pack(chunk_idx, PackRef::Chunk(captured), None);
        content_store.put_snapshot(&crate::block::cut_hold::CutLock::new().lock().await.hold(), "source", 0x7e57u128, 1, at_cut.serialize().unwrap()).await.unwrap();
        let mut at_cut_2 = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        at_cut_2.append_pack(chunk_idx, PackRef::Chunk(other_snapshot), None);
        content_store.put_snapshot(&crate::block::cut_hold::CutLock::new().lock().await.hold(), "source", 0x7e57u128, 2, at_cut_2.serialize().unwrap()).await.unwrap();
        let mut live = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        live.append_pack(chunk_idx, PackRef::Chunk(captured), None);
        live.append_pack(chunk_idx, PackRef::Chunk(later), None);
        content_store.put_manifest("source", live.serialize().unwrap(), None).await.unwrap();
        // The fork of snapshot 1: the child's manifest is the snapshot's.
        content_store.put_manifest("clone", at_cut.serialize().unwrap(), None).await.unwrap();

        // The source is purged: its manifest goes and its owner markers; its snapshot objects stay (D13: the collector is the only deleter),
        // so the packs they name stay too.
        content_store.delete_manifest("test", "source").await.unwrap();
        content_store.delete_all_snapshots("test", &content_store.owner_markers_prefix("source", 0x7e57u128)).await.unwrap();

        let mut state = new_gc_state_for_test();
        for _ in 0..2 {
            reconcile_prefix_for_test(&content_store, &mut state, Duration::ZERO, 100, false).await.unwrap();
            assert!(content_store.head_chunk_pack(chunk_idx, PackRef::Chunk(captured)).await.unwrap(), "the clone's pack is still readable");
        }
        assert!(content_store.head_chunk_pack(chunk_idx, PackRef::Chunk(other_snapshot)).await.unwrap(), "a surviving snapshot still names its pack");
        for gone in [later, nobody] {
            assert!(!content_store.head_chunk_pack(chunk_idx, PackRef::Chunk(gone)).await.unwrap(), "a pack nothing names is reclaimed");
        }
    }

    #[tokio::test]
    async fn test_gc_dry_run_doesnt_delete() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let content_store = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");

        let dead_pack: PackId = 0xDEADDEADDEADDEAD;
        let chunk_idx = 0u32;
        content_store
            .put_chunk_pack(chunk_idx, dead_pack, vec![0u8; 100])
            .await
            .unwrap();

        // Create a VolumeManifest with no packs (empty manifest -> no live packs)
        let vm = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        content_store
            .put_manifest("vm1", vm.serialize().unwrap(), None)
            .await
            .unwrap();

        let mut state = new_gc_state_for_test();
        let old_ts = Utc::now() - chrono::Duration::hours(25);
        inject_dead_pack_for_test(&mut state, chunk_idx, dead_pack, old_ts);

        let report = reconcile_prefix_for_test(
            &content_store,
            &mut state,
            Duration::from_secs(3600),
            100,
            true, // dry run
        )
        .await
        .unwrap();

        assert_eq!(
            report.packs_deleted(),
            1,
            "dry run should report as deleted"
        );

        // But the pack should still exist in S3
        let packs = list_all_packs(&content_store).await.unwrap();
        assert!(
            packs.contains(&(chunk_idx, dead_pack)),
            "pack should still exist after dry run"
        );
    }

    #[tokio::test]
    async fn test_gc_discover_prefixes_delimiter() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());

        // Create objects under two different exports
        let cs1 = ContentStore::new_for_test(Arc::clone(&s3), "db/exports/vm1");
        let cs2 = ContentStore::new_for_test(Arc::clone(&s3), "db/exports/vm2");

        cs1.put_manifest("vm1", b"test".to_vec(), None).await.unwrap();
        cs2.put_manifest("vm2", b"test".to_vec(), None).await.unwrap();

        // Also put a chunk pack under vm1 to ensure mixed content works
        cs1.put_chunk_pack(0, 0x1234567890ABCDEF, vec![0u8; 100])
            .await
            .unwrap();

        let prefixes = discover_s3_prefixes(&*s3, "db").await.unwrap();
        assert_eq!(prefixes.len(), 2);
        assert!(prefixes.contains(&"db/exports/vm1".to_string()));
        assert!(prefixes.contains(&"db/exports/vm2".to_string()));
    }

    #[tokio::test]
    async fn test_gc_discover_prefixes_empty() {
        let s3: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let prefixes = discover_s3_prefixes(&*s3, "db").await.unwrap();
        assert!(prefixes.is_empty());
    }

    #[tokio::test]
    async fn test_gc_grace_period_blocks_new_dead() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let content_store = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");

        let dead_pack: PackId = 0xDEAD000000000001;
        let chunk_idx = 0u32;
        content_store
            .put_chunk_pack(chunk_idx, dead_pack, vec![0u8; 100])
            .await
            .unwrap();

        // Empty manifest -> dead_pack is unreferenced.
        let vm = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        content_store
            .put_manifest("vm1", vm.serialize().unwrap(), None)
            .await
            .unwrap();

        // First run: pack is newly dead, 1h grace period -> not eligible.
        let mut state = new_gc_state_for_test();
        let report = reconcile_prefix_for_test(
            &content_store,
            &mut state,
            Duration::from_secs(3600),
            100,
            false,
        )
        .await
        .unwrap();

        assert_eq!(report.dead_found(), 1);
        assert_eq!(
            report.eligible_for_deletion(),
            0,
            "newly dead, not yet past grace"
        );
        assert_eq!(report.packs_deleted(), 0);

        // The pack should be tracked as dead now.
        assert!(state
            .dead_packs
            .contains_key(&pack_key(chunk_idx, dead_pack)));
    }

    #[tokio::test]
    async fn test_gc_layer_pool_keeps_referenced_reaps_orphans() {
        use crate::oci::layer_store::{
            ensure_layer_stored, layer_base_path, put_image_descriptor, ImageDescriptor,
        };

        fn tiny_tar(marker: u8) -> Vec<u8> {
            let mut b = tar::Builder::new(Vec::new());
            let data = vec![marker; 4096];
            let mut h = tar::Header::new_gnu();
            h.set_path("file").unwrap();
            h.set_size(data.len() as u64);
            h.set_mode(0o644);
            h.set_entry_type(tar::EntryType::Regular);
            h.set_cksum();
            b.append(&h, &data[..]).unwrap();
            b.into_inner().unwrap()
        }
        async fn count(store: &Arc<dyn object_store::ObjectStore>, prefix: &str) -> usize {
            let p = ObjectPath::from(prefix.to_string());
            store
                .list(Some(&p))
                .filter_map(|r| async move { r.ok() })
                .count()
                .await
        }

        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let db = "test";
        let keep = format!("sha256:{}", "aa".repeat(32));
        let orphan = format!("sha256:{}", "bb".repeat(32));

        ensure_layer_stored(&s3, db, &keep, std::io::Cursor::new(tiny_tar(1)), crate::block::content_store::test_cond_delete(&s3))
            .await
            .unwrap();
        ensure_layer_stored(&s3, db, &orphan, std::io::Cursor::new(tiny_tar(2)), crate::block::content_store::test_cond_delete(&s3))
            .await
            .unwrap();

        // An image references only `keep`.
        put_image_descriptor(
            &s3,
            db,
            "img",
            &ImageDescriptor {
                image_ref: "img:latest".into(),
                config_digest: "sha256:cfg".into(),
                layers: vec![crate::oci::layer_store::layer_id(&keep)],
                layer_sizes: vec![4096],
            },
        )
        .await
        .unwrap();

        let budget = AtomicUsize::new(100);
        let mut state = GcState::default();

        // Run 1 (grace 0): orphan is first seen dead → marked, not yet deleted.
        let (delta, stats) =
            reconcile_layers(&s3, db, &state, Duration::ZERO, &budget, false, &CancellationToken::new()).await.unwrap();
        assert_eq!(stats.live_layers, 1, "keep is referenced");
        assert_eq!(stats.dead_layers_found, 1, "orphan unreferenced");
        assert_eq!(stats.layers_deleted, 0, "first sighting is never deleted");
        state.apply_delta(delta);

        // Run 2: orphan now past (zero) grace → deleted; keep survives.
        let (delta, stats) =
            reconcile_layers(&s3, db, &state, Duration::ZERO, &budget, false, &CancellationToken::new()).await.unwrap();
        assert_eq!(stats.layers_deleted, 1);
        state.apply_delta(delta);

        assert!(count(&s3, &layer_base_path(db, &crate::oci::layer_store::layer_id(&keep))).await > 0, "referenced layer kept");
        assert_eq!(count(&s3, &layer_base_path(db, &crate::oci::layer_store::layer_id(&orphan))).await, 0, "orphan reaped");
    }

    /// OCI-11 (`mut_oci11_today`, `mut_oci11_ignores_config`): the `oci/` blobs of an export are reclaimed when no manifest names them (a failed
    /// publish's uploads, a republished tag's old layers once its by-digest manifest is gone) and kept while any does; a publish in flight (its
    /// marker stands) and a scan that cannot read a manifest keep everything.
    #[tokio::test]
    async fn test_gc_reclaims_unnamed_oci_blobs_and_keeps_named_ones() {
        use crate::oci::blob_pool::{blob_claim_key, blob_key, hold_blob, hold_blob_for_publish, release_blobs, Hold, Owner};
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let content_store = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/pfx");
        let oci = "test/exports/pfx/oci";
        let put = |key: String, body: Vec<u8>| {
            let s3 = Arc::clone(&s3);
            async move { s3.put(&ObjectPath::from(key), body.into()).await.unwrap() }
        };
        let manifest = |config: &str, layers: &[&str]| {
            serde_json::to_vec(&serde_json::json!({
                "schemaVersion": 2,
                "config": {"digest": format!("sha256:{config}"), "size": 1},
                "layers": layers.iter().map(|l| serde_json::json!({"digest": format!("sha256:{l}"), "size": 1})).collect::<Vec<_>>(),
            }))
            .unwrap()
        };
        let exists = |hex: &str| {
            let s3 = Arc::clone(&s3);
            let key = blob_key(oci, hex);
            async move { s3.head(&ObjectPath::from(key)).await.is_ok() }
        };
        for hex in ["cfg", "layer", "old-layer", "orphan", "inflight"] {
            put(blob_key(oci, hex), vec![1]).await;
        }
        // The tag names cfg + layer; the by-digest manifest of the previous publish names old-layer and its config (also cfg here).
        put(format!("{oci}/manifests/latest"), manifest("cfg", &["layer"])).await;
        put(format!("{oci}/manifests/sha256/aaaa"), manifest("cfg", &["old-layer"])).await;
        let inflight = hold_blob(&s3, oci, "inflight", "next", crate::oci::blob_pool::fresh_owner(), 1).await.unwrap();

        let mut state = new_gc_state_for_test();
        // A dry run deletes nothing.
        let dry = reconcile_prefix_for_test(&content_store, &mut state, Duration::ZERO, 100, true).await.unwrap();
        assert_eq!(dry.oci_blobs_deleted(), 1, "the dry run reports the orphan");
        assert!(exists("orphan").await);
        // A manifest nobody can read keeps every blob.
        put(format!("{oci}/manifests/broken"), b"not json".to_vec()).await;
        let held = reconcile_prefix_for_test(&content_store, &mut state, Duration::ZERO, 100, false).await.unwrap();
        assert_eq!(held.oci_blobs_deleted(), 0);
        assert!(exists("orphan").await, "an unreadable manifest must keep every blob");
        s3.delete(&ObjectPath::from(format!("{oci}/manifests/broken"))).await.unwrap();
        // The real pass: the orphan goes; named blobs (config included) and the in-flight one stay.
        let report = reconcile_prefix_for_test(&content_store, &mut state, Duration::ZERO, 100, false).await.unwrap();
        assert_eq!(report.oci_blobs_deleted(), 1);
        assert!(!exists("orphan").await, "an unnamed blob must be reclaimed");
        for hex in ["cfg", "layer", "old-layer", "inflight"] {
            assert!(exists(hex).await, "{hex} is named or in flight");
        }
        assert_eq!(report.live_oci_blobs(), 3);
        // The collector's own claim is gone with its delete; none is left to block a writer.
        assert!(s3.head(&ObjectPath::from(blob_claim_key(oci, "orphan", 1))).await.is_err());
        // The publish finishes without a manifest (it failed): its marker goes and the next pass reclaims the blob.
        release_blobs(&s3, oci, &[("inflight".to_string(), inflight)], "next").await;
        reconcile_prefix_for_test(&content_store, &mut state, Duration::ZERO, 100, false).await.unwrap();
        assert!(!exists("inflight").await, "a failed publish's blob must be reclaimed");
        // The republished tag's old by-digest manifest is deleted: its layer is unnamed and goes.
        s3.delete(&ObjectPath::from(format!("{oci}/manifests/sha256/aaaa"))).await.unwrap();
        reconcile_prefix_for_test(&content_store, &mut state, Duration::ZERO, 100, false).await.unwrap();
        assert!(!exists("old-layer").await);
        assert!(exists("cfg").await && exists("layer").await);
        // A claim a collector left on a blob stops a publish from reusing it (the retry stores it afresh).
        put(blob_claim_key(oci, "layer", 7), b"7".to_vec()).await;
        let o2 = crate::oci::blob_pool::fresh_owner();
        assert!(hold_blob(&s3, oci, "layer", "t2", o2, 1).await.is_err());
        // With tries left a claim is a retry, and it leaves no marker behind.
        assert_eq!(hold_blob_for_publish(&s3, oci, "layer", "t2", o2, 0, 3).await.unwrap(), Hold::Retry);
        assert!(!crate::oci::blob_pool::marked_blobs(&s3, oci).await.unwrap().contains("layer"));
        // A publish that crashed leaves its marker; the operator's abandon removes it and the blob is collectable again.
        s3.delete(&ObjectPath::from(blob_claim_key(oci, "layer", 7))).await.unwrap();
        let _ = hold_blob(&s3, oci, "layer", "crashed", crate::oci::blob_pool::fresh_owner(), 1).await.unwrap();
        // The passes above are over: the leases they left are the ones an operator waits out (`an_abandon_refuses_while_a_collector_lease_stands`
        // is the refusal while one stands), so the abandon runs on a pool whose collectors have expired.
        let past = format!("7 {}", now_ms() - gc_liveness::REAP_MARGIN_MS - 1);
        let leases: Vec<ObjectPath> = s3.list(None).filter_map(|m| async move { m.ok().map(|m| m.location).filter(|l| l.as_ref().ends_with(".lease")) }).collect().await;
        for l in leases { s3.put(&l, past.clone().into()).await.unwrap(); }
        assert_eq!(abandon_bless_markers(&s3, "test", "crashed", &crate::block::content_store::test_cond_delete(&s3)).await.unwrap(), (1, 0));
        assert!(crate::oci::blob_pool::marked_blobs(&s3, oci).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_gc_layer_revived_when_image_added() {
        use crate::oci::layer_store::{ensure_layer_stored, put_image_descriptor, ImageDescriptor};

        fn tiny_tar() -> Vec<u8> {
            let mut b = tar::Builder::new(Vec::new());
            let mut h = tar::Header::new_gnu();
            h.set_path("file").unwrap();
            h.set_size(8);
            h.set_mode(0o644);
            h.set_entry_type(tar::EntryType::Regular);
            h.set_cksum();
            b.append(&h, &b"contents"[..]).unwrap();
            b.into_inner().unwrap()
        }

        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let db = "test";
        let digest = format!("sha256:{}", "cc".repeat(32));
        ensure_layer_stored(&s3, db, &digest, std::io::Cursor::new(tiny_tar()), crate::block::content_store::test_cond_delete(&s3))
            .await
            .unwrap();

        let budget = AtomicUsize::new(100);
        let mut state = GcState::default();

        // No image yet → layer marked dead.
        let (delta, _) =
            reconcile_layers(&s3, db, &state, Duration::ZERO, &budget, false, &CancellationToken::new()).await.unwrap();
        state.apply_delta(delta);
        assert!(state.dead_layers.contains_key(digest_hex(&crate::oci::layer_store::layer_id(&digest))));

        // An image now references it → revived (dead mark cleared), never deleted.
        put_image_descriptor(
            &s3,
            db,
            "img",
            &ImageDescriptor {
                image_ref: "img:latest".into(),
                config_digest: "sha256:cfg".into(),
                layers: vec![crate::oci::layer_store::layer_id(&digest)],
                layer_sizes: vec![8],
            },
        )
        .await
        .unwrap();

        let (delta, stats) =
            reconcile_layers(&s3, db, &state, Duration::ZERO, &budget, false, &CancellationToken::new()).await.unwrap();
        state.apply_delta(delta);
        assert_eq!(stats.live_layers, 1);
        assert_eq!(stats.layers_deleted, 0);
        assert!(
            !state.dead_layers.contains_key(digest_hex(&crate::oci::layer_store::layer_id(&digest))),
            "layer must be revived once referenced"
        );
    }

    #[tokio::test]
    async fn test_gc_zero_grace_period_deletes_immediately() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let content_store = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");

        let dead_pack: PackId = 0xDEAD000000000002;
        let chunk_idx = 0u32;
        content_store
            .put_chunk_pack(chunk_idx, dead_pack, vec![0u8; 100])
            .await
            .unwrap();

        let vm = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        content_store
            .put_manifest("vm1", vm.serialize().unwrap(), None)
            .await
            .unwrap();

        let mut state = new_gc_state_for_test();
        let report = reconcile_prefix_for_test(
            &content_store,
            &mut state,
            Duration::from_secs(0), // zero grace
            100,
            false,
        )
        .await
        .unwrap();

        assert_eq!(report.dead_found(), 1);
        assert_eq!(
            report.eligible_for_deletion(),
            1,
            "zero grace: immediately eligible"
        );
        assert_eq!(report.packs_deleted(), 1);
    }

    #[tokio::test]
    async fn test_gc_revives_packs_that_become_live() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let content_store = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");

        let pack_id: PackId = 0xAAAA000000000001;
        let chunk_idx = 0u32;
        content_store
            .put_chunk_pack(chunk_idx, pack_id, vec![0u8; 100])
            .await
            .unwrap();

        // First: manifest does NOT reference pack -> it's dead.
        let vm = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        content_store
            .put_manifest("vm1", vm.serialize().unwrap(), None)
            .await
            .unwrap();

        let mut state = new_gc_state_for_test();
        let _ = reconcile_prefix_for_test(
            &content_store,
            &mut state,
            Duration::from_secs(3600),
            100,
            false,
        )
        .await
        .unwrap();

        assert!(state
            .dead_packs
            .contains_key(&pack_key(chunk_idx, pack_id)));

        // Now update manifest to reference the pack -> it's live again.
        let mut vm2 = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        vm2.append_pack(chunk_idx, PackRef::Chunk(pack_id), None);
        content_store
            .put_manifest("vm1", vm2.serialize().unwrap(), None)
            .await
            .unwrap();

        let _ = reconcile_prefix_for_test(
            &content_store,
            &mut state,
            Duration::from_secs(3600),
            100,
            false,
        )
        .await
        .unwrap();

        // Should be revived (removed from dead_packs).
        assert!(!state
            .dead_packs
            .contains_key(&pack_key(chunk_idx, pack_id)));
    }

    #[tokio::test]
    async fn test_gc_multi_chunk_packs() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let content_store = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");

        // Packs in different chunks.
        let pack_0a: PackId = 0x0A0A0A0A0A0A0A0A;
        let pack_0b: PackId = 0x0B0B0B0B0B0B0B0B;
        let pack_5a: PackId = 0x5A5A5A5A5A5A5A5A;

        content_store
            .put_chunk_pack(0, pack_0a, vec![0u8; 100])
            .await
            .unwrap();
        content_store
            .put_chunk_pack(0, pack_0b, vec![0u8; 100])
            .await
            .unwrap();
        content_store
            .put_chunk_pack(5, pack_5a, vec![0u8; 100])
            .await
            .unwrap();

        // Manifest references pack_0a in chunk 0 and pack_5a in chunk 5.
        let mut vm = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        vm.append_pack(0, PackRef::Chunk(pack_0a), None);
        vm.append_pack(5, PackRef::Chunk(pack_5a), None);
        content_store
            .put_manifest("vm1", vm.serialize().unwrap(), None)
            .await
            .unwrap();

        let mut state = new_gc_state_for_test();
        let old_ts = Utc::now() - chrono::Duration::hours(25);
        inject_dead_pack_for_test(&mut state, 0, pack_0b, old_ts);

        let report = reconcile_prefix_for_test(
            &content_store,
            &mut state,
            Duration::from_secs(3600),
            100,
            false,
        )
        .await
        .unwrap();

        assert_eq!(report.live_packs(), 2, "pack_0a and pack_5a are live");
        assert_eq!(report.known_packs(), 3);
        assert_eq!(report.dead_found(), 1, "only pack_0b is dead");
        assert_eq!(report.packs_deleted(), 1);
    }

    #[tokio::test]
    async fn test_gc_snapshot_packs_are_live() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let content_store = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");

        let pack_main: PackId = 0x1111111111111111;
        let pack_snap: PackId = 0x2222222222222222;
        let chunk_idx = 0u32;

        content_store
            .put_chunk_pack(chunk_idx, pack_main, vec![0u8; 100])
            .await
            .unwrap();
        content_store
            .put_chunk_pack(chunk_idx, pack_snap, vec![0u8; 100])
            .await
            .unwrap();

        // Main manifest references only pack_main.
        let mut vm_main = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        vm_main.append_pack(chunk_idx, PackRef::Chunk(pack_main), None);
        content_store
            .put_manifest("vm1", vm_main.serialize().unwrap(), None)
            .await
            .unwrap();

        // Snapshot references pack_snap (keeping it alive).
        let mut vm_snap = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        vm_snap.append_pack(chunk_idx, PackRef::Chunk(pack_snap), None);
        content_store
            .put_snapshot(&crate::block::cut_hold::CutLock::new().lock().await.hold(), "vm1", 0x7e57u128, 1, vm_snap.serialize().unwrap())
            .await
            .unwrap();

        let mut state = new_gc_state_for_test();
        let report = reconcile_prefix_for_test(
            &content_store,
            &mut state,
            Duration::from_secs(0),
            100,
            false,
        )
        .await
        .unwrap();

        // pack_main is live from manifest, pack_snap is saved by snapshot.
        assert_eq!(report.live_packs(), 1, "only pack_main from live manifest");
        assert_eq!(report.dead_found(), 0, "snapshot removed pack_snap from maybe_dead");
        assert_eq!(report.packs_deleted(), 0);
    }

    #[tokio::test]
    async fn test_gc_max_deletes_cap() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let content_store = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");

        let chunk_idx = 0u32;

        // Create 5 dead packs.
        let dead_packs: Vec<PackId> = (1..=5u64).map(|i| i * 0x1000000000000000).collect();
        for &pack_id in &dead_packs {
            content_store
                .put_chunk_pack(chunk_idx, pack_id, vec![0u8; 100])
                .await
                .unwrap();
        }

        // Empty manifest -> all packs are dead.
        let vm = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        content_store
            .put_manifest("vm1", vm.serialize().unwrap(), None)
            .await
            .unwrap();

        let mut state = new_gc_state_for_test();
        let old_ts = Utc::now() - chrono::Duration::hours(25);
        for &pack_id in &dead_packs {
            inject_dead_pack_for_test(&mut state, chunk_idx, pack_id, old_ts);
        }

        let report = reconcile_prefix_for_test(
            &content_store,
            &mut state,
            Duration::from_secs(3600),
            2, // max_deletes = 2
            false,
        )
        .await
        .unwrap();

        assert_eq!(report.dead_found(), 5);
        assert_eq!(report.eligible_for_deletion(), 5);
        assert_eq!(report.packs_deleted(), 2, "capped at max_deletes");
    }

    #[tokio::test]
    async fn test_list_all_packs_parsing() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let content_store = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");

        // Upload packs in different chunks.
        content_store
            .put_chunk_pack(0, 0xDEADBEEF01234567, vec![0u8; 10])
            .await
            .unwrap();
        content_store
            .put_chunk_pack(42, 0x0000000000000001, vec![0u8; 10])
            .await
            .unwrap();
        content_store
            .put_chunk_pack(0, 0xCAFEBABE89ABCDEF, vec![0u8; 10])
            .await
            .unwrap();

        let packs = list_all_packs(&content_store).await.unwrap();
        assert_eq!(packs.len(), 3);
        assert!(packs.contains(&(0, 0xDEADBEEF01234567)));
        assert!(packs.contains(&(42, 0x0000000000000001)));
        assert!(packs.contains(&(0, 0xCAFEBABE89ABCDEF)));
    }

    // -----------------------------------------------------------------------
    // FaultyGetStore: ObjectStore wrapper that injects GET errors for specific
    // S3 keys. Used to verify GC aborts when snapshot reads fail.
    // -----------------------------------------------------------------------

    use async_trait::async_trait;
    use futures::stream::BoxStream;
    use object_store::{
        GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, PutMultipartOptions,
        PutOptions, PutPayload, PutResult, Result as ObjectStoreResult,
    };
    use std::sync::Mutex;

    #[derive(Debug)]
    struct FaultyGetStore {
        inner: InMemory,
        /// S3 keys where get() should return a non-NotFound error.
        fault_keys: Mutex<HashSet<String>>,
        /// Every key a get() asked for, in order.
        gets: Mutex<Vec<String>>,
        /// delete() of a key containing any of these fails (a connection reset).
        fail_delete: Mutex<Vec<String>>,
        /// delete() of a key containing the string fails this many more times, then works.
        flaky_delete: Mutex<Vec<(String, usize)>>,
        /// The next put() of a key containing the string lands and is then re-sent (the client retried a 5xx): the answer is the re-send's.
        land_resent: Mutex<Vec<String>>,
        /// After the `n`th get() of a key containing the string, the circuit breaker is forced open.
        open_circuit_after_get: Mutex<Option<(String, usize, Arc<crate::circuit_breaker::CircuitBreaker>)>>,
    }

    impl FaultyGetStore {
        fn new() -> Self {
            Self {
                inner: InMemory::new(),
                fault_keys: Mutex::new(HashSet::new()),
                gets: Mutex::new(Vec::new()),
                fail_delete: Mutex::new(Vec::new()),
                flaky_delete: Mutex::new(Vec::new()),
                land_resent: Mutex::new(Vec::new()),
                open_circuit_after_get: Mutex::new(None),
            }
        }

        fn fail_on_get(&self, key: &str) {
            self.fault_keys.lock().unwrap().insert(key.to_string());
        }
    }

    impl std::fmt::Display for FaultyGetStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "FaultyGetStore")
        }
    }

    #[async_trait]
    impl object_store::ObjectStore for FaultyGetStore {
        async fn put_opts(
            &self,
            location: &ObjectPath,
            payload: PutPayload,
            opts: PutOptions,
        ) -> ObjectStoreResult<PutResult> {
            let resent = {
                let mut v = self.land_resent.lock().unwrap();
                v.iter().position(|f| location.as_ref().contains(f.as_str())).map(|i| v.remove(i)).is_some()
            };
            if resent {
                self.inner.put_opts(location, payload.clone(), opts.clone()).await?;
            }
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &ObjectPath,
            opts: PutMultipartOptions,
        ) -> ObjectStoreResult<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &ObjectPath,
            options: GetOptions,
        ) -> ObjectStoreResult<GetResult> {
            self.gets.lock().unwrap().push(location.to_string());
            if self
                .fault_keys
                .lock()
                .unwrap()
                .contains(&location.to_string())
            {
                return Err(object_store::Error::Generic {
                    store: "FaultyGetStore",
                    source: Box::new(std::io::Error::new(
                        std::io::ErrorKind::ConnectionReset,
                        "simulated snapshot read failure",
                    )),
                });
            }
            let got = self.inner.get_opts(location, options).await;
            if let Some((pat, nth, cb)) = &*self.open_circuit_after_get.lock().unwrap() {
                if self.gets.lock().unwrap().iter().filter(|k| k.contains(pat.as_str())).count() >= *nth {
                    cb.force_state(crate::circuit_breaker::CircuitState::Open);
                }
            }
            got
        }

        async fn delete(&self, location: &ObjectPath) -> ObjectStoreResult<()> {
            let flaky = self.flaky_delete.lock().unwrap().iter_mut().any(|(f, n)| {
                // A pattern starting with `$` matches the end of the key (a pack object, not its claims or markers).
                let matches = match f.strip_prefix('$') {
                    Some(suffix) => location.as_ref().ends_with(suffix),
                    None => location.as_ref().contains(f.as_str()),
                };
                let hit = *n > 0 && matches;
                if hit {
                    *n -= 1;
                }
                hit
            });
            if flaky || self.fail_delete.lock().unwrap().iter().any(|f| location.as_ref().contains(f.as_str())) {
                return Err(object_store::Error::Generic {
                    store: "FaultyGetStore",
                    source: Box::new(std::io::Error::new(std::io::ErrorKind::ConnectionReset, "simulated delete failure")),
                });
            }
            self.inner.delete(location).await
        }

        fn list(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> ObjectStoreResult<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy(&self, from: &ObjectPath, to: &ObjectPath) -> ObjectStoreResult<()> {
            self.inner.copy(from, to).await
        }

        async fn copy_if_not_exists(
            &self,
            from: &ObjectPath,
            to: &ObjectPath,
        ) -> ObjectStoreResult<()> {
            self.inner.copy_if_not_exists(from, to).await
        }
    }

    /// A collector whose own claim cannot be removed (layer, oci blob) and an index sweep whose delete or reads fail say so in the report:
    /// the stuck claim blocks a bless of that digest, so the pass must not look clean.
    #[tokio::test]
    async fn test_gc_counts_claims_and_index_entries_it_could_not_clear() {
        use crate::oci::blob_pool::blob_key;
        use crate::oci::layer_store::{ensure_layer_stored, put_image_descriptor, ImageDescriptor};
        let faulty = Arc::new(FaultyGetStore::new());
        let s3: Arc<dyn object_store::ObjectStore> = Arc::clone(&faulty) as _;
        let db = "test";
        // A layer nobody references, marked dead already.
        let orphan = format!("sha256:{}", "bb".repeat(32));
        let mut b = tar::Builder::new(Vec::new());
        let mut h = tar::Header::new_gnu();
        h.set_path("f").unwrap();
        h.set_size(4);
        h.set_mode(0o644);
        h.set_entry_type(tar::EntryType::Regular);
        h.set_cksum();
        b.append(&h, &b"abcd"[..]).unwrap();
        ensure_layer_stored(&s3, db, &orphan, std::io::Cursor::new(b.into_inner().unwrap()), crate::block::content_store::test_cond_delete(&s3)).await.unwrap();
        put_image_descriptor(&s3, db, "img", &ImageDescriptor { image_ref: "i".into(), config_digest: "sha256:c".into(), layers: vec![], layer_sizes: vec![] })
            .await
            .unwrap();
        faulty.fail_delete.lock().unwrap().push("layer-claims".into());
        let budget = AtomicUsize::new(100);
        let mut state = GcState::default();
        let (delta, _) = reconcile_layers(&s3, db, &state, Duration::ZERO, &budget, false, &CancellationToken::new()).await.unwrap();
        state.apply_delta(delta);
        let (_, stats) = reconcile_layers(&s3, db, &state, Duration::ZERO, &budget, false, &CancellationToken::new()).await.unwrap();
        assert_eq!(stats.layers_deleted, 1, "the layer itself goes");
        assert_eq!(stats.claims_undeleted, 1, "its own claim could not be removed and the pass says so");

        // An oci blob: same.
        let oci = "test/exports/pfx/oci";
        s3.put(&ObjectPath::from(blob_key(oci, "orphan")), vec![1u8].into()).await.unwrap();
        s3.put(&ObjectPath::from(format!("{oci}/manifests/latest")), br#"{"schemaVersion":2,"config":{"digest":"sha256:cfg","size":1},"layers":[]}"#.to_vec().into())
            .await
            .unwrap();
        s3.put(&ObjectPath::from(blob_key(oci, "cfg")), vec![1u8].into()).await.unwrap();
        faulty.fail_delete.lock().unwrap().push("/claims/".into());
        let bstate = GcState::default();
        let (_, stats) = reconcile_oci_blobs(&s3, "test/exports/pfx", &bstate, Duration::ZERO, &AtomicUsize::new(100), false, &CancellationToken::new()).await.unwrap();
        assert_eq!(stats.oci_blobs_deleted, 1);
        assert_eq!(stats.claims_undeleted, 1, "the blob claim that stayed is counted");

        // The index sweep: an orphaned entry whose delete fails, and one that does not parse.
        let entry = |v: &str, n: u64| crate::block::registry::SnapshotEntry { id: crate::block::registry::snapshot_id(v, 0x7e57u128, n), pool: "pool1".into(), volume: v.into(), sequence: n, label: None, parent: None, inc: 0x7e57u128 };
        let idx = |v: &str, n: u64| crate::block::registry::snapshot_index_path(db, &crate::block::registry::snapshot_id(v, 0x7e57u128, n)).unwrap();
        let orphan_path = idx("orphan", 5);
        s3.put(&orphan_path, serde_json::to_vec(&entry("orphan", 5)).unwrap().into()).await.unwrap();
        s3.put(&idx("junk", 1), b"not json".to_vec().into()).await.unwrap();
        faulty.fail_delete.lock().unwrap().push("ix/orphan".into());
        let stats = reconcile_snapshot_index(&s3, db, Duration::ZERO, &AtomicUsize::new(100), false, None, &crate::block::content_store::test_cond_delete(&s3), &CancellationToken::new()).await.unwrap();
        assert_eq!(stats.index_unreadable, 1, "the entry that does not parse is counted");
        assert_eq!(stats.index_deletes_failed, 1, "the orphan whose delete failed is counted");
        assert!(s3.head(&orphan_path).await.is_ok(), "and it is left for the next pass");
    }

    /// Regression test: if a snapshot manifest can't be read, GC must NOT
    /// delete packs that the unreadable snapshot might reference.
    ///
    /// Before the fix, a bytes() read error on a snapshot caused `continue`
    /// (skip that snapshot), leaving its packs in maybe_dead → incorrect
    /// deletion. The fix aborts the entire prefix when any snapshot is
    /// unreadable.
    #[tokio::test]
    async fn test_gc_aborts_when_snapshot_read_fails() {
        let faulty = Arc::new(FaultyGetStore::new());
        let s3: Arc<dyn object_store::ObjectStore> = Arc::clone(&faulty) as _;
        let content_store = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");

        let pack_main: PackId = 0x1111111111111111;
        let pack_snap_only: PackId = 0x2222222222222222;
        let chunk_idx = 0u32;

        // Upload both packs to S3.
        content_store
            .put_chunk_pack(chunk_idx, pack_main, vec![0u8; 100])
            .await
            .unwrap();
        content_store
            .put_chunk_pack(chunk_idx, pack_snap_only, vec![0u8; 100])
            .await
            .unwrap();

        // Live manifest references only pack_main.
        let mut vm_main = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        vm_main.append_pack(chunk_idx, PackRef::Chunk(pack_main), None);
        content_store
            .put_manifest("vm1", vm_main.serialize().unwrap(), None)
            .await
            .unwrap();

        // Snapshot references pack_snap_only (the only thing keeping it alive).
        let mut vm_snap = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        vm_snap.append_pack(chunk_idx, PackRef::Chunk(pack_snap_only), None);
        content_store
            .put_snapshot(&crate::block::cut_hold::CutLock::new().lock().await.hold(), "vm1", 0x7e57u128, 1, vm_snap.serialize().unwrap())
            .await
            .unwrap();

        // Make the snapshot GET fail (simulates network error mid-read).
        faulty.fail_on_get(&format!("test/exports/vm1/{}", crate::block::manifest::snapshot_s3_key("vm1", 0x7e57u128, 1)));

        // Run GC with zero grace period — would delete immediately if it
        // incorrectly skips the failed snapshot.
        let mut state = new_gc_state_for_test();
        let old_ts = Utc::now() - chrono::Duration::hours(25);
        inject_dead_pack_for_test(&mut state, chunk_idx, pack_snap_only, old_ts);

        let report = reconcile_prefix_for_test(
            &content_store,
            &mut state,
            Duration::from_secs(0),
            100,
            false,
        )
        .await
        .unwrap();

        // GC must abort the prefix — zero deletions.
        assert_eq!(
            report.packs_deleted(),
            0,
            "must not delete packs when a snapshot is unreadable"
        );

        // pack_snap_only must still exist in S3.
        let packs = list_all_packs(&content_store).await.unwrap();
        assert!(
            packs.contains(&(chunk_idx, pack_snap_only)),
            "snapshot-pinned pack must survive when snapshot read fails"
        );
    }

    // ---- Theorem G (kernels/src/gc_liveness.rs): each test calls the production path that calls the kernel fn, and is red under its mutant ----

    fn one_block_pack(tag: u8) -> Vec<(crate::block::block_map::Blake3Hash, u32, bytes::Bytes)> {
        vec![(crate::block::block_map::Blake3Hash([tag; 16]), 0u32, bytes::Bytes::from(vec![tag; 64]))]
    }

    fn owner(volume: &str, generation: u64) -> crate::block::content_store::PublishOwner {
        crate::block::content_store::PublishOwner::new(volume, generation, 0)
    }

    /// G-1, the writer side: a claim on a pack key retires the key: the writer's pack goes under a fresh id and its marker with it
    /// (`upload_verdict`); red under `mut_g1_today`.
    #[tokio::test]
    async fn test_g1_a_claimed_key_is_not_reused_by_a_writer() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let cs = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");
        let pack: PackId = 0x1010101010101010;
        let (id1, _) = cs.stream_chunk_pack(0, pack, one_block_pack(1), 4096, &owner("vm1", 1)).await.unwrap();
        assert_eq!(id1, pack, "no claim: the content id");
        cs.claim_pack(0, pack, 7).await.unwrap();
        let (id2, _) = cs.stream_chunk_pack(0, pack, one_block_pack(1), 4096, &owner("vm2", 1)).await.unwrap();
        assert_ne!(id2, pack, "a claimed key is not revived");
        assert_eq!(cs.list_markers(0, pack).await.unwrap().len(), 1, "only the first writer's marker stands on the claimed key");
        assert_eq!(cs.list_markers(0, id2).await.unwrap().len(), 1);
        assert!(list_all_packs(&cs).await.unwrap().contains(&(0, id2)));
        // The claim stays until its owner drops it; then the key is the content id again.
        assert!(cs.clear_own_claims(&[Reclaim::own_claim(0, pack, DeleteOutcome::Confirmed).unwrap()], 7).await.failed.is_empty());
        let (id3, _) = cs.stream_chunk_pack(0, pack, one_block_pack(1), 4096, &owner("vm3", 1)).await.unwrap();
        assert_eq!(id3, pack);
    }

    /// `glidefs gc` is one run per process: a `Creating` head (a failed fork's child whose rollback was lost) that run 1 sees must be reaped by a run
    /// that starts a margin later, which has only the stored state to go on. Red under `mut_creating_seen_forgotten` (the shipped in-process memory:
    /// every run reads the head as just seen, so no run reaps it and the head pins its packs for ever).
    #[tokio::test]
    async fn a_creating_head_first_seen_by_one_run_is_reaped_by_a_later_one() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let cs = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");
        let vm = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        let tok = crate::block::fence::compose_token(1, 0);
        cs.heads().unwrap().create_unheld("child", tok, crate::head::HeadLife::Creating, bytes::Bytes::from_static(b"{}"), vm.serialize().unwrap().into()).await.unwrap();
        let margin = gc_liveness::CREATING_REAP_MS;
        let t0 = 5_000_000u64;
        // Run 1: a fresh process, no state. The head is first seen now: not reaped, recorded.
        let mut state = GcState::default();
        let (reaped, failed, delta) = reap_stale_creating_heads_at(&cs, &state, t0, None).await;
        assert_eq!((reaped, failed), (0, 0), "no head is reaped on first sight");
        state.apply_delta(delta);
        let stored = serde_json::to_vec(&state).unwrap();
        // Run 2: a margin less one millisecond later, in a new process (the state is read back again): too young.
        let mut state: GcState = serde_json::from_slice(&stored).unwrap();
        assert_eq!(state.creating_seen.len(), 1, "run 1 left a record");
        let (reaped, _, delta) = reap_stale_creating_heads_at(&cs, &state, t0 + margin - 1, None).await;
        assert_eq!(reaped, 0, "inside the margin the create may still be running");
        state.apply_delta(delta);
        let stored = serde_json::to_vec(&state).unwrap();
        // Run 3: the margin has passed since run 1 first saw it: reaped, and the record goes with the head.
        let mut state: GcState = serde_json::from_slice(&stored).unwrap();
        let (reaped, failed, delta) = reap_stale_creating_heads_at(&cs, &state, t0 + margin, None).await;
        assert_eq!((reaped, failed), (1, 0), "a head recorded by an earlier run is reaped once it is a margin old");
        state.apply_delta(delta);
        assert!(state.creating_seen.is_empty(), "a reaped head's record is dropped");
        assert!(cs.heads().unwrap().read("child").await.unwrap().is_none(), "the head no longer pins its packs");
    }

    /// Two separate one-shot `glidefs gc` runs (`gc_orchestrate`), the only memory they share being the pool's state object:
    /// run 1 first sees the `Creating` head and leaves a record, a dry run reaps nothing and records nothing, run 2 a margin later reaps it. The
    /// clock is the production one, so "a margin later" is the file's record aged by a margin (what the wall clock would have done). Red under
    /// `mut_gc_creating_delta_dropped` (run 1 leaves no record) and `mut_gc_state_not_saved` (the object is never written).
    #[tokio::test]
    async fn a_creating_head_is_reaped_by_the_second_of_two_one_shot_gc_runs() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let meta: Arc<dyn crate::metastore::MetaStore> = Arc::new(crate::metastore::objects::ObjectMetaStore::new(
            Arc::clone(&s3),
            Arc::new(crate::metastore::StoreCondDelete(Arc::clone(&s3))),
            ObjectPath::from("register"),
        ));
        let cd = crate::block::content_store::test_cond_delete(&s3);
        let cs = ContentStore::new(Arc::clone(&s3), "test/exports/vm1", Arc::clone(&cd)).with_metastore(Some(Arc::clone(&meta)));
        cs.put_chunk_pack(0, 0x1111, vec![0u8; 100]).await.unwrap();
        let vm = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        let tok = crate::block::fence::compose_token(1, 0);
        cs.heads().unwrap().create_unheld("child", tok, crate::head::HeadLife::Creating, bytes::Bytes::from_static(b"{}"), vm.serialize().unwrap().into()).await.unwrap();
        let object = state::pool_key("test", cs.base_path());
        let key = format!("{}/child", cs.base_path());
        let run = |dry_run: bool| {
            let (s3, meta, cd) = (Arc::clone(&s3), Arc::clone(&meta), Arc::clone(&cd));
            async move {
                gc_orchestrate(&s3, "test", Duration::from_secs(3600), 100, dry_run, None, Some(&meta), &[], &cd, &test_collector(), &CancellationToken::new()).await.unwrap()
            }
        };
        let creating_seen = || async { stored_state(&s3, &object).await.creating_seen };

        // A dry run first: no head is reaped and no first sight is kept.
        let stats = run(true).await;
        assert_eq!(stats.creating_heads_reaped, 0);
        assert!(creating_seen().await.is_empty(), "a dry run records no first sight");

        // Run 1: first sight. Not reaped, and the file carries the record to the next process.
        let stats = run(false).await;
        assert_eq!(stats.creating_heads_reaped, 0, "no head is reaped on first sight");
        let seen = creating_seen().await;
        assert_eq!(seen.len(), 1, "run 1 left its first sight in the pool's state");
        assert!(cs.heads().unwrap().read("child").await.unwrap().is_some());

        // Time passes: the margin since run 1 saw it (the record, written back, is what a later process measures from).
        let mut doc: serde_json::Value = serde_json::from_slice(&s3.get(&object).await.unwrap().bytes().await.unwrap()).unwrap();
        let at = doc["creating_seen"][&key]["at_ms"].as_u64().unwrap();
        doc["creating_seen"][&key]["at_ms"] = serde_json::json!(at - gc_liveness::CREATING_REAP_MS);
        s3.put(&object, serde_json::to_vec(&doc).unwrap().into()).await.unwrap();

        // A dry run past the margin reaps nothing and leaves the record as it was.
        let stats = run(true).await;
        assert_eq!(stats.creating_heads_reaped, 0, "a dry run reaps no head");
        assert!(cs.heads().unwrap().read("child").await.unwrap().is_some(), "the head stands after a dry run");
        assert_eq!(creating_seen().await[&key].at_ms, at - gc_liveness::CREATING_REAP_MS, "a dry run leaves the record as it found it");

        // Run 2, a new process: the record is old enough, the head is reaped, and its record goes with it.
        let stats = run(false).await;
        assert_eq!((stats.creating_heads_reaped, stats.creating_heads_failed), (1, 0), "the second run reaps what the first saw");
        assert!(cs.heads().unwrap().read("child").await.unwrap().is_none(), "the head no longer pins its packs");
        assert!(creating_seen().await.is_empty(), "a reaped head's record is dropped from the state");
    }

    /// A metadata store that counts its listings and, when told to, fails every one.
    #[derive(Default)]
    struct CountedMeta {
        inner: crate::metastore::test_utils::MemMetaStore,
        lists: std::sync::atomic::AtomicUsize,
        fail_lists: std::sync::atomic::AtomicBool,
        /// Listings from this one on fail (0: none).
        fail_from: std::sync::atomic::AtomicUsize,
        /// Listings from this one on hold nothing (0: none).
        empty_from: std::sync::atomic::AtomicUsize,
        /// The store whose pass records are counted at each listing, and the most seen: each is a pool holding its pack listing.
        watch: std::sync::OnceLock<Arc<dyn object_store::ObjectStore>>,
        most_pools_held: std::sync::atomic::AtomicUsize,
    }

    #[async_trait::async_trait]
    impl crate::metastore::MetaStore for CountedMeta {
        async fn create(&self, key: &str, value: bytes::Bytes) -> crate::metastore::Result<crate::metastore::Created> {
            self.inner.create(key, value).await
        }
        async fn put_if(&self, key: &str, etag: &str, value: bytes::Bytes) -> crate::metastore::Result<crate::metastore::Cas> {
            self.inner.put_if(key, etag, value).await
        }
        async fn delete_if(&self, key: &str, etag: &str) -> crate::metastore::Result<bool> {
            self.inner.delete_if(key, etag).await
        }
        async fn get(&self, key: &str) -> crate::metastore::Result<Option<crate::metastore::Versioned>> {
            self.inner.get(key).await
        }
        async fn list(&self, prefix: &str) -> crate::metastore::Result<Vec<String>> {
            let n = self.lists.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
            let from = self.fail_from.load(std::sync::atomic::Ordering::SeqCst);
            if self.fail_lists.load(std::sync::atomic::Ordering::SeqCst) || (from > 0 && n >= from) {
                return Err(crate::metastore::Failure::Ambiguous("list: injected".into()));
            }
            if let Some(s3) = self.watch.get() {
                let records = s3.list(None).filter_map(|m| async { m.ok().filter(|m| m.location.as_ref().contains("/gc.pass/")) }).count().await;
                self.most_pools_held.fetch_max(records, std::sync::atomic::Ordering::SeqCst);
            }
            let empty = self.empty_from.load(std::sync::atomic::Ordering::SeqCst);
            if empty > 0 && n >= empty {
                return Ok(Vec::new());
            }
            self.inner.list(prefix).await
        }
        // Not the in-memory store's own "dynamodb": that pool would need a paired table for its `p/` pass to have a verdict.
        fn backend(&self) -> &'static str {
            "object"
        }
        fn max_value_bytes(&self) -> usize {
            self.inner.max_value_bytes()
        }
    }

    /// A pool that holds a `Creating` head and no object at all: a fork's child never written, its source purged, its creator gone.
    struct EmptyPool {
        s3: Arc<dyn object_store::ObjectStore>,
        meta: Arc<CountedMeta>,
        cs: ContentStore,
    }

    impl EmptyPool {
        async fn new() -> Self {
            let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
            let meta = Arc::new(CountedMeta::default());
            let cd = crate::block::content_store::test_cond_delete(&s3);
            let cs = ContentStore::new(Arc::clone(&s3), "test/exports/vol-0", cd).with_metastore(Some(meta.clone() as Arc<dyn crate::metastore::MetaStore>));
            let vm = VolumeManifest::new(1024 * 1024 * 1024, 131072);
            let tok = crate::block::fence::compose_token(1, 0);
            cs.heads().unwrap().create_unheld("vol-1", tok, crate::head::HeadLife::Creating, bytes::Bytes::from_static(b"{}"), vm.serialize().unwrap().into()).await.unwrap();
            assert!(s3.list(None).next().await.is_none(), "the pool holds no object");
            Self { s3, meta, cs }
        }

        async fn run(&self) -> Result<GcStats> {
            let meta = self.meta.clone() as Arc<dyn crate::metastore::MetaStore>;
            let cd = crate::block::content_store::test_cond_delete(&self.s3);
            gc_orchestrate(&self.s3, "test", Duration::from_secs(3600), 100, false, None, Some(&meta), &[], &cd, &test_collector(), &CancellationToken::new()).await
        }

        fn state_key(&self) -> ObjectPath {
            state::pool_key("test", self.cs.base_path())
        }

        /// What the wall clock would have done: every first sight in the stored state is a margin older.
        async fn age(&self) {
            let mut state = stored_state(&self.s3, &self.state_key()).await;
            for seen in state.creating_seen.values_mut() {
                seen.at_ms -= gc_liveness::CREATING_REAP_MS;
            }
            self.s3.put(&self.state_key(), serde_json::to_vec(&state).unwrap().into()).await.unwrap();
        }

        async fn head_stands(&self) -> bool {
            self.cs.heads().unwrap().read("vol-1").await.unwrap().is_some()
        }
    }

    /// The collector visits the pools the metadata store holds a head for, not only those with an object. Red under
    /// `mut_gc_pools_object_listing_only`: no run visits the pool, and the head stays `Creating` for ever.
    #[tokio::test]
    async fn a_creating_head_in_a_pool_with_no_object_is_reaped() {
        let pool = EmptyPool::new().await;
        let stats = pool.run().await.unwrap();
        assert_eq!((stats.prefixes_scanned, stats.creating_heads_reaped), (1, 0), "visited, and not reaped on first sight");
        assert!(pool.head_stands().await);
        pool.age().await;
        let stats = pool.run().await.unwrap();
        assert_eq!((stats.creating_heads_reaped, stats.creating_heads_failed, stats.total_wipe_refused), (1, 0, 0));
        assert!(!pool.head_stands().await);
    }

    /// A create or fork still in progress in such a pool has its whole margin: the runs before it has passed see it and leave it.
    #[tokio::test]
    async fn a_creating_head_in_a_pool_with_no_object_keeps_its_margin() {
        let pool = EmptyPool::new().await;
        for _ in 0..3 {
            let stats = pool.run().await.unwrap();
            assert_eq!((stats.prefixes_scanned, stats.creating_heads_reaped), (1, 0));
        }
        assert!(pool.head_stands().await);
        let state = stored_state(&pool.s3, &pool.state_key()).await;
        assert_eq!(state.creating_seen.len(), 1, "its first sight is on record");
    }

    /// A head listing that fails is the run's error, never "no heads".
    #[tokio::test]
    async fn a_failed_head_listing_fails_the_gc_run() {
        let pool = EmptyPool::new().await;
        pool.meta.fail_lists.store(true, std::sync::atomic::Ordering::SeqCst);
        let err = pool.run().await.expect_err("the run fails");
        assert!(format!("{err:#}").contains("list: injected"), "{err:#}");
        assert!(pool.head_stands().await);
    }

    /// `pools` pools, each with a live volume; every even one also holds a pack nothing names, which this run claims and deletes. One run over
    /// them: its stats and how many times it listed the heads.
    async fn run_over_pools(pools: usize, fail_from: usize, empty_from: usize) -> (GcStats, usize, usize) {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let meta = Arc::new(CountedMeta::default());
        let dyn_meta = meta.clone() as Arc<dyn crate::metastore::MetaStore>;
        let cd = crate::block::content_store::test_cond_delete(&s3);
        let vm = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        let tok = crate::block::fence::compose_token(1, 0);
        for i in 0..pools {
            let cs = ContentStore::new(Arc::clone(&s3), &format!("test/exports/pool-{i:03}"), Arc::clone(&cd)).with_metastore(Some(Arc::clone(&dyn_meta)));
            cs.heads().unwrap().create_unheld("vol", tok, crate::head::HeadLife::Live, bytes::Bytes::from_static(b"{}"), vm.serialize().unwrap().into()).await.unwrap();
            if i % 2 == 0 {
                cs.put_chunk_pack(0, 0x1111, vec![0u8; 100]).await.unwrap();
            }
        }
        meta.fail_from.store(fail_from, std::sync::atomic::Ordering::SeqCst);
        meta.empty_from.store(empty_from, std::sync::atomic::Ordering::SeqCst);
        let dir = tempfile::tempdir().unwrap();
        let stats = gc_orchestrate(&s3, "test", Duration::ZERO, 10_000, false, None, Some(&dyn_meta), &[], &cd, &test_collector(), &CancellationToken::new()).await.unwrap();
        let packs = s3.list(None).filter_map(|m| async move { m.ok().filter(|m| m.location.as_ref().ends_with(".pack")) }).count().await;
        (stats, meta.lists.load(std::sync::atomic::Ordering::SeqCst), packs)
    }

    /// The register is listed a number of times that does not depend on the number of pools.
    #[tokio::test]
    async fn a_run_lists_the_heads_as_often_for_fifty_pools_as_for_one() {
        let (one, lists_one, left_one) = run_over_pools(1, 0, 0).await;
        let (fifty, lists_fifty, left_fifty) = run_over_pools(50, 0, 0).await;
        assert_eq!((one.packs_deleted, left_one), (1, 0));
        assert_eq!((fifty.prefixes_scanned, fifty.packs_deleted, left_fifty), (50, 25, 0), "every pool was collected");
        assert_eq!((fifty.passes_done, fifty.pass_no_verdict), (100, 0));
        // Discovery, then one round for each of: the `chunks/` second scan or a first `p/` pass, and so on.
        assert_eq!((lists_one, lists_fifty), (4, 4));
    }

    /// A listing that fails after discovery keeps every pack that waited on it and fails the run.
    #[tokio::test]
    async fn a_failed_round_listing_keeps_the_packs_and_fails_the_run() {
        let (stats, _, left) = run_over_pools(3, 2, 0).await;
        assert_eq!((stats.packs_deleted, left), (0, 2), "nothing is deleted on a listing that did not answer");
        assert!(stats.head_listings_failed > 0);
        assert!(exit_verdict(&stats).is_err());
    }

    /// Every pool was judged and every sweep ended, but the layer sweep's lease expired before some of its claims: those layers were not judged.
    #[test]
    fn a_run_whose_sweep_left_objects_unjudged_is_not_complete() {
        let mut stats = GcStats { discovered: true, pools_found: 1, pools_judged: 1, ..GcStats::default() };
        assert_eq!(stats.verdict(), (true, true));
        stats.claims_expired = 1;
        assert_eq!(stats.verdict(), (false, false));
    }

    /// A pool whose last head goes after discovery holds packs no listing has a head for: the guard refuses it on the listing the delete rests
    /// on, as it would have on its own. Red under `mut_gc_round_listing_unguarded`.
    #[tokio::test]
    async fn a_pool_whose_last_head_went_during_the_run_keeps_its_packs() {
        let (stats, _, left) = run_over_pools(1, 0, 2).await;
        assert_eq!((stats.packs_deleted, left), (0, 1));
        assert!(stats.total_wipe_refused > 0);
        assert!(exit_verdict(&stats).is_err());
    }

    /// Pools keep their pack listing while they wait, so only as many start as the run's budget holds: the number holding one at any listing
    /// stays under it, however many pools there are, and every pool is still collected. Red under `mut_gc_pools_admitted_without_bound`.
    #[tokio::test]
    async fn many_pools_are_collected_within_the_budget_of_keys() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let meta = Arc::new(CountedMeta::default());
        let _ = meta.watch.set(Arc::clone(&s3));
        let dyn_meta = meta.clone() as Arc<dyn crate::metastore::MetaStore>;
        let cd = crate::block::content_store::test_cond_delete(&s3);
        let vm = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        let tok = crate::block::fence::compose_token(1, 0);
        for i in 0..100 {
            let cs = ContentStore::new(Arc::clone(&s3), &format!("test/exports/pool-{i:03}"), Arc::clone(&cd)).with_metastore(Some(Arc::clone(&dyn_meta)));
            cs.heads().unwrap().create_unheld("vol", tok, crate::head::HeadLife::Live, bytes::Bytes::from_static(b"{}"), vm.serialize().unwrap().into()).await.unwrap();
            for pack in 0..36 {
                cs.put_chunk_pack(0, 0x1000 + pack, vec![0u8; 100]).await.unwrap();
            }
        }
        // A pool is charged its 36 packs and `POOL_KEYS`: ten fit.
        register::tests::BUDGET.set(10 * (register::POOL_KEYS + 36));
        let dir = tempfile::tempdir().unwrap();
        let stats = gc_orchestrate(&s3, "test", Duration::ZERO, 10_000, false, None, Some(&dyn_meta), &[], &cd, &test_collector(), &CancellationToken::new()).await.unwrap();
        assert_eq!((stats.prefixes_scanned, stats.packs_deleted), (100, 3_600));
        let held = meta.most_pools_held.load(std::sync::atomic::Ordering::SeqCst);
        assert!(held <= 10, "{held} pools held their listing at once");
        let lists = meta.lists.load(std::sync::atomic::Ordering::SeqCst);
        assert!(lists <= 1 + 3 * 10, "{lists} listings for ten batches");
    }

    /// A step skipped for a lease, a root that could not be read, a pass record not begun or lost: each leaves packs unjudged and fails the run.
    #[test]
    fn a_run_that_left_packs_unjudged_fails() {
        for stats in [
            GcStats { claims_expired: 1, ..Default::default() },
            GcStats { manifest_errors: 1, ..Default::default() },
            GcStats { chunks_record_not_begun: 1, ..Default::default() },
            GcStats { chunks_record_lost: 1, ..Default::default() },
        ] {
            assert!(exit_verdict(&stats).is_err());
        }
        assert!(exit_verdict(&GcStats::default()).is_ok());
    }

    /// Thirty pools of orphans, one far past the budget, collected with room for everything and with room for none: the same objects are left.
    #[tokio::test]
    async fn a_run_under_a_tiny_budget_deletes_what_an_unbounded_one_does() {
        async fn left_under(budget: usize) -> (Vec<String>, usize, usize) {
            let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
            let meta = Arc::new(CountedMeta::default());
            let dyn_meta = meta.clone() as Arc<dyn crate::metastore::MetaStore>;
            let cd = crate::block::content_store::test_cond_delete(&s3);
            let vm = VolumeManifest::new(1024 * 1024 * 1024, 131072);
            let tok = crate::block::fence::compose_token(1, 0);
            for i in 0..30u64 {
                let base = format!("test/exports/pool-{i:03}");
                let cs = ContentStore::new(Arc::clone(&s3), &base, Arc::clone(&cd)).with_metastore(Some(Arc::clone(&dyn_meta)));
                cs.heads().unwrap().create_unheld("vol", tok, crate::head::HeadLife::Live, bytes::Bytes::from_static(b"{}"), vm.serialize().unwrap().into()).await.unwrap();
                for pack in 0..if i == 7 { 2_500 } else { i % 4 } {
                    cs.put_chunk_pack(0, 0x1000 + pack, vec![0u8; 8]).await.unwrap();
                    let key = crate::block::pack_ref::PackRef::vol("gone", 7, 1, pack, 0xc1d).key(&base, 0);
                    s3.put(&ObjectPath::from(key), vec![0u8; 8].into()).await.unwrap();
                }
            }
            register::tests::BUDGET.set(budget);
            let dir = tempfile::tempdir().unwrap();
            let stats = gc_orchestrate(&s3, "test", Duration::ZERO, 100_000, false, None, Some(&dyn_meta), &[], &cd, &test_collector(), &CancellationToken::new()).await.unwrap();
            exit_verdict(&stats).unwrap();
            let mut left: Vec<String> = s3.list(None).filter_map(|m| async { m.ok().map(|m| m.location.to_string()).filter(|k| k.ends_with(".pack") || k.contains("/p/")) }).collect().await;
            left.sort();
            (left, stats.prefixes_scanned, stats.packs_deleted + stats.pass_packs_deleted)
        }
        let unbounded = left_under(usize::MAX).await;
        let tiny = left_under(1).await;
        assert_eq!(tiny, unbounded);
        assert_eq!((unbounded.0.len(), unbounded.1), (0, 30), "every orphan of every pool went");
    }

    /// A head written since it was recorded (another version) or created anew is another head: its age starts again, and a head that went `Live` drops its record.
    #[tokio::test]
    async fn a_changed_creating_head_restarts_its_age_and_a_live_one_drops_its_record() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let cs = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");
        let vm = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        let tok = crate::block::fence::compose_token(1, 0);
        cs.heads().unwrap().create_unheld("child", tok, crate::head::HeadLife::Creating, bytes::Bytes::from_static(b"{}"), vm.serialize().unwrap().into()).await.unwrap();
        let margin = gc_liveness::CREATING_REAP_MS;
        let mut state = GcState::default();
        let (_, _, delta) = reap_stale_creating_heads_at(&cs, &state, 1_000, None).await;
        state.apply_delta(delta);
        // A record that names another version of the head is not this head's: it is first seen at the later run, not reaped by the old record.
        let key = format!("{}/child", cs.base_path());
        state.creating_seen.get_mut(&key).unwrap().ver += 1;
        let (reaped, _, delta) = reap_stale_creating_heads_at(&cs, &state, 1_000 + margin, None).await;
        assert_eq!(reaped, 0, "a record of another version does not age this head");
        state.apply_delta(delta);
        assert_eq!(state.creating_seen[&key].at_ms, 1_000 + margin, "the head's age starts at the run that saw this version");
        // A record whose head is gone is dropped.
        state.creating_seen.insert(format!("{}/ghost", cs.base_path()), CreatingSeen { inc: "0".repeat(32), ver: 1, at_ms: 1 });
        let (_, _, delta) = reap_stale_creating_heads_at(&cs, &state, 2_000 + margin, None).await;
        state.apply_delta(delta);
        assert!(!state.creating_seen.contains_key(&format!("{}/ghost", cs.base_path())), "a record with no head is dropped");
        assert!(state.creating_seen.contains_key(&key), "the child's record stays");
    }

    /// The marker blocks the delete at grace ZERO, and goes once the manifest naming the pack is published (the claim step's own wait on a
    /// marker; `delete_decision`'s second-line marker check is the registered leg of `mut_delete_ignores_marker` in `test_the_delete_decision_needs_every_condition`).
    #[tokio::test]
    async fn test_a_pending_publish_marker_blocks_the_delete_until_its_manifest_is_published() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let cs = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");
        let pack: PackId = 0x2020202020202020;
        cs.stream_chunk_pack(0, pack, one_block_pack(2), 4096, &owner("vm1", 1)).await.unwrap();
        // The volume's head (token 1) exists and its manifest names nothing yet.
        let mut vm = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        let tok1 = crate::block::fence::compose_token(1, 0);
        let handle = match cs.heads().unwrap().create_unheld("vm1", tok1, crate::head::HeadLife::Live, bytes::Bytes::from_static(b"{}"), vm.serialize().unwrap().into()).await.unwrap() {
            crate::head::Created::Created(h, _) => h,
            _ => panic!("fresh volume"),
        };
        let commit = |vm: &VolumeManifest| crate::head::Commit { manifest: vm.serialize().unwrap().into(), held: tok1, cut: false, keys: vec![], ahead_of_disk: false };
        let mut state = new_gc_state_for_test();
        let report = reconcile_prefix_for_test(&cs, &mut state, Duration::ZERO, 100, false).await.unwrap();
        assert_eq!(report.packs_deleted(), 0, "a pack with a live holder's marker is not deleted, at any grace");
        assert!(list_all_packs(&cs).await.unwrap().contains(&(0, pack)));
        // The manifest naming it is published: the marker goes with it, the manifest keeps the pack.
        vm.append_pack(0, PackRef::Chunk(pack), None);
        let ticket = cs.begin_publish();
        handle.commit(commit(&vm)).await.unwrap();
        cs.end_publish(ticket, &vm.all_pack_ids()).await;
        assert!(cs.list_markers(0, pack).await.unwrap().is_empty());
        let report = reconcile_prefix_for_test(&cs, &mut state, Duration::ZERO, 100, false).await.unwrap();
        assert_eq!(report.packs_deleted(), 0, "named by the manifest");
        // Nothing names it and no marker stands: it goes, at grace zero.
        let vm2 = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        handle.commit(commit(&vm2)).await.unwrap();
        let report = reconcile_prefix_for_test(&cs, &mut state, Duration::ZERO, 100, false).await.unwrap();
        assert_eq!(report.packs_deleted(), 1);
        assert!(cs.list_claims(0, pack).await.unwrap().is_empty(), "the delete leaves no claim behind");
    }

    /// A marker whose holder is superseded (a newer fence token on the volume's manifest) or whose volume is gone is reclaimed with the
    /// pack; one whose volume has a definition and no manifest yet (its first manifest in flight) is not.
    #[tokio::test]
    async fn test_a_marker_is_reclaimed_only_when_its_holder_cannot_publish() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let cs = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");
        let mut state = new_gc_state_for_test();
        // Superseded: marker under token 1, the manifest carries token 2.
        let p1: PackId = 0x3131313131313131;
        cs.stream_chunk_pack(0, p1, one_block_pack(3), 4096, &owner("vm1", 1)).await.unwrap();
        let vm = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        let made = cs.heads().unwrap().create_unheld("vm1", crate::block::fence::compose_token(2, 0), crate::head::HeadLife::Live, bytes::Bytes::from_static(b"{}"), vm.serialize().unwrap().into()).await.unwrap();
        assert!(matches!(made, crate::head::Created::Created(..)));
        // Gone: no head, no definition.
        let p2: PackId = 0x3232323232323232;
        cs.stream_chunk_pack(0, p2, one_block_pack(4), 4096, &owner("vmgone", 1)).await.unwrap();
        let report = reconcile_prefix_for_test(&cs, &mut state, Duration::ZERO, 100, false).await.unwrap();
        assert_eq!(report.packs_deleted(), 2, "the superseded holder's pack and the gone volume's pack go");
        let left = list_all_packs(&cs).await.unwrap();
        assert!(!left.contains(&(0, p1)) && !left.contains(&(0, p2)));
        assert!(cs.list_markers(0, p1).await.unwrap().is_empty() && cs.list_markers(0, p2).await.unwrap().is_empty());
    }

    /// The tri-state on the real kernel: only an answered absence is "gone"; a definition the store did not answer for is unknown and never
    /// reclaims a marker; red under `mut_unknown_reads_absent`.
    #[test]
    fn test_an_unanswered_definition_is_not_absent() {
        for token in [(0, 0), (1, 1), (u64::MAX, u64::MAX)] {
            assert!(!gc_liveness::marker_reclaimable(None, Holder::Volume, Def::Unknown, token), "unknown is never gone");
            assert!(!gc_liveness::marker_reclaimable(None, Holder::Volume, Def::Found, token));
            assert!(gc_liveness::marker_reclaimable(None, Holder::Volume, Def::Absent, token));
        }
    }

    /// A volume's definition is its head (T4.1): a head the store would not answer for (a 503) keeps the pack and its marker and the pass
    /// counts the marker as unreadable, never as "the volume is gone"; with the head answering, the pack stays too (the volume holds a head at
    /// a token not newer than the marker's).
    #[tokio::test]
    async fn test_a_failing_head_read_keeps_the_pack_of_a_volume() {
        let faulty = Arc::new(FaultyGetStore::new());
        let s3: Arc<dyn object_store::ObjectStore> = faulty.clone();
        let cs = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");
        let mut state = new_gc_state_for_test();
        let pack: PackId = 0x3636363636363636;
        cs.stream_chunk_pack(0, pack, one_block_pack(6), 4096, &owner("vmnew", 1)).await.unwrap();
        let vm = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        cs.heads().unwrap().create_unheld("vmnew", crate::block::fence::compose_token(1, 1), crate::head::HeadLife::Live, bytes::Bytes::from_static(b"{}"), vm.serialize().unwrap().into()).await.unwrap();
        faulty.fail_on_get(&format!("test/exports/vm1/{}", crate::head::key_of("vmnew")));
        let report = reconcile_prefix_for_test(&cs, &mut state, Duration::ZERO, 100, false).await.unwrap();
        assert_eq!(report.packs_deleted(), 0, "a 503 on the head is not 'the volume is gone'");
        assert!(list_all_packs(&cs).await.unwrap().contains(&(0, pack)));
        assert_eq!(cs.list_markers(0, pack).await.unwrap().len(), 1, "the marker stays");
    }

    /// A marker whose holder's manifest exists but does not parse keeps its pack (the volume is not "gone"), and the pass counts the manifest
    /// as a parse error rather than holding the pack silently. (The incomplete root scan holds the pack as well, so no mutant isolates the
    /// marker's own branch.)
    #[tokio::test]
    async fn test_a_marker_whose_manifest_does_not_parse_keeps_the_pack_and_is_counted() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let cs = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");
        let mut state = new_gc_state_for_test();
        let pack: PackId = 0x3838383838383838;
        cs.stream_chunk_pack(0, pack, one_block_pack(8), 4096, &owner("vmbad", 1)).await.unwrap();
        s3.put(&ObjectPath::from(format!("test/exports/vm1/{}", crate::head::key_of("vmbad"))), object_store::PutPayload::from_static(b"garbage")).await.unwrap();
        let report = reconcile_prefix_for_test(&cs, &mut state, Duration::ZERO, 100, false).await.unwrap();
        assert_eq!(report.packs_deleted(), 0, "an unparsable holder manifest is not 'the volume is gone'");
        assert!(report.manifest_errors() >= 1, "and the pass counts it");
        assert!(list_all_packs(&cs).await.unwrap().contains(&(0, pack)));
        assert_eq!(cs.list_markers(0, pack).await.unwrap().len(), 1, "the marker stays: an unparsable manifest is not 'no manifest'");
        // The marker's own verdict (the incomplete scan above holds the pack before it is asked): blocking, nothing to reclaim.
        let mut stats = GcStats::default();
        let (blocking, reclaim) = markers_block(&cs, 0, pack, &mut stats, false).await.unwrap();
        assert!(blocking && reclaim.is_empty(), "an unparsable holder manifest blocks and its marker is not reclaimed");
    }

    /// A claim that already stands under this pass's token (two passes holding one token) is refused and left untouched: the layer or blob is
    /// kept and the collision is counted. Red under `mut_gc_claim_plain_put` (a plain put overwrites it and the delete goes ahead).
    #[tokio::test]
    async fn test_gc_refuses_a_claim_that_already_stands_under_its_token() {
        use crate::oci::blob_pool::{blob_claim_key, blob_key};
        use crate::oci::layer_store::{ensure_layer_stored, layer_claim_key, put_image_descriptor, ImageDescriptor};
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let db = "test";
        let orphan = format!("sha256:{}", "cc".repeat(32));
        let mut b = tar::Builder::new(Vec::new());
        let mut h = tar::Header::new_gnu();
        h.set_path("f").unwrap();
        h.set_size(4);
        h.set_mode(0o644);
        h.set_entry_type(tar::EntryType::Regular);
        h.set_cksum();
        b.append(&h, &b"abcd"[..]).unwrap();
        ensure_layer_stored(&s3, db, &orphan, std::io::Cursor::new(b.into_inner().unwrap()), crate::block::content_store::test_cond_delete(&s3)).await.unwrap();
        put_image_descriptor(&s3, db, "img", &ImageDescriptor { image_ref: "i".into(), config_digest: "sha256:c".into(), layers: vec![], layer_sizes: vec![] })
            .await
            .unwrap();
        let budget = AtomicUsize::new(100);
        let mut state = GcState::default();
        let (delta, _) = reconcile_layers(&s3, db, &state, Duration::ZERO, &budget, false, &CancellationToken::new()).await.unwrap();
        state.apply_delta(delta);
        // The next pass's lease token is 2^60 + 1 (the lease stands at 2^60, above any clock seed): a claim stands there already.
        const HIGH: u64 = 1 << 60;
        s3.put(&ObjectPath::from(format!("{db}/gc.layers.lease")), format!("{HIGH} 0").into()).await.unwrap();
        let standing = ObjectPath::from(layer_claim_key(db, &crate::oci::layer_store::layer_id(&orphan), HIGH + 1));
        s3.put(&standing, vec![9u8].into()).await.unwrap();
        let (_, stats) = reconcile_layers(&s3, db, &state, Duration::ZERO, &budget, false, &CancellationToken::new()).await.unwrap();
        assert_eq!((stats.layers_deleted, stats.token_collisions, stats.claims_failed), (0, 1, 1), "the layer is kept and the collision counted");
        assert_eq!(s3.get(&standing).await.unwrap().bytes().await.unwrap().as_ref(), &[9u8], "the standing claim is untouched");

        let oci = "test/exports/pfx/oci";
        s3.put(&ObjectPath::from(blob_key(oci, "orphan")), vec![1u8].into()).await.unwrap();
        s3.put(&ObjectPath::from(blob_key(oci, "cfg")), vec![1u8].into()).await.unwrap();
        s3.put(&ObjectPath::from(format!("{oci}/manifests/latest")), br#"{"schemaVersion":2,"config":{"digest":"sha256:cfg","size":1},"layers":[]}"#.to_vec().into())
            .await
            .unwrap();
        s3.put(&ObjectPath::from("test/exports/pfx/gc.oci.lease"), format!("{HIGH} 0").into()).await.unwrap();
        let standing = ObjectPath::from(blob_claim_key(oci, "orphan", HIGH + 1));
        s3.put(&standing, vec![9u8].into()).await.unwrap();
        let (_, stats) = reconcile_oci_blobs(&s3, "test/exports/pfx", &GcState::default(), Duration::ZERO, &AtomicUsize::new(100), false, &CancellationToken::new()).await.unwrap();
        assert_eq!((stats.oci_blobs_deleted, stats.token_collisions), (0, 1));
        assert!(s3.head(&ObjectPath::from(blob_key(oci, "orphan"))).await.is_ok(), "the blob is kept");
        assert_eq!(s3.get(&standing).await.unwrap().bytes().await.unwrap().as_ref(), &[9u8], "the standing claim is untouched");
    }

    /// A claim removal that fails transiently is retried inside the pass (`attempts::Site::ClaimRelease`) and leaves no claim behind; one that
    /// keeps failing is given up on. Red under `mut_gc_claim_delete_no_retry`.
    #[tokio::test]
    async fn test_gc_retries_the_removal_of_its_own_claim() {
        let faulty = Arc::new(FaultyGetStore::new());
        let s3: Arc<dyn object_store::ObjectStore> = Arc::clone(&faulty) as _;
        let path = ObjectPath::from("test/layer-claims/aa/7");
        s3.put(&path, vec![1u8].into()).await.unwrap();
        faulty.flaky_delete.lock().unwrap().push(("layer-claims".into(), 2));
        assert!(remove_own_claim(&s3, &path, 7).await, "two failures are retried");
        assert!(s3.head(&path).await.is_err(), "and the claim is gone");
        s3.put(&path, vec![1u8].into()).await.unwrap();
        faulty.fail_delete.lock().unwrap().push("layer-claims".into());
        assert!(!remove_own_claim(&s3, &path, 7).await, "a delete that never works gives up after the bound");
        assert!(s3.head(&path).await.is_ok());
    }

    /// A pack whose marker cannot be judged (the holder's manifest GET fails) is kept, and the pass counts it; red if the error reads as "no marker".
    #[tokio::test]
    async fn test_a_marker_that_cannot_be_judged_keeps_the_pack_and_shows_in_the_count() {
        let faulty = Arc::new(FaultyGetStore::new());
        let s3: Arc<dyn object_store::ObjectStore> = faulty.clone();
        let cs = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");
        let mut state = new_gc_state_for_test();
        let pack: PackId = 0x3737373737373737;
        cs.stream_chunk_pack(0, pack, one_block_pack(7), 4096, &owner("vmnew", 1)).await.unwrap();
        faulty.fail_on_get(&format!("test/exports/vm1/{}", crate::head::key_of("vmnew")));
        let report = reconcile_prefix_for_test(&cs, &mut state, Duration::ZERO, 100, false).await.unwrap();
        assert_eq!(report.packs_deleted(), 0, "an unjudgeable marker blocks the delete");
        assert!(report.markers_unreadable() >= 1, "the pass counts the pack it kept for that");
        assert!(list_all_packs(&cs).await.unwrap().contains(&(0, pack)));
    }

    /// A claim another collector left (it may still be running) blocks no collector and is not removed by one while its pass may still act
    /// (`stale_claim_reapable`; an old one is removed once its pack is gone, see the stale-claim test); it retires the key for writers.
    #[tokio::test]
    async fn test_another_collectors_claim_blocks_no_collector_and_is_not_removed() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let cs = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");
        let pack: PackId = 0x3434343434343434;
        cs.put_chunk_pack(0, pack, vec![0u8; 100]).await.unwrap();
        let other = (now_ms() - 60_000) << 16; // a live pass (its lease window is 15 min), not the token this pass takes
        cs.claim_pack(0, pack, other).await.unwrap();
        let mut state = new_gc_state_for_test();
        let report = reconcile_prefix_for_test(&cs, &mut state, Duration::ZERO, 100, false).await.unwrap();
        assert_eq!(report.packs_deleted(), 1, "an old claim of another token stops no collector");
        let claims = cs.list_claims(0, pack).await.unwrap();
        assert_eq!(claims.len(), 1, "the collector dropped only its own claim: {claims:?}");
        assert_eq!(claims[0].1, other, "another collector's claim is not removed while its pass may act");
        let (id, _) = cs.stream_chunk_pack(0, pack, one_block_pack(9), 4096, &owner("vm1", 1)).await.unwrap();
        assert_ne!(id, pack, "the claimed key stays retired for writers");
    }

    /// A pack claim that already stands under the pass's token (two passes holding one token) is refused: the pack is kept, the collision is
    /// counted, and the standing claim is neither overwritten nor deleted. (`mut_pack_claim_plain_put` overwrites it and deletes the pack.)
    #[tokio::test]
    async fn a_pack_claim_under_a_standing_token_keeps_the_pack_and_the_claim() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let cs = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");
        let pack: PackId = 0x4545454545454545;
        cs.put_chunk_pack(0, pack, vec![0u8; 100]).await.unwrap();
        // The next pass's lease token is 2^60 + 1 (the lease stands at 2^60, above any clock seed): a claim stands there already.
        const HIGH: u64 = 1 << 60;
        s3.put(&ObjectPath::from("test/exports/vm1/gc.lease"), format!("{HIGH} 0").into()).await.unwrap();
        let standing = cs.claim_path_for_test(0, pack, HIGH + 1);
        s3.put(&standing, vec![9u8].into()).await.unwrap();
        let mut state = new_gc_state_for_test();
        let report = reconcile_prefix_for_test(&cs, &mut state, Duration::ZERO, 100, false).await.unwrap();
        assert_eq!((report.packs_deleted(), report.token_collisions(), report.claims_failed()), (0, 1, 1), "the pack is kept and the collision counted");
        assert!(list_all_packs(&cs).await.unwrap().contains(&(0, pack)), "the pack stands");
        assert_eq!(s3.get(&standing).await.unwrap().bytes().await.unwrap().as_ref(), &[9u8], "the standing claim is untouched");
    }

    /// A pack claim that cannot be removed after the pass is counted and logged at error, whether the pack went or not (`mut_gc_claim_delete_uncounted`).
    #[tokio::test]
    async fn test_gc_counts_a_pack_claim_it_could_not_remove() {
        let faulty = Arc::new(FaultyGetStore::new());
        let s3: Arc<dyn object_store::ObjectStore> = Arc::clone(&faulty) as _;
        let cs = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");
        let pack: PackId = 0x5656565656565656;
        cs.put_chunk_pack(0, pack, vec![0u8; 100]).await.unwrap();
        faulty.fail_delete.lock().unwrap().push(".claim.".into());
        let mut state = new_gc_state_for_test();
        let report = reconcile_prefix_for_test(&cs, &mut state, Duration::ZERO, 100, false).await.unwrap();
        assert_eq!(report.packs_deleted(), 1, "the pack itself goes");
        assert_eq!(report.claims_undeleted(), 1, "its own claim could not be removed and the pass says so");
    }

    /// A pack the bulk DELETE does not confirm gone stays in the store, is counted (`pack_deletes_failed`) and is not reported as deleted, and
    /// its own claim STAYS (`claims_kept`): a request that may still land must not free the key, so a writer of the same bytes gets a fresh id.
    /// The pack that did go is deleted in the same batch and its claim is removed. The next pass reclaims the stayed pack. red under
    /// `mut_clear_claim_after_failed_delete` (kernel mutant; the real kernel is called here).
    #[tokio::test]
    async fn test_a_pack_the_bulk_delete_did_not_confirm_keeps_its_claim_and_is_reclaimed_next_pass() {
        let faulty = Arc::new(FaultyGetStore::new());
        let s3: Arc<dyn object_store::ObjectStore> = Arc::clone(&faulty) as _;
        let cs = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");
        let (a, b): (PackId, PackId) = (0x6767676767676701, 0x6767676767676702);
        // Real packs of one content (a writer re-uploading the same bytes under a key must find them verified), each with its marker: the
        // holder has no manifest and no definition, so the markers are reclaimable and the packs are unnamed.
        cs.stream_chunk_pack(0, a, one_block_pack(1), 4096, &owner("vm1", 1)).await.unwrap();
        cs.stream_chunk_pack(0, b, one_block_pack(1), 4096, &owner("vm1", 1)).await.unwrap();
        // The first matching delete is a pack's (the packs go before the claims): it fails, once.
        faulty.flaky_delete.lock().unwrap().push(("$.pack".into(), 1));
        let mut state = new_gc_state_for_test();
        let report = reconcile_prefix_for_test(&cs, &mut state, Duration::ZERO, 100, false).await.unwrap();
        assert_eq!((report.packs_deleted(), report.pack_deletes_failed(), report.claims_kept()), (1, 1, 1), "one pack went, one is counted and kept");
        assert_eq!(report.claims_undeleted(), 0);
        let left = list_all_packs(&cs).await.unwrap();
        assert_eq!(left.len(), 1, "the unconfirmed pack stays in the store");
        let &(_, stayed) = left.iter().next().unwrap();
        let gone = if stayed == a { b } else { a };
        assert_eq!(cs.list_claims(0, stayed).await.unwrap().len(), 1, "the unconfirmed pack keeps its claim");
        assert!(cs.list_claims(0, gone).await.unwrap().is_empty(), "the confirmed pack's claim is removed");
        let (id, _) = cs.stream_chunk_pack(0, stayed, one_block_pack(1), 4096, &owner("vm9", 1)).await.unwrap();
        assert_ne!(id, stayed, "a writer does not reuse a key whose DELETE may still land");
        // The kept claim's pass is long over: its token is from `LEASE_TTL + margin` ago and more (a fresh one is judged in the next test).
        let (kept_path, _) = cs.list_claims(0, stayed).await.unwrap().remove(0);
        s3.delete(&kept_path).await.unwrap();
        let old_token = (now_ms() - 3_000_000) << 16;
        let old_path = cs.claim_path_for_test(0, stayed, old_token);
        s3.put(&old_path, old_token.to_string().into()).await.unwrap();
        let report = reconcile_prefix_for_test(&cs, &mut state, Duration::ZERO, 100, false).await.unwrap();
        // The stayed pack, and the writer's fresh-id copy (its holder has no manifest and no definition: its marker is reclaimable).
        assert_eq!((report.packs_deleted(), report.pack_deletes_failed()), (2, 0), "the next pass reclaims it");
        assert!(!list_all_packs(&cs).await.unwrap().contains(&(0, stayed)));
        assert_eq!(report.stale_claims_removed(), 1, "the earlier pass's claim is counted as removed");
        assert!(cs.list_claims(0, stayed).await.unwrap().is_empty(), "the earlier pass's claim goes once its pack is confirmed gone: no leak");
    }

    /// A claim of an earlier pass is removed only when its pack is gone AND its pass is over (`gc_liveness::stale_claim_reapable`): a claim on a
    /// pack that stands stays however old, and a claim on a gone pack stays while its pass may still act. red under
    /// `mut_reap_claim_pack_present` and `mut_reap_claim_unexpired`.
    #[tokio::test]
    async fn test_an_earlier_passs_claim_goes_only_with_its_pack_gone_and_its_pass_over() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let cs = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");
        let live: PackId = 0x7171717171717101;
        cs.put_chunk_pack(0, live, vec![0u8; 100]).await.unwrap();
        let mut vm = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        vm.append_pack(0, crate::block::pack_ref::PackRef::Chunk(live), None);
        cs.put_manifest("vm1", vm.serialize().unwrap(), None).await.unwrap();
        let (gone_old, gone_fresh): (PackId, PackId) = (0x7171717171717102, 0x7171717171717103);
        let old_token = (now_ms() - 3_000_000) << 16;
        let fresh_token = now_ms() << 16;
        for (pack, token) in [(live, old_token), (gone_old, old_token), (gone_fresh, fresh_token)] {
            s3.put(&cs.claim_path_for_test(0, pack, token), token.to_string().into()).await.unwrap();
        }
        let mut state = new_gc_state_for_test();
        let report = reconcile_prefix_for_test(&cs, &mut state, Duration::ZERO, 100, false).await.unwrap();
        assert_eq!(report.stale_claims_removed(), 1);
        assert_eq!(cs.list_claims(0, live).await.unwrap().len(), 1, "the pack stands: its claim stays however old");
        assert!(cs.list_claims(0, gone_old).await.unwrap().is_empty(), "pack gone, pass over: removed");
        assert_eq!(cs.list_claims(0, gone_fresh).await.unwrap().len(), 1, "its pass may still act: the claim stays");
    }

    /// The circuit breaker opens after the second scan: the DELETE is not sent, so nothing of the pack is in flight. Its claim is cleared
    /// (`claim_fate`: NotSent), `Deletes not sent` is counted, the error is logged, and the pack stays for the next pass. Red if the pack is deleted
    /// (a send past an open circuit) or if the claim is kept (a stranded claim for a delete that never went).
    #[tokio::test]
    async fn test_an_open_circuit_sends_no_delete_clears_the_claims_and_counts_it() {
        use crate::circuit_breaker::{CircuitBreaker, CircuitBreakerConfig};
        let faulty = Arc::new(FaultyGetStore::new());
        let s3: Arc<dyn object_store::ObjectStore> = Arc::clone(&faulty) as _;
        let cb = Arc::new(CircuitBreaker::new(CircuitBreakerConfig::consecutive(100)));
        let cs = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1").with_circuit_breaker(Arc::clone(&cb));
        let pack: PackId = 0x6969696969696901;
        cs.put_chunk_pack(0, pack, vec![0u8; 100]).await.unwrap();
        let vm = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        cs.put_manifest("vm1", vm.serialize().unwrap(), None).await.unwrap();
        // The pass reads its own record after the second scan, before any delete (`PassRecord::stands`): the circuit opens right after that read.
        *faulty.open_circuit_after_get.lock().unwrap() = Some(("gc.pass".into(), 1, Arc::clone(&cb)));
        let logs = Arc::new(Mutex::new(Vec::<u8>::new()));
        #[derive(Clone)]
        struct Sink(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Sink {
            fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(b);
                Ok(b.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Sink {
            type Writer = Sink;
            fn make_writer(&'a self) -> Sink {
                self.clone()
            }
        }
        let guard = tracing::subscriber::set_default(tracing_subscriber::fmt().with_writer(Sink(Arc::clone(&logs))).with_ansi(false).finish());
        let mut state = new_gc_state_for_test();
        let report = reconcile_prefix_for_test(&cs, &mut state, Duration::ZERO, 100, false).await.unwrap();
        drop(guard);
        assert_eq!(report.packs_deleted(), 0, "no delete was sent past an open circuit");
        assert_eq!(report.deletes_not_sent(), 1, "the unsent delete is counted");
        assert_eq!((report.claims_kept(), report.pack_deletes_failed()), (0, 0), "nothing was in flight: not a failed delete, no claim kept");
        assert!(cs.list_claims(0, pack).await.unwrap().is_empty(), "the claim of a delete that never went is cleared");
        assert!(list_all_packs(&cs).await.unwrap().contains(&(0, pack)), "the pack stays for the next pass");
        let text = String::from_utf8(logs.lock().unwrap().clone()).unwrap();
        assert!(text.contains("ERROR") && text.contains("delete not sent"), "the error is logged: {text}");
    }

    /// One pass reclaims every unnamed pack in one bulk DELETE and spares the pack a manifest names: the batch carries only the packs decided
    /// `Delete`, and every own claim is gone after it.
    #[tokio::test]
    async fn test_a_bulk_delete_reclaims_every_unnamed_pack_and_spares_the_named_one() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let cs = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");
        let live: PackId = 0x6868686868686800;
        let mut vm = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        vm.append_pack(0, crate::block::pack_ref::PackRef::Chunk(live), None);
        cs.put_chunk_pack(0, live, vec![0u8; 100]).await.unwrap();
        cs.put_manifest("vm1", vm.serialize().unwrap(), None).await.unwrap();
        let dead: Vec<PackId> = (1..=20).map(|i| 0x6868686868686800 + i).collect();
        for &d in &dead {
            cs.put_chunk_pack((d % 4) as u32, d, vec![0u8; 100]).await.unwrap();
        }
        let mut state = new_gc_state_for_test();
        let report = reconcile_prefix_for_test(&cs, &mut state, Duration::ZERO, 100, false).await.unwrap();
        assert_eq!((report.packs_deleted(), report.pack_deletes_failed(), report.claims_undeleted()), (20, 0, 0));
        assert_eq!(list_all_packs(&cs).await.unwrap(), HashSet::from([(0, live)]), "the named pack stays");
        for &d in &dead {
            assert!(cs.list_claims((d % 4) as u32, d).await.unwrap().is_empty(), "no claim left behind");
        }
    }

    /// A claim whose PUT landed and was re-sent by the client (so the store answered "already exists") is the pass's own: the layer and the
    /// blob are collected, nothing is counted as a collision, and the claim is removed (`mut_claim_own_landed_refused`).
    #[tokio::test]
    async fn test_gc_holds_a_claim_that_landed_under_a_retried_put() {
        use crate::oci::blob_pool::blob_key;
        use crate::oci::layer_store::{ensure_layer_stored, put_image_descriptor, ImageDescriptor};
        let faulty = Arc::new(FaultyGetStore::new());
        let s3: Arc<dyn object_store::ObjectStore> = Arc::clone(&faulty) as _;
        let db = "test";
        let orphan = format!("sha256:{}", "dd".repeat(32));
        let mut b = tar::Builder::new(Vec::new());
        let mut h = tar::Header::new_gnu();
        h.set_path("f").unwrap();
        h.set_size(4);
        h.set_mode(0o644);
        h.set_entry_type(tar::EntryType::Regular);
        h.set_cksum();
        b.append(&h, &b"abcd"[..]).unwrap();
        ensure_layer_stored(&s3, db, &orphan, std::io::Cursor::new(b.into_inner().unwrap()), crate::block::content_store::test_cond_delete(&s3)).await.unwrap();
        put_image_descriptor(&s3, db, "img", &ImageDescriptor { image_ref: "i".into(), config_digest: "sha256:c".into(), layers: vec![], layer_sizes: vec![] })
            .await
            .unwrap();
        let budget = AtomicUsize::new(100);
        let mut state = GcState::default();
        let (delta, _) = reconcile_layers(&s3, db, &state, Duration::ZERO, &budget, false, &CancellationToken::new()).await.unwrap();
        state.apply_delta(delta);
        faulty.land_resent.lock().unwrap().push("layer-claims".into());
        let (_, stats) = reconcile_layers(&s3, db, &state, Duration::ZERO, &budget, false, &CancellationToken::new()).await.unwrap();
        assert_eq!((stats.layers_deleted, stats.token_collisions, stats.claims_failed, stats.claims_undeleted), (1, 0, 0, 0), "the layer goes, no collision");
        assert!(s3.list(Some(&ObjectPath::from(format!("{db}/layer-claims/")))).next().await.is_none(), "the claim that landed was removed, not left to leak");

        let oci = "test/exports/pfx/oci";
        s3.put(&ObjectPath::from(blob_key(oci, "orphan")), vec![1u8].into()).await.unwrap();
        s3.put(&ObjectPath::from(blob_key(oci, "cfg")), vec![1u8].into()).await.unwrap();
        s3.put(&ObjectPath::from(format!("{oci}/manifests/latest")), br#"{"schemaVersion":2,"config":{"digest":"sha256:cfg","size":1},"layers":[]}"#.to_vec().into())
            .await
            .unwrap();
        faulty.land_resent.lock().unwrap().push("/claims/".into());
        let (_, stats) = reconcile_oci_blobs(&s3, "test/exports/pfx", &GcState::default(), Duration::ZERO, &AtomicUsize::new(100), false, &CancellationToken::new()).await.unwrap();
        assert_eq!((stats.oci_blobs_deleted, stats.token_collisions, stats.claims_failed, stats.claims_undeleted), (1, 0, 0, 0));
        assert!(s3.list(Some(&ObjectPath::from(format!("{oci}/claims/")))).next().await.is_none(), "no blob claim is left");
    }

    /// Every manifest the collector decodes from raw store bytes goes through `deserialize_stored` (a promoted base ends in a trailer the plain decoder
    /// refuses): the only plain decodes left read `get_manifest` output (already split) and a head's body.
    #[test]
    fn raw_store_bytes_are_decoded_with_the_trailer_taken_off() {
        let prod = |src: &'static str| src.split("#[cfg(test)]\nmod tests").next().unwrap();
        assert_eq!(prod(include_str!("gc.rs")).matches("VolumeManifest::deserialize(").count(), 2, "gc.rs: a raw object decode must be deserialize_stored");
        assert!(prod(include_str!("gc.rs")).contains("VolumeManifest::deserialize(&data) {\n                            Ok(vm) => (Some((vm.generation"), "the one over get_manifest output");
        assert_eq!(prod(include_str!("gc/pass.rs")).matches("VolumeManifest::deserialize(").count(), 1, "pass.rs: only the head body decodes plain");
        assert!(prod(include_str!("gc/pass.rs")).contains("VolumeManifest::deserialize(&r.body.manifest)"));
    }

    /// Collector tokens are unique and rising, so claim keys of different collectors never collide.
    #[tokio::test]
    async fn test_collector_tokens_are_unique() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let a = acquire_lease(&s3, "test/exports/vm1/gc.lease", now_ms()).await.unwrap().0;
        let b = acquire_lease(&s3, "test/exports/vm1/gc.lease", now_ms()).await.unwrap().0;
        assert!(b > a);
    }

    /// A crashed bless's markers are reclaimed once a later bless of the base has published a manifest with a higher token.
    #[tokio::test]
    async fn test_a_crashed_blesss_markers_are_superseded_by_the_next_bless() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let cs = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");
        let pack: PackId = 0x3737373737373737;
        cs.stream_chunk_pack(0, pack, one_block_pack(7), 4096, &owner("bases/x", 3)).await.unwrap();
        let mut state = new_gc_state_for_test();
        let report = reconcile_prefix_for_test(&cs, &mut state, Duration::ZERO, 100, false).await.unwrap();
        assert_eq!(report.packs_deleted(), 0, "the crashed bless might still publish");
        let mut vm = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        vm.generation = 4; // a later bless of the base published
        cs.put_manifest("bases/x", vm.serialize().unwrap(), None).await.unwrap();
        let report = reconcile_prefix_for_test(&cs, &mut state, Duration::ZERO, 100, false).await.unwrap();
        assert_eq!(report.packs_deleted(), 1, "its token is superseded: the pack and the marker go");
        assert!(cs.list_markers(0, pack).await.unwrap().is_empty());
    }

    /// A bless scratch cache's marker (`bless-oci-{name}`: no definition, no manifest until its first flush publishes) stands on a pack the
    /// collector marked dead long before: the schedule that deleted a pack a bless was about to publish. Pass 1 marks the pack; the bless
    /// dedups against it and writes its marker; pass 2 claims it and lists the marker: it blocks (`holder_of` is Scratch). The scratch then
    /// publishes its manifest naming the pack, and a third pass keeps the pack as named. Red under `mut_scratch_marker_reclaimable`.
    #[tokio::test]
    async fn test_a_bless_scratchs_marker_blocks_the_delete_of_a_pack_marked_dead_before_it() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let cs = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");
        let pack: PackId = 0x4040404040404040;
        // The pack is unnamed and was marked dead 25 h ago; the grace is the default 24 h.
        cs.stream_chunk_pack(0, pack, one_block_pack(10), 4096, &owner("vm9", 1)).await.unwrap();
        // The upload's own markers, licensed as a superseded holder's (a newer stamp on the volume): they go so the pack's first pass sees none.
        let markers: Vec<Reclaim<ObjectPath>> = cs.list_markers(0, pack).await.unwrap().into_iter().filter_map(|(k, _)| Reclaim::marker(k, Some((9, 9)), Holder::Volume, Def::Found, (1, 1), now_ms())).collect();
        assert!(cs.delete_reclaimable_markers(&markers).await.is_empty());
        let mut state = new_gc_state_for_test();
        let grace = Duration::from_secs(24 * 3600);
        inject_dead_pack_for_test(&mut state, 0, pack, Utc::now() - chrono::Duration::hours(25));
        // The bless dedups against the marked pack: its marker lands under the scratch's name.
        for scratch in ["bless-oci-img", "bless-erofs-img"] {
            // A live bless's token: taken now (a token is `now_ms << 16 | n`), so its bless may still publish.
            let (again, _) = cs.stream_chunk_pack(0, pack, one_block_pack(10), 4096, &owner(scratch, now_ms() << 16)).await.unwrap();
            assert_eq!(again, pack, "a dedup hit: the same pack");
        }
        assert_eq!(cs.list_markers(0, pack).await.unwrap().len(), 2);
        let report = reconcile_prefix_for_test(&cs, &mut state, grace, 100, false).await.unwrap();
        assert_eq!(report.packs_deleted(), 0, "the scratch has not published: its pack stays");
        assert!(list_all_packs(&cs).await.unwrap().contains(&(0, pack)));
        assert_eq!(cs.list_markers(0, pack).await.unwrap().len(), 2, "its markers stay");
        // The scratch publishes a manifest naming the pack (its markers are released by the publish); the pack is named, so it stays.
        let mut vm = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        vm.append_pack(0, crate::block::pack_ref::PackRef::Chunk(pack), None);
        cs.put_manifest("bless-oci-img", vm.serialize().unwrap(), None).await.unwrap();
        let report = reconcile_prefix_for_test(&cs, &mut state, grace, 100, false).await.unwrap();
        assert_eq!(report.packs_deleted(), 0);
        assert!(list_all_packs(&cs).await.unwrap().contains(&(0, pack)), "the base copied from the scratch names a pack that exists");
    }

    /// A bless that crashed mid-scratch (its markers pending in a store that died with it, no manifest, no head) pins its pack until the collector
    /// decides its bless is dead: its token (`now_ms << 16 | n`) is older than `SCRATCH_MARKER_TTL_MS` + `REAP_MARGIN_MS`. A younger one (a live
    /// bless) keeps blocking. red under `mut_scratch_reclaim_unexpired` (a live bless's marker is reclaimed) and `mut_scratch_marker_reclaimable`.
    #[tokio::test]
    async fn a_crashed_bless_scratch_marker_is_reclaimed_once_its_token_is_dead() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let cs = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");
        let (live, dead): (PackId, PackId) = (0x4a4a4a4a4a4a4a4a, 0x4b4b4b4b4b4b4b4b);
        let ttl = gc_liveness::SCRATCH_MARKER_TTL_MS + gc_liveness::REAP_MARGIN_MS;
        let (g_live, l) = gc_liveness::scratch_token(((now_ms() - 60_000) << 16) | 1);
        let (g_dead, _) = gc_liveness::scratch_token(((now_ms() - ttl - 60_000) << 16) | 1);
        // Two blesses crashed: one a minute ago (it may be the live one), one past the TTL. The crash is the missing `end_scratch`.
        let live_owner = crate::block::content_store::PublishOwner::new("bless-oci-live", g_live, l);
        let dead_owner = crate::block::content_store::PublishOwner::new("bless-oci-dead", g_dead, l);
        cs.stream_chunk_pack(0, live, one_block_pack(15), 4096, &live_owner).await.unwrap();
        cs.stream_chunk_pack(0, dead, one_block_pack(16), 4096, &dead_owner).await.unwrap();
        let mut state = new_gc_state_for_test();
        let mut deleted = 0;
        for _ in 0..3 {
            deleted += reconcile_prefix_for_test(&cs, &mut state, Duration::ZERO, 100, false).await.unwrap().packs_deleted();
        }
        assert_eq!(deleted, 1, "only the dead bless's pack is collected");
        let packs = list_all_packs(&cs).await.unwrap();
        assert!(packs.contains(&(0, live)), "a bless that may still publish keeps its pack");
        assert!(!packs.contains(&(0, dead)), "a crashed bless's pack stops being pinned");
        assert_eq!(cs.list_markers(0, live).await.unwrap().len(), 1);
    }

    /// The reap order that closes the late base PUT: a dead bless's claim on its base name is deleted BEFORE its marker is reclaimed and its pack
    /// deleted, so the PUT the bless may still have in flight (`If-Match` on the claim) is refused. A live bless's claim, marker and pack stay. A claim
    /// that cannot be deleted keeps the marker and the pack (fail closed, counted).
    #[tokio::test]
    async fn a_dead_blesss_claim_is_deleted_before_its_marker_and_a_live_one_is_left() {
        use crate::block::content_store::PublishOwner;
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let cs = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");
        let (live, dead): (PackId, PackId) = (0x5a5a5a5a5a5a5a5a, 0x5b5b5b5b5b5b5b5b);
        let ttl = gc_liveness::SCRATCH_MARKER_TTL_MS + gc_liveness::REAP_MARGIN_MS;
        let (g_live, l) = gc_liveness::scratch_token(((now_ms() - 60_000) << 16) | 1);
        let (g_dead, _) = gc_liveness::scratch_token(((now_ms() - ttl - 60_000) << 16) | 1);
        cs.claim_base("bases/live", g_live).await.unwrap();
        cs.claim_base("bases/dead", g_dead).await.unwrap();
        cs.stream_chunk_pack(0, live, one_block_pack(25), 4096, &PublishOwner::new("bless-oci-live", g_live, l)).await.unwrap();
        cs.stream_chunk_pack(0, dead, one_block_pack(26), 4096, &PublishOwner::new("bless-oci-dead", g_dead, l)).await.unwrap();
        let mut state = new_gc_state_for_test();
        let mut deleted = 0;
        for _ in 0..3 {
            deleted += reconcile_prefix_for_test(&cs, &mut state, Duration::ZERO, 100, false).await.unwrap().packs_deleted();
        }
        assert_eq!(deleted, 1, "only the dead bless's pack is collected");
        assert!(cs.get_bless_slot("bases/dead").await.unwrap().is_none(), "the dead bless's claim was deleted with its marker");
        assert!(cs.get_bless_slot("bases/live").await.unwrap().is_some(), "a live bless keeps its claim");
        assert_eq!(cs.list_markers(0, live).await.unwrap().len(), 1);
        // The late PUT of the dead bless, were it still in flight, is refused: its claim is gone.
        assert!(cs.publish_base_as("bases/dead", VolumeManifest::new(1 << 20, 4096).serialize().unwrap(), Some(g_dead)).await.is_err());
        assert!(cs.get_manifest("bases/dead").await.unwrap().is_none());
    }

    /// A claim the collector cannot delete (its conditional DELETE fails) keeps the dead bless's marker and pack, counted: the claim goes first or
    /// nothing does.
    #[tokio::test]
    async fn a_claim_that_cannot_be_deleted_keeps_the_marker_and_the_pack() {
        use crate::block::content_store::PublishOwner;
        struct NoDelete;
        #[async_trait::async_trait]
        impl crate::metastore::CondDelete for NoDelete {
            async fn delete_if_match(&self, _: &ObjectPath, _: &str) -> std::result::Result<bool, String> {
                Err("the store refused".into())
            }
        }
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let cs = ContentStore::new(Arc::clone(&s3), "test/exports/vm1", Arc::new(NoDelete));
        let dead: PackId = 0x5c5c5c5c5c5c5c5c;
        let ttl = gc_liveness::SCRATCH_MARKER_TTL_MS + gc_liveness::REAP_MARGIN_MS;
        let (g_dead, l) = gc_liveness::scratch_token(((now_ms() - ttl - 60_000) << 16) | 1);
        cs.claim_base("bases/dead", g_dead).await.unwrap();
        cs.stream_chunk_pack(0, dead, one_block_pack(27), 4096, &PublishOwner::new("bless-oci-dead", g_dead, l)).await.unwrap();
        let mut state = new_gc_state_for_test();
        for _ in 0..3 {
            let report = reconcile_prefix_for_test(&cs, &mut state, Duration::ZERO, 100, false).await.unwrap();
            assert_eq!(report.packs_deleted(), 0, "the pack goes only after the claim");
        }
        assert!(list_all_packs(&cs).await.unwrap().contains(&(0, dead)));
        assert_eq!(cs.list_markers(0, dead).await.unwrap().len(), 1, "the marker stays while its claim stands");
        assert!(cs.get_bless_slot("bases/dead").await.unwrap().is_some());
        assert_eq!(reap_stale_base_claims_at(&cs, now_ms()).await, (0, 1), "the sweep counts it too");
    }

    /// A crashed bless that uploaded nothing leaves a claim and no marker: the sweep deletes it once the bless is dead (`claim_reapable`) and leaves a
    /// live bless's, and a published base is never touched.
    #[tokio::test]
    async fn the_sweep_reaps_a_dead_blesss_claim_and_nothing_else() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let cs = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");
        let ttl = gc_liveness::SCRATCH_MARKER_TTL_MS + gc_liveness::REAP_MARGIN_MS;
        let dead = ((now_ms() - ttl - 60_000) << 16) | 1;
        let live = ((now_ms() - 60_000) << 16) | 2;
        let just_inside = ((now_ms() - gc_liveness::SCRATCH_MARKER_TTL_MS - 1_000) << 16) | 3;
        cs.claim_base("bases/dead", dead).await.unwrap();
        cs.claim_base("bases/live", live).await.unwrap();
        cs.claim_base("bases/inside", just_inside).await.unwrap();
        cs.claim_base("bases/pub", live).await.unwrap();
        cs.publish_base_as("bases/pub", VolumeManifest::new(1 << 20, 4096).serialize().unwrap(), Some(live)).await.unwrap();
        assert_eq!(reap_stale_base_claims_at(&cs, now_ms()).await, (1, 0));
        assert!(cs.get_bless_slot("bases/dead").await.unwrap().is_none());
        assert!(cs.get_bless_slot("bases/live").await.unwrap().is_some());
        assert!(cs.get_bless_slot("bases/inside").await.unwrap().is_some(), "past the TTL but inside the margin: its bless may still publish");
        assert!(cs.get_manifest("bases/pub").await.unwrap().is_some());
        assert_eq!(reap_stale_base_claims_at(&cs, now_ms()).await, (0, 0), "idempotent");
    }

    /// A claim is a root that names nothing: the collector's scans read it (no parse error, no endless relist) and keep every pack a base names.
    #[tokio::test]
    async fn a_claim_does_not_stop_a_pass() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let cs = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");
        let pack: PackId = 0x5d5d5d5d5d5d5d5d;
        cs.claim_base("bases/pending", ((now_ms() - 60_000) << 16) | 1).await.unwrap();
        cs.stream_chunk_pack(0, pack, one_block_pack(28), 4096, &owner("bases/real", 1)).await.unwrap();
        let mut vm = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        vm.append_pack(0, crate::block::pack_ref::PackRef::Chunk(pack), None);
        cs.put_manifest("bases/real", vm.serialize().unwrap(), None).await.unwrap();
        let mut state = new_gc_state_for_test();
        for _ in 0..3 {
            let report = reconcile_prefix_for_test(&cs, &mut state, Duration::ZERO, 100, false).await.unwrap();
            assert_eq!(report.manifest_errors(), 0, "a claim is not an unparsable manifest");
            assert_eq!(report.packs_deleted(), 0);
        }
        assert!(list_all_packs(&cs).await.unwrap().contains(&(0, pack)), "the base's pack is kept");
        assert!(cs.get_bless_slot("bases/pending").await.unwrap().is_some(), "a live bless's claim is not touched");
    }

    /// A conditional DELETE of the shape production passes (`S3Delete`): the version compare and the delete are one call, here over a store of this
    /// test's own, not the test-utils stand-in. Built by hand, so the stores below go through [`ContentStore::new`] exactly as the daemon's do.
    struct HandCd {
        store: Arc<dyn object_store::ObjectStore>,
        /// Run once, before the compare: a writer landing between the read and the delete.
        before: parking_lot::Mutex<Option<(ObjectPath, Vec<u8>)>>,
    }
    #[async_trait::async_trait]
    impl crate::metastore::CondDelete for HandCd {
        async fn delete_if_match(&self, key: &ObjectPath, etag: &str) -> std::result::Result<bool, String> {
            let landing = self.before.lock().take();
            if let Some((k, body)) = landing {
                self.store.put(&k, body.into()).await.map_err(|e| e.to_string())?;
            }
            match self.store.head(key).await {
                Err(object_store::Error::NotFound { .. }) => Ok(true),
                Err(e) => Err(e.to_string()),
                Ok(m) if m.e_tag.as_deref() == Some(etag) => self.store.delete(key).await.map(|()| true).map_err(|e| e.to_string()),
                Ok(_) => Ok(false),
            }
        }
    }

    /// The collector's entry (`gc_orchestrate`) builds its stores with the conditional DELETE it is given, and a dead bless's claim goes through it:
    /// the claim is reaped, the pass does not fail. (Before the constructor took the DELETE, a production build had none, so the claim could never be
    /// dropped and every pass failed.)
    #[tokio::test]
    async fn the_collector_entry_reaps_a_dead_blesss_claim_through_the_constructor_it_is_given() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let cd: Arc<dyn crate::metastore::CondDelete> = Arc::new(HandCd { store: Arc::clone(&s3), before: parking_lot::Mutex::new(None) });
        let cs = ContentStore::new(Arc::clone(&s3), "test/exports/vm1", Arc::clone(&cd));
        let ttl = gc_liveness::SCRATCH_MARKER_TTL_MS + gc_liveness::REAP_MARGIN_MS;
        cs.claim_base("bases/dead", ((now_ms() - ttl - 60_000) << 16) | 1).await.unwrap();
        cs.claim_base("bases/live", ((now_ms() - 60_000) << 16) | 2).await.unwrap();
        let stats = gc_orchestrate(&s3, "test", Duration::ZERO, 100, false, None, None, &[], &cd, &test_collector(), &CancellationToken::new()).await.unwrap();
        assert_eq!((stats.base_claims_reaped, stats.base_claims_failed), (1, 0));
        assert!(cs.get_bless_slot("bases/dead").await.unwrap().is_none());
        assert!(cs.get_bless_slot("bases/live").await.unwrap().is_some());
    }

    /// The operator's abandon runs only when no collector pass can still act: a lease that has not expired (by the margin) fails it before it
    /// deletes anything (the claim and the marker stay); once the lease is past, the same call goes through. Red under `mut_abandon_ignores_lease`.
    #[tokio::test]
    async fn an_abandon_refuses_while_a_collector_lease_stands() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let cd = crate::block::content_store::test_cond_delete(&s3);
        let cs = ContentStore::new(Arc::clone(&s3), "test/exports/vm1", Arc::clone(&cd));
        cs.claim_base("bases/x", ((now_ms() - 60_000) << 16) | 1).await.unwrap();
        let lease = ObjectPath::from("test/exports/vm1/gc.lease");
        s3.put(&lease, format!("7 {}", now_ms() + 600_000).into()).await.unwrap();
        let err = abandon_bless_markers(&s3, "test", "x", &cd).await.expect_err("a live lease refuses the abandon");
        assert!(err.to_string().contains("lease has not expired"), "{err:#}");
        assert!(cs.get_bless_slot("bases/x").await.unwrap().is_some(), "nothing was deleted");
        // Expired, but inside the reap margin: a step may have started before the expiry, so still refused.
        s3.put(&lease, format!("7 {}", now_ms() - 60_000).into()).await.unwrap();
        abandon_bless_markers(&s3, "test", "x", &cd).await.expect_err("inside the margin");
        s3.put(&lease, format!("7 {}", now_ms() - gc_liveness::REAP_MARGIN_MS - 1).into()).await.unwrap();
        assert_eq!(abandon_bless_markers(&s3, "test", "x", &cd).await.unwrap(), (1, 0), "an expired lease licenses it");
        assert!(cs.get_bless_slot("bases/x").await.unwrap().is_none());
    }

    /// BUG 28: an empty or garbled `gc.lease` parsed as `(0, 0)` (expired), so the abandon deleted markers while a collector might be live.
    /// An unparseable lease now fails the call before anything is deleted; the legacy `{token}` form still reads as expired.
    #[tokio::test]
    async fn bug_repro_abandon_refuses_a_corrupt_lease() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let cd = crate::block::content_store::test_cond_delete(&s3);
        let cs = ContentStore::new(Arc::clone(&s3), "test/exports/vm1", Arc::clone(&cd));
        cs.claim_base("bases/x", ((now_ms() - 60_000) << 16) | 1).await.unwrap();
        let lease = ObjectPath::from("test/exports/vm1/gc.lease");
        for bad in ["", "garbage", "7 soon", "7 1 2"] {
            s3.put(&lease, bad.to_string().into()).await.unwrap();
            let err = abandon_bless_markers(&s3, "test", "x", &cd).await.expect_err("a corrupt lease refuses");
            assert!(format!("{err:#}").contains("lease"), "{bad:?}: {err:#}");
            assert!(cs.get_bless_slot("bases/x").await.unwrap().is_some(), "{bad:?}: nothing was deleted");
        }
        s3.put(&lease, "7".to_string().into()).await.unwrap();
        assert_eq!(abandon_bless_markers(&s3, "test", "x", &cd).await.unwrap(), (1, 0), "the legacy `{{token}}` lease is expired");
    }

    /// BUG 30: the layer collector holds `{db}/gc.layers.lease` (never a prefix's `gc.lease`), and the abandon read only the latter, so with every
    /// pack lease expired it deleted a LIVE layer collector's claim from under it (a bless could then revive the layer being deleted). The blob
    /// collector's `{prefix}/gc.oci.lease` was likewise unread. Either live lease now refuses the abandon before any delete. Red under
    /// `mut_abandon_skips_blob_and_layer_leases`.
    #[tokio::test]
    async fn bug_repro_abandon_refuses_while_a_layer_or_blob_collector_lease_stands() {
        use crate::oci::layer_store::layer_claim_key;
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let cd = crate::block::content_store::test_cond_delete(&s3);
        // A prefix exists, its pack collector long gone.
        s3.put(&ObjectPath::from("test/exports/vm1/gc.lease"), format!("7 {}", now_ms() - gc_liveness::REAP_MARGIN_MS - 1).into()).await.unwrap();
        let layer = format!("sha256:{}", "ee".repeat(32));
        let claim = ObjectPath::from(layer_claim_key("test", &layer, 4));
        s3.put(&claim, object_store::PutPayload::from_static(b"4")).await.unwrap();
        for lease in ["test/gc.layers.lease", "test/exports/vm1/gc.oci.lease"] {
            let key = ObjectPath::from(lease);
            s3.put(&key, format!("9 {}", now_ms() + 600_000).into()).await.unwrap();
            let err = abandon_bless_markers(&s3, "test", "img", &cd).await.expect_err("a live layer or blob collector refuses the abandon");
            assert!(err.to_string().contains("lease has not expired"), "{lease}: {err:#}");
            assert!(s3.head(&claim).await.is_ok(), "{lease}: the live collector's claim was not deleted");
            s3.put(&key, format!("9 {}", now_ms() - gc_liveness::REAP_MARGIN_MS - 1).into()).await.unwrap();
        }
        abandon_bless_markers(&s3, "test", "img", &cd).await.unwrap();
        assert!(s3.head(&claim).await.is_err(), "once every lease is past, the abandoned claim goes");
    }

    /// BUG 31b: the abandon dropped the base's bless claim (`bases/{base}`, `If-Match`) without reading the bless's own lease
    /// `{db}/bless-lease/bases/{base}`, so a bless inside its lease lost its claim. A live bless lease now refuses the abandon before any delete;
    /// once it is past by the margin the claim goes. red under `mut_abandon_skips_bless_lease` and `mut_quiet_skips_bless`.
    #[tokio::test]
    async fn bug_repro_abandon_refuses_while_the_bless_lease_stands() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let cd = crate::block::content_store::test_cond_delete(&s3);
        let cs = ContentStore::new(Arc::clone(&s3), "test/exports/vm1", Arc::clone(&cd));
        cs.claim_base("bases/x", ((now_ms() - 60_000) << 16) | 1).await.unwrap();
        let lease = ObjectPath::from("test/bless-lease/bases/x");
        s3.put(&lease, format!("9 {}", now_ms() + 600_000).into()).await.unwrap();
        let err = abandon_bless_markers(&s3, "test", "x", &cd).await.expect_err("a live bless lease refuses the abandon");
        assert!(err.to_string().contains("lease has not expired"), "{err:#}");
        assert!(cs.get_bless_slot("bases/x").await.unwrap().is_some(), "the live bless kept its claim");
        s3.put(&lease, format!("9 {}", now_ms() - gc_liveness::REAP_MARGIN_MS - 1).into()).await.unwrap();
        assert_eq!(abandon_bless_markers(&s3, "test", "x", &cd).await.unwrap(), (1, 0), "past the margin, the claim goes");
    }

    /// BUG 31: the layer and blob passes took their lease once and never re-checked its expiry, so a pass running past it kept claiming and
    /// deleting after another collector could hold the lease. With a lease that cannot cover a step each pass now claims and deletes nothing, counts it
    /// (`claims_expired`) and leaves the layer and blob for the next pass, which (lease covering a step) reclaims them. Red under `mut_layer_blob_unfenced`.
    #[tokio::test]
    async fn bug_repro_layer_and_blob_passes_stop_at_their_lease_expiry() {
        use crate::oci::layer_store::layer_base_path;
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let db = "test";
        let layer = format!("sha256:{}", "dd".repeat(32));
        s3.put(&ObjectPath::from(format!("{}/m", layer_base_path(db, &layer))), object_store::PutPayload::from_static(b"x")).await.unwrap();
        let blob = ObjectPath::from(crate::oci::blob_pool::blob_key("test/exports/pfx/oci", "orphan"));
        s3.put(&blob, object_store::PutPayload::from_static(b"1")).await.unwrap();
        let mut state = GcState::default();
        state.dead_layers.insert(digest_hex(&layer).to_string(), (Utc::now() - chrono::Duration::hours(48)).to_rfc3339());
        let budget = AtomicUsize::new(100);
        LEASE_TTL_OVERRIDE_MS.with(|c| c.set(Some(1000)));
        let layers = reconcile_layers(&s3, db, &state, Duration::ZERO, &budget, false, &CancellationToken::new()).await;
        let blobs = reconcile_oci_blobs(&s3, "test/exports/pfx", &GcState::default(), Duration::ZERO, &budget, false, &CancellationToken::new()).await;
        LEASE_TTL_OVERRIDE_MS.with(|c| c.set(None));
        let (delta, stats) = layers.unwrap();
        assert_eq!((stats.layers_deleted, stats.claims_expired), (0, 1), "the layer pass left the layer: its lease could not cover a step");
        assert!(delta.deleted_layers.is_empty());
        assert!(s3.head(&ObjectPath::from(format!("{}/m", layer_base_path(db, &layer)))).await.is_ok(), "the layer stays");
        let (delta, stats) = blobs.unwrap();
        assert_eq!((stats.oci_blobs_deleted, stats.claims_expired), (0, 1), "the blob pass left the blob");
        assert!(delta.deleted_layers.is_empty());
        assert!(s3.head(&blob).await.is_ok(), "the blob stays");
        let (_, stats) = reconcile_layers(&s3, db, &state, Duration::ZERO, &budget, false, &CancellationToken::new()).await.unwrap();
        assert_eq!((stats.layers_deleted, stats.claims_expired), (1, 0), "the next pass, its lease covering a step, reclaims the layer");
        let (_, stats) = reconcile_oci_blobs(&s3, "test/exports/pfx", &GcState::default(), Duration::ZERO, &budget, false, &CancellationToken::new()).await.unwrap();
        assert_eq!((stats.oci_blobs_deleted, stats.claims_expired), (1, 0), "and the blob");
    }

    /// The abandon's check is repeated before every group of deletes: a collector that takes its lease AFTER the first read (here, while the base's
    /// claim is being dropped) stops the abandon before the next group, and that group's markers stay. red under `mut_abandon_ignores_lease`
    /// (the licence is minted whatever the leases say).
    #[tokio::test]
    async fn an_abandon_stops_when_a_collector_takes_its_lease_between_groups() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let lease = ObjectPath::from("test/exports/vm1/gc.lease");
        let live = format!("9 {}", now_ms() + 600_000);
        let cd: Arc<dyn crate::metastore::CondDelete> = Arc::new(HandCd { store: Arc::clone(&s3), before: parking_lot::Mutex::new(Some((lease, live.into_bytes()))) });
        let cs = ContentStore::new(Arc::clone(&s3), "test/exports/vm1", Arc::clone(&cd));
        cs.claim_base("bases/x", ((now_ms() - 60_000) << 16) | 1).await.unwrap();
        let hex: String = "bases/x".bytes().map(|b| format!("{b:02x}")).collect();
        let marker = ObjectPath::from(format!("test/exports/vm1/chunks/0000/0000000000000001.pack.{hex}@1.1.mk"));
        s3.put(&marker, "".to_string().into()).await.unwrap();
        let err = abandon_bless_markers(&s3, "test", "x", &cd).await.expect_err("a lease taken mid-abandon stops it");
        assert!(format!("{err:#}").contains("lease has not expired"), "{err:#}");
        assert!(s3.head(&marker).await.is_ok(), "the group after the lease appeared did not run: the marker stays");
    }

    /// A corrupt `gc.lease` on ONE prefix fails that prefix only: the run counts it (`prefix_failures`, `corrupt_leases`), logs it at error, and the
    /// other prefix still collects (its pack is deleted and its delta applied). The corrupt lease is left as found. Red under
    /// `mut_gc_prefix_failure_aborts_run` (the first failed prefix ends the run with its error, as `result?` did).
    #[tokio::test]
    async fn a_corrupt_lease_on_one_prefix_fails_that_prefix_and_the_others_collect() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let meta: Arc<dyn crate::metastore::MetaStore> = Arc::new(crate::metastore::objects::ObjectMetaStore::new(
            Arc::clone(&s3),
            Arc::new(crate::metastore::StoreCondDelete(Arc::clone(&s3))),
            ObjectPath::from("register"),
        ));
        let old_ts = Utc::now() - chrono::Duration::hours(25);
        for (vm, pack) in [("vm1", 7u64), ("vm2", 8u64)] {
            let cs = ContentStore::new_for_test(Arc::clone(&s3), &format!("test/exports/{vm}")).with_metastore(Some(Arc::clone(&meta)));
            cs.put_chunk_pack(0, pack, vec![0u8; 100]).await.unwrap();
            // A head in the collector's register, so the total-wipe guard has one to read: the pack is unnamed by it, hence dead.
            let mut state = new_gc_state_for_test();
            inject_dead_pack_for_test(&mut state, 0, pack, old_ts);
            s3.put(&state::pool_key("test", cs.base_path()), serde_json::to_vec(&state).unwrap().into()).await.unwrap();
            let empty = VolumeManifest::new(1024 * 1024 * 1024, 131072).serialize().unwrap();
            cs.heads().unwrap().create_unheld(vm, crate::block::fence::compose_token(1, 0), crate::head::HeadLife::Live, bytes::Bytes::from_static(b"{}"), empty.into()).await.unwrap();
        }
        let bad = ObjectPath::from("test/exports/vm2/gc.lease");
        s3.put(&bad, "garbage".to_string().into()).await.unwrap();
        let cd = crate::block::content_store::test_cond_delete(&s3);
        let stats = gc_orchestrate(&s3, "test", Duration::from_secs(3600), 100, false, None, Some(&meta), &[], &cd, &test_collector(), &CancellationToken::new()).await.expect("one prefix's failure is not the run's abort");
        assert_eq!((stats.prefix_failures, stats.corrupt_leases, stats.total_wipe_refused), (1, 1, 0), "{stats:?}");
        assert_eq!(stats.packs_deleted, 1, "the healthy prefix collected");
        let keys = all_keys(&s3).await;
        assert!(!keys.iter().any(|k| k.starts_with("test/exports/vm1/chunks") && k.ends_with(".pack")), "vm1's pack went: {keys:?}");
        assert!(keys.iter().any(|k| k.starts_with("test/exports/vm2/chunks") && k.ends_with(".pack")), "vm2's pack stays: its lease could not be taken");
        assert_eq!(s3.get(&bad).await.unwrap().bytes().await.unwrap().as_ref(), b"garbage", "the corrupt lease is left as found");
    }

    /// The run's exit is non-zero when a prefix failed ([`exit_verdict`], what `run_gc` returns after its report), AND the db-wide sweeps that follow the
    /// per-prefix pass still ran: the layer sweep and the snapshot-index sweep read the layer descriptors (`images/*`), the layer tree and the index with
    /// each snapshot's manifest, never a prefix's `gc.lease`, gc state delta or heads, so a failed prefix changes nothing they judge. Shown: with one
    /// corrupt prefix, an orphan layer and an orphan snapshot-index entry are both swept and the run still exits non-zero; the failed prefix's pack stays.
    #[tokio::test]
    async fn a_failed_prefix_exits_non_zero_and_the_layer_and_index_sweeps_still_run() {
        use crate::oci::layer_store::ensure_layer_stored;
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let meta: Arc<dyn crate::metastore::MetaStore> = Arc::new(crate::metastore::objects::ObjectMetaStore::new(
            Arc::clone(&s3),
            Arc::new(crate::metastore::StoreCondDelete(Arc::clone(&s3))),
            ObjectPath::from("register"),
        ));
        let cs = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm2").with_metastore(Some(Arc::clone(&meta)));
        cs.put_chunk_pack(0, 8, vec![0u8; 100]).await.unwrap();
        let empty = VolumeManifest::new(1024 * 1024 * 1024, 131072).serialize().unwrap();
        cs.heads().unwrap().create_unheld("vm2", crate::block::fence::compose_token(1, 0), crate::head::HeadLife::Live, bytes::Bytes::from_static(b"{}"), empty.into()).await.unwrap();
        let bad = ObjectPath::from("test/exports/vm2/gc.lease");
        s3.put(&bad, "garbage".to_string().into()).await.unwrap();
        // An orphan layer (no image descriptor names it) and an orphan snapshot-index entry (its manifest is gone).
        let orphan = format!("sha256:{}", "cc".repeat(32));
        let mut b = tar::Builder::new(Vec::new());
        let mut h = tar::Header::new_gnu();
        h.set_path("f").unwrap();
        h.set_size(4);
        h.set_mode(0o644);
        h.set_entry_type(tar::EntryType::Regular);
        h.set_cksum();
        b.append(&h, &b"abcd"[..]).unwrap();
        let cd = crate::block::content_store::test_cond_delete(&s3);
        ensure_layer_stored(&s3, "test", &orphan, std::io::Cursor::new(b.into_inner().unwrap()), Arc::clone(&cd)).await.unwrap();
        let ix = crate::block::registry::snapshot_index_path("test", &crate::block::registry::snapshot_id("gone", 0x7e57u128, 5)).unwrap();
        let entry = crate::block::registry::SnapshotEntry { id: crate::block::registry::snapshot_id("gone", 0x7e57u128, 5), pool: "pool1".into(), volume: "gone".into(), sequence: 5, label: None, parent: None, inc: 0x7e57u128 };
        s3.put(&ix, serde_json::to_vec(&entry).unwrap().into()).await.unwrap();

        // The layer sweep marks the orphan dead on one pass and deletes it on a later one (`reconcile_layers`): two runs, the second after the first's state.
        let mut stats = GcStats::default();
        for _ in 0..2 {
            stats = gc_orchestrate(&s3, "test", Duration::ZERO, 100, false, None, Some(&meta), &[], &cd, &test_collector(), &CancellationToken::new()).await.expect("a prefix's failure is not the run's abort");
        }
        assert_eq!(stats.prefix_failures, 1, "{stats:?}");
        let err = exit_verdict(&stats).expect_err("a failed prefix is a non-zero exit");
        assert!(format!("{err:#}").contains("1 prefix(es) were not collected"), "{err:#}");
        let keys = all_keys(&s3).await;
        assert!(!keys.iter().any(|k| k.contains("layers/") || k.contains(&"cc".repeat(32))), "the orphan layer was swept after the prefix failure: {keys:?}");
        assert!(s3.head(&ix).await.is_err(), "the orphan snapshot-index entry was swept after the prefix failure");
        assert!(keys.iter().any(|k| k.starts_with("test/exports/vm2/chunks") && k.ends_with(".pack")), "the failed prefix's pack stays");
        assert!(exit_verdict(&GcStats::default()).is_ok(), "a clean run exits zero");
    }

    /// `settle_lease` leaves a lone corrupt lease in place and counts it twice over: as unreaped and as a corrupt lease (the run's metric and exit code).
    #[tokio::test]
    async fn settle_lease_counts_a_lone_corrupt_lease_and_leaves_it() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let key = ObjectPath::from("test/exports/vm1/gc.lease");
        s3.put(&key, "garbage".to_string().into()).await.unwrap();
        let cs = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");
        let mut stats = GcStats::default();
        settle_lease(&cs, now_ms() + gc_liveness::LEASE_TTL_MS * 10, false, &mut stats).await;
        assert_eq!((stats.leases_unreaped, stats.corrupt_leases, stats.leases_reaped), (1, 1, 0));
        assert!(s3.head(&key).await.is_ok(), "the corrupt lease is not deleted");
    }

    /// The layer sweep takes `gc.layers.lease` up front: a corrupt one fails it as a [`crate::block::lease::CorruptLease`] before anything is touched.
    #[tokio::test]
    async fn the_layer_sweep_refuses_a_corrupt_layers_lease() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        s3.put(&ObjectPath::from("test/gc.layers.lease"), "".to_string().into()).await.unwrap();
        let state = new_gc_state_for_test();
        let budget = AtomicUsize::new(10);
        let err = reconcile_layers(&s3, "test", &state, Duration::ZERO, &budget, false, &CancellationToken::new()).await.expect_err("a corrupt layers lease fails the sweep");
        assert!(err.downcast_ref::<crate::block::lease::CorruptLease>().is_some(), "{err:#}");
    }

    /// The failure gauges are always written beside `--metrics-file` (a zero clears the alert).
    #[test]
    fn the_failure_gauges_are_written_every_run() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("glidefs_gc.prom");
        write_metrics_file(&path, None, (2, 1)).unwrap();
        let text = std::fs::read_to_string(dir.path().join("glidefs_gc.failures.prom")).unwrap();
        assert!(text.contains("glidefs_gc_prefix_failures 2\n") && text.contains("glidefs_gc_corrupt_leases 1\n"), "{text}");
        write_metrics_file(&path, None, (0, 0)).unwrap();
        assert!(std::fs::read_to_string(dir.path().join("glidefs_gc.failures.prom")).unwrap().contains("glidefs_gc_prefix_failures 0\n"));
    }

    /// The operator's abandon deletes the claim `If-Match` on the version it read: a base that lands between the read and the delete is not the claim,
    /// and stays (a plain delete would remove it).
    #[tokio::test]
    async fn abandon_does_not_delete_a_base_that_landed_after_it_read_the_claim() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let key = ObjectPath::from("test/exports/vm1/manifests/bases/x");
        let base = VolumeManifest::new(1 << 20, 4096).serialize().unwrap();
        let cd: Arc<dyn crate::metastore::CondDelete> =
            Arc::new(HandCd { store: Arc::clone(&s3), before: parking_lot::Mutex::new(Some((key, base))) });
        let cs = ContentStore::new(Arc::clone(&s3), "test/exports/vm1", Arc::clone(&cd));
        cs.claim_base("bases/x", ((now_ms() - 60_000) << 16) | 1).await.unwrap();
        assert_eq!(abandon_bless_markers(&s3, "test", "x", &cd).await.unwrap(), (0, 1), "the claim that was not deleted is counted left, not removed");
        assert!(cs.get_manifest("bases/x").await.unwrap().is_some(), "the base that landed after the read was deleted");
    }

    /// The scratch holder's own end releases its markers: a bless that failed after its uploads (a pack no manifest names, its marker pending in
    /// the bless's store) ends with `end_scratch`; the scratch's token (a bless's, never superseded) would otherwise pin the pack for ever
    /// (the collector counts it). The collector then deletes the pack. Red under
    /// `mut_scratch_markers_kept_after_drop`.
    #[tokio::test]
    async fn test_a_scratchs_end_releases_the_markers_its_store_holds() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let cs = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");
        let scratch: PackId = 0x4141414141414141;
        let (g, l) = gc_liveness::scratch_token((now_ms() << 16) | 7);
        cs.stream_chunk_pack(0, scratch, one_block_pack(12), 4096, &crate::block::content_store::PublishOwner::new("bless-oci-img", g, l)).await.unwrap();
        let mut state = new_gc_state_for_test();
        let report = reconcile_prefix_for_test(&cs, &mut state, Duration::ZERO, 100, false).await.unwrap();
        assert_eq!(report.packs_deleted(), 0);
        assert_eq!(report.markers_held_unpublished(), 1, "the scratch's marker blocks, and the pass counts it");
        cs.end_scratch("test", "bless-oci-img").await.unwrap();
        assert!(cs.list_markers(0, scratch).await.unwrap().is_empty(), "the scratch's own end releases its marker");
        let mut deleted = 0;
        for _ in 0..2 {
            deleted += reconcile_prefix_for_test(&cs, &mut state, Duration::ZERO, 100, false).await.unwrap().packs_deleted();
        }
        assert_eq!(deleted, 1, "nothing holds the pack: the collector deletes it");
        assert!(!gc_liveness::scratch_end_releases(gc_liveness::holder_of(b"vm9")), "a volume's end releases nothing");
    }

    /// Two blesses of one name hold different scratch tokens, so a deduped pack carries two markers and one bless's release never removes the
    /// other's. Red under `mut_scratch_token_shared`.
    #[tokio::test]
    async fn test_two_blesses_of_a_name_write_different_scratch_markers() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let cs = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");
        let pack: PackId = 0x4343434343434343;
        for bless_token in [5u64, 6] {
            let (g, l) = gc_liveness::scratch_token(bless_token);
            cs.stream_chunk_pack(0, pack, one_block_pack(14), 4096, &crate::block::content_store::PublishOwner::new("bless-oci-img", g, l)).await.unwrap();
        }
        assert_eq!(cs.list_markers(0, pack).await.unwrap().len(), 2, "one marker per bless");
    }

    /// A marker whose holder name is none of the known kinds blocks and is counted.
    #[tokio::test]
    async fn test_a_marker_with_an_unknown_holder_name_blocks_and_is_counted() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let cs = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");
        let pack: PackId = 0x4444444444444444;
        cs.stream_chunk_pack(0, pack, one_block_pack(15), 4096, &owner("a/b", 1)).await.unwrap();
        let mut state = new_gc_state_for_test();
        let report = reconcile_prefix_for_test(&cs, &mut state, Duration::ZERO, 100, false).await.unwrap();
        assert_eq!(report.packs_deleted(), 0);
        assert_eq!(report.markers_unknown_holder(), 1);
    }

    /// The grammar on the production mapping: every name the writers put markers under is a known kind, anything else blocks even superseded.
    #[test]
    fn test_every_holder_name_production_writes_has_a_kind() {
        for (name, kind) in [
            ("vm1", Holder::Volume),
            ("a.b-c_d", Holder::Volume),
            ("bases/x", Holder::Base),
            ("bless-oci-x", Holder::Scratch),
            ("bless-erofs-x", Holder::Scratch),
            ("layer", Holder::Volume),
            ("", Holder::Unknown),
            ("bases/", Holder::Unknown),
            ("bases/a/b", Holder::Unknown),
            ("bless-oci-", Holder::Unknown),
            ("x/y", Holder::Unknown),
            ("/x", Holder::Unknown),
        ] {
            assert_eq!(gc_liveness::holder_of(name.as_bytes()), kind, "{name:?}");
        }
        for token in [(0, 0), (1, 1)] {
            for def in [Def::Found, Def::Absent, Def::Unknown] {
                assert!(!gc_liveness::marker_reclaimable(None, Holder::Base, def, token));
                assert!(!gc_liveness::marker_reclaimable(None, Holder::Scratch, def, token));
                assert!(!gc_liveness::marker_reclaimable(Some((9, 9)), Holder::Unknown, def, token), "an unknown shape blocks even when superseded");
                assert!(gc_liveness::marker_reclaimable(Some((9, 9)), Holder::Scratch, def, token));
            }
        }
    }

    /// Operator abandon of a crashed bless: its markers go (the base's name, no other), the pack becomes collectable.
    #[tokio::test]
    async fn test_abandoning_a_bless_removes_only_its_markers() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let cs = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");
        let (p1, p2): (PackId, PackId) = (0x3838383838383838, 0x3939393939393939);
        cs.stream_chunk_pack(0, p1, one_block_pack(8), 4096, &owner("bases/x", 3)).await.unwrap();
        cs.stream_chunk_pack(0, p2, one_block_pack(9), 4096, &owner("vm9", 3)).await.unwrap();
        // The bless scratch caches of the base have no definition: their markers stand until the abandon (or their publish) releases them.
        let p3: PackId = 0x3a3a3a3a3a3a3a3a;
        cs.stream_chunk_pack(0, p3, one_block_pack(11), 4096, &owner("bless-oci-x", 0)).await.unwrap();
        let removed = abandon_bless_markers(&s3, "test", "x", &crate::block::content_store::test_cond_delete(&s3)).await.unwrap();
        assert_eq!(removed, (2, 0));
        assert!(cs.list_markers(0, p3).await.unwrap().is_empty(), "the abandoned bless's scratch marker is released");
        assert!(cs.list_markers(0, p1).await.unwrap().is_empty());
        assert_eq!(cs.list_markers(0, p2).await.unwrap().len(), 1, "another owner's marker stays");
    }

    /// A layer claim a crashed collector left stops that layer's bless; the operator's abandon removes it (and the bless's layer markers).
    #[tokio::test]
    async fn test_abandon_clears_a_stale_layer_claim() {
        use crate::oci::blob_pool::Owner;
        use crate::oci::layer_store::{hold_layer_for_publish, layer_claim_key};
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let layer = format!("sha256:{}", "dd".repeat(32));
        s3.put(&ObjectPath::from(layer_claim_key("test", &crate::oci::layer_store::layer_id(&layer), 4)), object_store::PutPayload::from_static(b"4")).await.unwrap();
        let owner = Owner::fresh();
        assert!(hold_layer_for_publish(&s3, "test", &layer, "img", owner).await.is_err(), "the stale claim blocks the bless");
        assert_eq!(abandon_bless_markers(&s3, "test", "img", &crate::block::content_store::test_cond_delete(&s3)).await.unwrap(), (1, 0));
        let _ = hold_layer_for_publish(&s3, "test", &layer, "img", owner).await.unwrap();
    }

    /// NEW-5: sidecars of a manifest (`.boot-set.meta`, `.runspec`) are not manifests: they do not stop the collector.
    #[tokio::test]
    async fn test_new5_manifest_sidecars_do_not_stop_the_collector() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let cs = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");
        let pack: PackId = 0x3535353535353535;
        cs.put_chunk_pack(0, pack, vec![0u8; 100]).await.unwrap();
        for name in ["bases/x.boot-set.meta", "bases/x.runspec", "bases/x.boot-set", "bases/x.hot-set"] {
            s3.put(&ObjectPath::from(format!("test/exports/vm1/manifests/{name}")), object_store::PutPayload::from_static(b"not a manifest"))
                .await
                .unwrap();
        }
        let mut state = new_gc_state_for_test();
        let report = reconcile_prefix_for_test(&cs, &mut state, Duration::ZERO, 100, false).await.unwrap();
        assert_eq!(report.manifest_errors(), 0);
        assert_eq!(report.packs_deleted(), 1, "an unnamed pack goes: the sidecars were skipped, not parsed");
    }

    /// The delete decision on the real kernel: only with the own claim standing, no blocking marker, no root naming the pack and a complete
    /// scan; red under `mut_delete_without_claim`, `mut_delete_ignores_marker`, `mut_delete_ignores_snapshots`, `mut_g4_skip_unreadable`.
    /// A claim is removable only by its owner: red under `mut_drops_older_claim`.
    #[test]
    fn test_the_delete_decision_needs_every_condition() {
        use gc_liveness::{claim_removable, delete_decision, FinalAction::{Delete, Release}};
        assert_eq!(delete_decision(true, false, false, false, true), Delete);
        assert_eq!(delete_decision(false, false, false, false, true), Release, "no claim of its own");
        assert_eq!(delete_decision(true, true, false, false, true), Release, "a marker");
        assert_eq!(delete_decision(true, false, true, false, true), Release, "a manifest");
        assert_eq!(delete_decision(true, false, false, true, true), Release, "a snapshot");
        assert_eq!(delete_decision(true, false, false, false, false), Release, "an unreadable root");
        assert!(claim_removable(2, 2, false));
        assert!(!claim_removable(1, 2, false), "a newer collector does not drop an older collector's claim");
        assert!(!claim_removable(1, 2, true), "not even after its own delete: a paused collector still holds an unchecked delete");
        assert!(!claim_removable(2, 1, false));
    }

    /// A prefix the pass listed and a purge then removed (an instance deleted during the pass) has nothing to claim: the pass takes no lease
    /// (its CREATE would leave `{prefix}/gc.lease` alone in the bucket: 919 such prefixes after a 90,000-create churn). Red under
    /// `mut_lease_always`.
    #[tokio::test]
    async fn test_a_prefix_with_nothing_to_claim_gets_no_lease() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let gone = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/gone");
        let mut state = GcState::default();
        let report = reconcile_prefix_for_test(&gone, &mut state, Duration::ZERO, 100, false)
            .await
            .unwrap();
        assert_eq!(
            report.leases_taken(),
            0,
            "a pass over a purged prefix took a lease"
        );
        let left: Vec<_> = s3
            .list(None)
            .map(|m| m.unwrap().location.to_string())
            .collect()
            .await;
        assert!(
            left.is_empty(),
            "a pass over a purged prefix resurrected it: {left:?}"
        );
    }

    async fn all_keys(s3: &Arc<dyn object_store::ObjectStore>) -> Vec<String> {
        s3.list(None)
            .map(|m| m.unwrap().location.to_string())
            .collect()
            .await
    }

    /// A lone lease is reaped only once it expired AND the margin passed, and only when it is all the prefix holds: one a pass may still
    /// act on, one inside the margin, and one beside an object a create wrote are kept. Red under `mut_lone_lease_kept` (never reaped),
    /// `mut_reap_unexpired` (reaped while live) and `mut_reap_not_lone` (reaped beside `export.json`).
    #[tokio::test]
    async fn test_a_lone_lease_is_reaped_only_after_its_expiry_and_margin() {
        use gc_liveness::{LEASE_TTL_MS, REAP_MARGIN_MS};
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let now = now_ms();
        let put = |name: &'static str, body: String| {
            let s3 = Arc::clone(&s3);
            async move {
                s3.put(
                    &ObjectPath::from(format!("test/exports/{name}/gc.lease")),
                    object_store::PutPayload::from(body),
                )
                .await
                .unwrap()
            }
        };
        put("old", format!("5 {}", now - 2 * REAP_MARGIN_MS)).await;
        put("live", format!("5 {}", now + LEASE_TTL_MS)).await;
        put("margin", format!("5 {}", now - 1000)).await;
        put("busy", format!("5 {}", now - 2 * REAP_MARGIN_MS)).await;
        put("legacy", "7".to_string()).await; // an older version's `{token}` alone: long expired
        s3.put(
            &ObjectPath::from("test/exports/busy/export.json"),
            object_store::PutPayload::from_static(b"{}"),
        )
        .await
        .unwrap();
        let mut state = GcState::default();
        let mut run = async |name: &str, dry: bool| {
            let cs = ContentStore::new_for_test(Arc::clone(&s3), &format!("test/exports/{name}"));
            reconcile_prefix_for_test(&cs, &mut state, Duration::ZERO, 100, dry)
                .await
                .unwrap()
        };
        let r = run("old", true).await;
        assert_eq!(
            (r.leases_reaped(), r.leases_waiting()),
            (1, 0),
            "dry run counts"
        );
        assert!(
            all_keys(&s3)
                .await
                .contains(&"test/exports/old/gc.lease".to_string()),
            "dry run deletes nothing"
        );
        let r = run("old", false).await;
        assert_eq!((r.leases_reaped(), r.leases_unreaped()), (1, 0));
        let r = run("legacy", false).await;
        assert_eq!(r.leases_reaped(), 1, "a legacy lease has expired");
        for name in ["live", "margin"] {
            let r = run(name, false).await;
            assert_eq!(
                (r.leases_reaped(), r.leases_waiting()),
                (0, 1),
                "{name}: counted while it waits"
            );
        }
        let r = run("busy", false).await;
        assert_eq!(
            (r.leases_reaped(), r.leases_waiting()),
            (0, 0),
            "beside export.json: not lone"
        );
        let mut keys = all_keys(&s3).await;
        keys.sort();
        assert_eq!(
            keys,
            [
                "test/exports/busy/export.json",
                "test/exports/busy/gc.lease",
                "test/exports/live/gc.lease",
                "test/exports/margin/gc.lease"
            ]
        );
    }

    /// The pass that deletes a volume's last pack leaves its lease; nothing of that pass deletes it (review B1: another pass may have
    /// taken it since), and the next pass counts it while it waits. red under `mut_reap_unexpired`.
    #[tokio::test]
    async fn test_a_lease_a_pass_took_is_left_to_expire() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        // The register is the daemon's metadata store, outside the pool's prefix (production), so the prefix holds only what the object store does.
        let register: Arc<dyn crate::metastore::MetaStore> = Arc::new(crate::metastore::objects::ObjectMetaStore::new(
            Arc::clone(&s3),
            Arc::new(crate::metastore::StoreCondDelete(Arc::clone(&s3))),
            ObjectPath::from("register"),
        ));
        let cs = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1").with_metastore(Some(register));
        cs.stream_chunk_pack(0, 7, one_block_pack(3), 4096, &owner("vm1", 1))
            .await
            .unwrap();
        let mut state = GcState::default();
        let r = reconcile_prefix_for_test(&cs, &mut state, Duration::ZERO, 100, false)
            .await
            .unwrap();
        assert_eq!(
            (r.packs_deleted(), r.leases_taken(), r.leases_reaped()),
            (1, 1, 0)
        );
        let r = reconcile_prefix_for_test(&cs, &mut state, Duration::ZERO, 100, false)
            .await
            .unwrap();
        assert_eq!(
            (r.leases_reaped(), r.leases_waiting()),
            (0, 1),
            "its own live lease is counted, not deleted, at grace 0"
        );
        let pool: Vec<String> = all_keys(&s3).await.into_iter().filter(|k| k.starts_with("test/")).collect();
        assert_eq!(pool, ["test/exports/vm1/gc.lease"], "the pool's prefix holds the lease alone (the head is in the register)");
    }

    /// Review B1 and B2 with two collectors: A takes the lease; B takes it after (moving it) and the lease is then deleted (the reaper's
    /// delete raced B, or an operator removed it); C and D then take it. No two tokens repeat and they rise, so no collector's
    /// `clear_own_claim` removes another's claim. Also a lease the reaper deleted after its expiry. Red under `mut_token_restarts`.
    #[tokio::test]
    async fn test_a_token_never_repeats_after_the_lease_is_deleted() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let key = "test/exports/vm1/gc.lease";
        let t0 = now_ms();
        let (a, _) = acquire_lease(&s3, key, t0).await.unwrap();
        let (b, _) = acquire_lease(&s3, key, t0 + 1000).await.unwrap();
        s3.delete(&ObjectPath::from(key)).await.unwrap();
        let (c, _) = acquire_lease(&s3, key, t0 + 1001).await.unwrap();
        let (d, _) = acquire_lease(&s3, key, t0 + 1001).await.unwrap();
        assert!(
            a < b && b < c && c < d,
            "tokens repeat or fall: {a} {b} {c} {d}"
        );

        // The reaper path: the lease expires, its prefix is lone, the reaper deletes it, a later pass takes a fresh token above every old one.
        let cs = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");
        let late = t0 + 1001 + gc_liveness::LEASE_TTL_MS + gc_liveness::REAP_MARGIN_MS + 1;
        let mut stats = GcStats::default();
        settle_lease(&cs, late, false, &mut stats).await;
        assert_eq!(stats.leases_reaped, 1);
        let (e, _) = acquire_lease(&s3, key, late).await.unwrap();
        assert!(
            e > d,
            "a token after the reaper's delete repeats an earlier one: {d} {e}"
        );
    }

    /// A pass starts no claim or delete that would end after its lease expires: with a lease that cannot cover one step it claims nothing,
    /// counts it, and leaves the pack for the next pass. Red under `mut_claims_past_expiry`.
    #[tokio::test]
    async fn test_a_pass_never_claims_past_its_lease_expiry() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let cs = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");
        cs.stream_chunk_pack(0, 7, one_block_pack(3), 4096, &owner("vm1", 1))
            .await
            .unwrap();
        let mut state = GcState::default();
        LEASE_TTL_OVERRIDE_MS.with(|c| c.set(Some(1000)));
        let r = reconcile_prefix_for_test(&cs, &mut state, Duration::ZERO, 100, false)
            .await
            .unwrap();
        LEASE_TTL_OVERRIDE_MS.with(|c| c.set(None));
        assert_eq!((r.packs_deleted(), r.claims_expired()), (0, 1));
        let r = reconcile_prefix_for_test(&cs, &mut state, Duration::ZERO, 100, false)
            .await
            .unwrap();
        assert_eq!(
            (r.packs_deleted(), r.claims_expired()),
            (1, 0),
            "the next pass, with a lease that covers a step, reclaims it"
        );
    }

    /// Liveness on the real kernel: an unnamed, unblocked pack whose grace elapsed is claimed; red under `mut_never_claims`.
    #[test]
    fn test_an_unnamed_pack_is_claimed() {
        assert_eq!(gc_liveness::gc_action(false, false, true, false, true, true), GcAction::Claim);
    }

    /// NEW-14: a layer a layered bless reused is not deleted before its image descriptor is written (the bless's marker stands), and a
    /// layer the collector claimed makes the bless retry; red under `mut_delete_ignores_marker` and `mut_g1_today`.
    #[tokio::test]
    async fn test_new14_a_reused_layer_survives_until_its_descriptor_is_written() {
        use crate::oci::layer_store::{hold_layer_for_publish, layer_base_path, layer_claim_key, put_image_descriptor, release_layers, ImageDescriptor};
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let db = "test";
        let digest = format!("sha256:{}", "cc".repeat(32));
        let layer = crate::oci::layer_store::layer_id(&digest);
        // The layer is stored and unreferenced, its mark old: ripe at any grace.
        s3.put(&ObjectPath::from(format!("{}/m", layer_base_path(db, &layer))), object_store::PutPayload::from_static(b"x")).await.unwrap();
        let budget = AtomicUsize::new(100);
        let mut state = GcState::default();
        state.dead_layers.insert(digest_hex(&layer).to_string(), (Utc::now() - chrono::Duration::hours(48)).to_rfc3339());
        // A bless reuses it: marker down.
        let owner = crate::oci::blob_pool::fresh_owner();
        let release = hold_layer_for_publish(&s3, db, &digest, "img", owner).await.unwrap();
        let (delta, stats) = reconcile_layers(&s3, db, &state, Duration::ZERO, &budget, false, &CancellationToken::new()).await.unwrap();
        assert_eq!(stats.layers_deleted, 0, "the bless's marker blocks the delete");
        assert!(delta.deleted_layers.is_empty());
        // The descriptor is written, the marker released: the layer is referenced.
        put_image_descriptor(&s3, db, "img", &ImageDescriptor { image_ref: "i".into(), config_digest: "c".into(), layers: vec![layer.clone()], layer_sizes: vec![1] })
            .await
            .unwrap();
        release_layers(&s3, db, &[(digest.clone(), release)], "img").await;
        let (_, stats) = reconcile_layers(&s3, db, &state, Duration::ZERO, &budget, false, &CancellationToken::new()).await.unwrap();
        assert_eq!(stats.layers_deleted, 0, "referenced");
        // A claim the collector holds: a bless that finds it retries and leaves no marker.
        s3.put(&ObjectPath::from(layer_claim_key(db, &layer, 5)), object_store::PutPayload::from_static(b"")).await.unwrap();
        assert!(hold_layer_for_publish(&s3, db, &digest, "img2", owner).await.is_err());
        assert!(s3.head(&ObjectPath::from(crate::oci::layer_store::layer_marker_key(db, &layer, "img2", owner))).await.is_err());
    }

    /// Two blesses of one image name reuse one layer; one fails and settles; the collector runs: the survivor's marker stands, so the layer it is
    /// about to name is kept. Red under `mut_oci_marker_by_name_today` (main's shared `{image}.mk`: the failed bless removes the survivor's marker and the
    /// layer is deleted under a descriptor that will name it).
    #[tokio::test]
    async fn test_two_blesses_of_one_name_one_fails_and_the_collector_keeps_the_layer() {
        use crate::oci::blob_pool::Owner;
        use crate::oci::layer_store::{hold_layer_for_publish, layer_base_path, settle_layers};
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let db = "test";
        let digest = format!("sha256:{}", "ee".repeat(32));
        let layer = crate::oci::layer_store::layer_id(&digest);
        s3.put(&ObjectPath::from(format!("{}/m", layer_base_path(db, &layer))), object_store::PutPayload::from_static(b"x")).await.unwrap();
        let budget = AtomicUsize::new(100);
        let mut state = GcState::default();
        state.dead_layers.insert(digest_hex(&layer).to_string(), (Utc::now() - chrono::Duration::hours(48)).to_rfc3339());
        let ra = hold_layer_for_publish(&s3, db, &digest, "img", crate::oci::blob_pool::fresh_owner()).await.unwrap();
        let _rb = hold_layer_for_publish(&s3, db, &digest, "img", crate::oci::blob_pool::fresh_owner()).await.unwrap();
        let r: anyhow::Result<()> = settle_layers(&s3, db, &[(digest.clone(), ra)], "img", Err(anyhow::anyhow!("bless A failed"))).await;
        assert!(r.is_err());
        let (delta, stats) = reconcile_layers(&s3, db, &state, Duration::ZERO, &budget, false, &CancellationToken::new()).await.unwrap();
        assert_eq!(stats.layers_deleted, 0, "bless B still relies on the layer: its marker blocks the delete");
        assert!(delta.deleted_layers.is_empty());
    }

    /// The token of a marker key is read the same with a try after it and without one (a marker of the release before tries), a long lease is
    /// not taken for a try, and the release before tries cannot read a key with one, so its collector keeps the pack. Red under
    /// `mut_marker_try_unread` and `mut_marker_try_strips_lease`.
    #[test]
    fn a_marker_key_reads_back_its_token_with_and_without_a_try() {
        let vm = |g, l| Some(("vm".to_string(), g, l));
        assert_eq!(parse_marker_token("766d@1.2"), vm(1, 2));
        assert_eq!(parse_marker_token("766d@1.2.0123456789abcdef"), vm(1, 2));
        assert_eq!(parse_marker_token("766d@1.1234567890123456"), vm(1, 0x1234567890123456), "a lease of 16 digits is not a try");
        assert_eq!(parse_marker_token("766d@1.2.0123"), None, "not a try: unread, so it blocks");
        // What the release before tries does with the new form: `split_once('.')`, then the rest as the lease.
        assert!("1.2.0123456789abcdef".split_once('.').is_some_and(|(_, l)| u64::from_str_radix(l, 16).is_err()));
    }

    /// The operator's abandon removes a bless's markers of both forms (the older `{image}.mk` an earlier build left, and `{image}.{owner}.mk`) and
    /// no other image's: an upgrade leaves no marker that only a hand-delete can clear.
    #[tokio::test]
    async fn test_abandon_removes_old_and_new_form_layer_markers_of_the_name_only() {
        use crate::oci::blob_pool::Owner;
        use crate::oci::layer_store::{hold_layer_for_publish, layer_marker_key};
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let digest = format!("sha256:{}", "ab".repeat(32));
        let layer = crate::oci::layer_store::layer_id(&digest);
        let o5 = Owner::fresh();
        let _ = hold_layer_for_publish(&s3, "test", &digest, "img", o5).await.unwrap();
        let _ = hold_layer_for_publish(&s3, "test", &digest, "img2", o5).await.unwrap();
        let old = ObjectPath::from(format!("test/layer-pending/{}/img.mk", digest_hex(&layer)));
        s3.put(&old, object_store::PutPayload::from_static(b"")).await.unwrap();
        assert_eq!(abandon_bless_markers(&s3, "test", "img", &crate::block::content_store::test_cond_delete(&s3)).await.unwrap(), (2, 0));
        assert!(s3.head(&old).await.is_err());
        assert!(s3.head(&ObjectPath::from(layer_marker_key("test", &layer, "img", o5))).await.is_err());
        assert!(s3.head(&ObjectPath::from(layer_marker_key("test", &layer, "img2", o5))).await.is_ok(), "another image's marker stands");
    }

    /// G-2: a pack a snapshot (no manifest) keeps loses its dead mark; red under `mut_g2_today`.
    #[tokio::test]
    async fn test_g2_a_pack_kept_by_a_snapshot_loses_its_dead_mark() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let cs = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");
        let pack: PackId = 0x3030303030303030;
        cs.put_chunk_pack(0, pack, vec![0u8; 100]).await.unwrap();
        let mut snap = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        snap.append_pack(0, PackRef::Chunk(pack), None);
        cs.put_snapshot(&crate::block::cut_hold::CutLock::new().lock().await.hold(), "vm1", 0x7e57u128, 1, snap.serialize().unwrap()).await.unwrap();
        let mut state = new_gc_state_for_test();
        inject_dead_pack_for_test(&mut state, 0, pack, Utc::now() - chrono::Duration::hours(48));
        let report = reconcile_prefix_for_test(&cs, &mut state, Duration::from_secs(3600), 100, false).await.unwrap();
        assert_eq!(report.packs_deleted(), 0);
        assert!(!state.dead_packs.contains_key(&pack_key(0, pack)), "a snapshot-kept pack's old mark is void");
    }

    /// G-4: a manifest that cannot be read keeps every pack of the prefix; red under `mut_g4_skip_unreadable`.
    #[tokio::test]
    async fn test_g4_a_manifest_that_cannot_be_read_keeps_every_pack() {
        let faulty = Arc::new(FaultyGetStore::new());
        let s3: Arc<dyn object_store::ObjectStore> = Arc::clone(&faulty) as _;
        let cs = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");
        let pack: PackId = 0x4040404040404040;
        cs.put_chunk_pack(0, pack, vec![0u8; 100]).await.unwrap();
        let mut vm = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        vm.append_pack(0, PackRef::Chunk(pack), None);
        cs.put_manifest("vm1", vm.serialize().unwrap(), None).await.unwrap();
        faulty.fail_on_get("test/exports/vm1/manifests/vm1");
        let mut state = new_gc_state_for_test();
        inject_dead_pack_for_test(&mut state, 0, pack, Utc::now() - chrono::Duration::hours(48));
        let report = reconcile_prefix_for_test(&cs, &mut state, Duration::from_secs(0), 100, false).await.unwrap();
        assert_eq!(report.packs_deleted(), 0, "an unreadable manifest names nothing the collector may assume");
        assert!(list_all_packs(&cs).await.unwrap().contains(&(0, pack)));
    }

    /// G-3, the scan order: the pass reads every snapshot before any manifest; red under `mut_g3_manifests_first`.
    #[tokio::test]
    async fn test_g3_a_pass_reads_the_snapshots_before_the_manifests() {
        use gc_liveness::Root;
        assert_eq!(gc_liveness::scan_after(gc_liveness::Kind::Pack, None), Some(Root::Snapshots));
        assert_eq!(gc_liveness::scan_after(gc_liveness::Kind::Pack, Some(Root::Snapshots)), Some(Root::Manifests));
        assert_eq!(gc_liveness::scan_after(gc_liveness::Kind::Pack, Some(Root::Manifests)), None);
        let faulty = Arc::new(FaultyGetStore::new());
        let s3: Arc<dyn object_store::ObjectStore> = Arc::clone(&faulty) as _;
        let cs = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/vm1");
        let pack: PackId = 0x5050505050505050;
        cs.put_chunk_pack(0, pack, vec![0u8; 100]).await.unwrap();
        let mut vm = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        vm.append_pack(0, PackRef::Chunk(pack), None);
        cs.put_manifest("vm1", vm.serialize().unwrap(), None).await.unwrap();
        cs.put_snapshot(&crate::block::cut_hold::CutLock::new().lock().await.hold(), "vm1", 0x7e57u128, 1, vm.serialize().unwrap()).await.unwrap();
        let mut state = new_gc_state_for_test();
        reconcile_prefix_for_test(&cs, &mut state, Duration::from_secs(3600), 100, false).await.unwrap();
        let gets = faulty.gets.lock().unwrap().clone();
        let snap = gets.iter().position(|k| k.contains("/s/")).expect("the snapshot is read");
        let manifest = gets.iter().position(|k| k.contains("/manifests/")).expect("the manifest is read");
        assert!(snap < manifest, "snapshots first, manifests last: {gets:?}");
    }

    /// Verify that GC on a shared prefix cannot delete packs referenced by
    /// the base manifest, even when fork manifests are added/removed.
    ///
    /// Reproduces the scenario:
    /// 1. Base manifest references packs A, B, C
    /// 2. Fork manifest references packs A, B, C + D (fork's own write)
    /// 3. Fork is removed WITHOUT purge (manifest stays — the purge bug)
    /// 4. GC runs — all packs should be live (base + orphaned fork manifests)
    /// 5. Fork manifest is manually deleted
    /// 6. GC runs again — pack D is dead, but A, B, C are still live via base
    /// 7. New fork created from base — should be able to read A, B, C
    #[tokio::test]
    async fn test_gc_shared_prefix_base_packs_survive_fork_cleanup() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let content_store = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/bases");

        let chunk_idx = 0u32;
        let pack_a: PackId = 0xAAAAAAAAAAAAAAAA;
        let pack_b: PackId = 0xBBBBBBBBBBBBBBBB;
        let pack_c: PackId = 0xCCCCCCCCCCCCCCCC;
        let pack_d: PackId = 0xDDDDDDDDDDDDDDDD; // fork-only pack

        // Upload all packs to S3
        for &pid in &[pack_a, pack_b, pack_c, pack_d] {
            content_store
                .put_chunk_pack(chunk_idx, pid, vec![0u8; 100])
                .await
                .unwrap();
        }

        // Base manifest references A, B, C
        let mut base_vm = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        base_vm.append_pack(chunk_idx, PackRef::Chunk(pack_a), None);
        base_vm.append_pack(chunk_idx, PackRef::Chunk(pack_b), None);
        base_vm.append_pack(chunk_idx, PackRef::Chunk(pack_c), None);
        content_store
            .put_manifest("bases/ubuntu", base_vm.serialize().unwrap(), None)
            .await
            .unwrap();

        // Fork manifest references A, B, C + D
        let mut fork_vm = base_vm.clone();
        fork_vm.append_pack(chunk_idx, PackRef::Chunk(pack_d), None);
        content_store
            .put_manifest("fork-1", fork_vm.serialize().unwrap(), None)
            .await
            .unwrap();

        // GC run 1: both manifests present, all packs live
        let mut state = new_gc_state_for_test();
        let report = reconcile_prefix_for_test(
            &content_store,
            &mut state,
            Duration::ZERO,
            100,
            false,
        )
        .await
        .unwrap();

        assert_eq!(report.manifests_scanned(), 3, "two manifests and the anchor head");
        assert_eq!(report.live_packs(), 4);
        assert_eq!(report.dead_found(), 0);
        assert_eq!(report.packs_deleted(), 0);

        // Simulate fork cleanup: delete fork manifest (as our purge fix does)
        content_store.delete_manifest("test", "fork-1").await.unwrap();

        // GC run 2: only base manifest, pack_d should be dead
        let mut state2 = new_gc_state_for_test();
        let report2 = reconcile_prefix_for_test(
            &content_store,
            &mut state2,
            Duration::ZERO,
            100,
            false,
        )
        .await
        .unwrap();

        assert_eq!(report2.manifests_scanned(), 2, "only base manifest and the anchor head");
        assert_eq!(report2.live_packs(), 3, "A, B, C still live");
        assert_eq!(report2.dead_found(), 1, "only pack_d is dead");
        assert_eq!(report2.packs_deleted(), 1, "pack_d deleted");

        // Verify base packs survive
        let packs = list_all_packs(&content_store).await.unwrap();
        assert!(packs.contains(&(chunk_idx, pack_a)), "base pack A must survive");
        assert!(packs.contains(&(chunk_idx, pack_b)), "base pack B must survive");
        assert!(packs.contains(&(chunk_idx, pack_c)), "base pack C must survive");
        assert!(!packs.contains(&(chunk_idx, pack_d)), "fork pack D should be deleted");
    }

    /// Verify the live > known invariant: after GC, every pack referenced
    /// by a manifest must exist in S3. Tests that GC cannot create a state
    /// where live_packs > known_packs.
    #[tokio::test]
    async fn test_gc_never_deletes_live_packs() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let content_store = ContentStore::new_for_test(Arc::clone(&s3), "test/exports/bases");

        let chunk_idx = 0u32;
        let base_pack: PackId = 0x1111111111111111;
        let fork_pack: PackId = 0x2222222222222222;
        let orphan_pack: PackId = 0x3333333333333333;

        // Upload packs
        for &pid in &[base_pack, fork_pack, orphan_pack] {
            content_store
                .put_chunk_pack(chunk_idx, pid, vec![0u8; 100])
                .await
                .unwrap();
        }

        // Base manifest references base_pack
        let mut base_vm = VolumeManifest::new(1024 * 1024 * 1024, 131072);
        base_vm.append_pack(chunk_idx, PackRef::Chunk(base_pack), None);
        content_store
            .put_manifest("bases/ubuntu", base_vm.serialize().unwrap(), None)
            .await
            .unwrap();

        // Fork manifest references base_pack + fork_pack
        let mut fork_vm = base_vm.clone();
        fork_vm.append_pack(chunk_idx, PackRef::Chunk(fork_pack), None);
        content_store
            .put_manifest("fork-1", fork_vm.serialize().unwrap(), None)
            .await
            .unwrap();

        // Run GC with zero grace period — orphan_pack should be deleted
        let mut state = new_gc_state_for_test();
        let report = reconcile_prefix_for_test(
            &content_store,
            &mut state,
            Duration::ZERO,
            100,
            false,
        )
        .await
        .unwrap();

        assert_eq!(report.packs_deleted(), 1, "only orphan_pack deleted");

        // Verify invariant: every pack in every manifest must exist in S3
        let surviving_packs = list_all_packs(&content_store).await.unwrap();
        let manifest_names = content_store.list_all_manifests().await.unwrap();
        for name in &manifest_names {
            if let Ok(Some((data, _))) = content_store.get_manifest(name).await {
                let vm = VolumeManifest::deserialize(&data).unwrap();
                for (cidx, pid) in vm.chunk_packs() {
                    assert!(
                        surviving_packs.contains(&(cidx, pid)),
                        "manifest '{}' references pack ({}, {:016x}) which was deleted by GC",
                        name, cidx, pid,
                    );
                }
            }
        }
    }

    // -----------------------------------------------------------------------
    // Regression: max_deletes must apply globally, not per-prefix.
    // -----------------------------------------------------------------------

    /// Before the fix, `run_gc` divided `max_deletes` evenly across all
    /// discovered prefixes (`per_prefix_budget = max_deletes / prefixes.len()`).
    /// With more prefixes than the budget allows (e.g. 10K prefixes vs the 100K
    /// default), this collapsed to zero per prefix and nothing got deleted.
    ///
    /// The post-fix budget is a single shared `AtomicUsize` claimed across all
    /// prefixes, so any prefix can spend the whole budget if no one else
    /// claims first. This test pins `max_deletes = 2` against 3 prefixes,
    /// each with one ready-to-delete pack. The naive division (2/3 = 0) would
    /// delete nothing; the shared budget deletes exactly 2.
    #[tokio::test]
    async fn test_gc_shared_budget_caps_total_deletes_across_prefixes() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let exports = ["test/exports/vm1", "test/exports/vm2", "test/exports/vm3"];
        let chunk_idx = 0u32;
        let dead: PackId = 0xDEAD_BEEF_DEAD_BEEF;

        // Each prefix: one dead pack + an empty manifest that references no packs.
        for &p in &exports {
            let cs = ContentStore::new_for_test(Arc::clone(&s3), p);
            cs.put_chunk_pack(chunk_idx, dead, vec![0u8; 100])
                .await
                .unwrap();
            let vm = VolumeManifest::new(1024 * 1024 * 1024, 131072);
            cs.heads()
                .unwrap()
                .create_unheld("vm", crate::block::fence::compose_token(1, 0), crate::head::HeadLife::Live, bytes::Bytes::from_static(b"{}"), vm.serialize().unwrap().into())
                .await
                .unwrap();
        }

        let stats = gc_orchestrate(
            &s3,
            "test",
            Duration::ZERO, // zero grace → eligible immediately
            2,              // global budget across all 3 prefixes
            false,
            None,
            None,
            &[],
            &crate::block::content_store::test_cond_delete(&s3), &test_collector(), &CancellationToken::new(),
        )
        .await
        .unwrap();

        assert_eq!(stats.prefixes_scanned, 3);
        assert_eq!(stats.dead_found, 3, "all three prefixes have one dead pack");
        assert_eq!(stats.eligible_for_deletion, 3);
        assert_eq!(
            stats.packs_deleted, 2,
            "shared budget should cap total deletes at 2 (not 0 from naive division)"
        );

        // Exactly one of the three packs should survive — confirms the cap.
        let mut survivors = 0;
        for &p in &exports {
            let cs = ContentStore::new_for_test(Arc::clone(&s3), p);
            if list_all_packs(&cs).await.unwrap().contains(&(chunk_idx, dead)) {
                survivors += 1;
            }
        }
        assert_eq!(survivors, 1, "exactly 1 pack should survive the budget cap");
    }

    // -----------------------------------------------------------------------
    // Regression: discover_s3_prefixes must not depend on the backend
    // paginating `list_with_delimiter`. An ObjectStore impl that returns a
    // single page used to silently truncate the prefix list at 1000 exports
    // (S3's default page size). After the fix, we use `list_with_offset`,
    // which is a Stream that must yield all matching keys per trait contract.
    // -----------------------------------------------------------------------

    /// Wraps `InMemory`, but `list_with_delimiter` returns only the first N
    /// entries with no continuation token — simulating a backend that does
    /// not paginate. All other methods delegate cleanly.
    #[derive(Debug)]
    struct TruncatingDelimiterStore {
        inner: InMemory,
        delimiter_cap: usize,
    }

    impl TruncatingDelimiterStore {
        fn new(delimiter_cap: usize) -> Self {
            Self {
                inner: InMemory::new(),
                delimiter_cap,
            }
        }
    }

    impl std::fmt::Display for TruncatingDelimiterStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "TruncatingDelimiterStore")
        }
    }

    #[async_trait]
    impl object_store::ObjectStore for TruncatingDelimiterStore {
        async fn put_opts(
            &self,
            location: &ObjectPath,
            payload: PutPayload,
            opts: PutOptions,
        ) -> ObjectStoreResult<PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &ObjectPath,
            opts: PutMultipartOptions,
        ) -> ObjectStoreResult<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &ObjectPath,
            options: GetOptions,
        ) -> ObjectStoreResult<GetResult> {
            self.inner.get_opts(location, options).await
        }

        async fn delete(&self, location: &ObjectPath) -> ObjectStoreResult<()> {
            self.inner.delete(location).await
        }

        fn list(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> ObjectStoreResult<ListResult> {
            let mut result = self.inner.list_with_delimiter(prefix).await?;
            result.common_prefixes.truncate(self.delimiter_cap);
            result.objects.truncate(self.delimiter_cap);
            Ok(result)
        }

        async fn copy(&self, from: &ObjectPath, to: &ObjectPath) -> ObjectStoreResult<()> {
            self.inner.copy(from, to).await
        }

        async fn copy_if_not_exists(
            &self,
            from: &ObjectPath,
            to: &ObjectPath,
        ) -> ObjectStoreResult<()> {
            self.inner.copy_if_not_exists(from, to).await
        }
    }

    #[tokio::test]
    async fn test_discover_s3_prefixes_robust_to_non_paginating_backend() {
        // Backend returns at most 2 common_prefixes from list_with_delimiter.
        let store = Arc::new(TruncatingDelimiterStore::new(2));
        let s3: Arc<dyn object_store::ObjectStore> = Arc::clone(&store) as _;

        // Create 5 distinct export prefixes, each with one manifest.
        let count = 5usize;
        for i in 0..count {
            let cs = ContentStore::new_for_test(Arc::clone(&s3), &format!("db/exports/vm{i:03}"));
            cs.put_manifest("m", b"x".to_vec(), None).await.unwrap();
        }

        let prefixes = discover_s3_prefixes(&*s3, "db").await.unwrap();
        assert_eq!(
            prefixes.len(),
            count,
            "discover_s3_prefixes must return all 5 prefixes regardless of \
             list_with_delimiter pagination behavior; got {:?}",
            prefixes
        );
        for i in 0..count {
            assert!(prefixes.contains(&format!("db/exports/vm{i:03}")));
        }
    }

    /// Sanity: many prefixes round-trip correctly through discover_s3_prefixes
    /// on InMemory (which paginates list naturally as a Stream).
    #[tokio::test]
    async fn test_discover_s3_prefixes_many_exports() {
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let count = 1500usize;
        for i in 0..count {
            let cs = ContentStore::new_for_test(Arc::clone(&s3), &format!("db/exports/vm{i:06}"));
            cs.put_manifest("m", b"x".to_vec(), None).await.unwrap();
        }
        let prefixes = discover_s3_prefixes(&*s3, "db").await.unwrap();
        assert_eq!(prefixes.len(), count);
    }

    /// The collector sweeps an index entry whose manifest is gone (the old delete order, then a crash: a purge lists manifests, so it never
    /// finds the entry) and keeps one whose manifest exists, one it cannot read or that does not name its own key, and one inside the grace
    /// period; a dry run and an empty budget delete nothing; a second pass finds nothing. red under `mut_sweep_ignores_manifest`,
    /// `mut_sweep_deletes_unknown` and `mut_sweep_ignores_age`.
    #[tokio::test]
    async fn test_the_gc_sweeps_an_orphaned_snapshot_index_entry_and_keeps_a_live_one() {
        use crate::block::registry::{snapshot_id, snapshot_index_path, SnapshotEntry};
        let s3: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let db = "test";
        let put = |path: ObjectPath, bytes: Vec<u8>| {
            let s3 = Arc::clone(&s3);
            async move { s3.put(&path, bytes.into()).await.unwrap() }
        };
        let entry = |volume: &str, sequence: u64| SnapshotEntry {
            id: snapshot_id(volume, 0x7e57u128, sequence),
            pool: "pool1".to_string(),
            volume: volume.to_string(),
            sequence,
            label: None,
            parent: None,
            inc: 0x7e57u128,
        };
        let idx = |volume: &str, sequence: u64| snapshot_index_path(db, &snapshot_id(volume, 0x7e57u128, sequence)).unwrap();
        let manifest = |volume: &str, sequence: u64| ObjectPath::from(format!("{db}/exports/pool1/{}", crate::block::manifest::snapshot_s3_key(volume, 0x7e57u128, sequence)));
        // live@3: entry and manifest. orphan@5: the entry only (its manifest was deleted first).
        for (volume, sequence, with_manifest) in [("live", 3, true), ("orphan", 5, false)] {
            put(idx(volume, sequence), serde_json::to_vec(&entry(volume, sequence)).unwrap()).await;
            if with_manifest {
                put(manifest(volume, sequence), b"manifest".to_vec()).await;
            }
        }
        // An entry that does not parse, and one whose fields name another key (and whose own manifest is absent): neither is read as "absent".
        put(idx("junk", 1), b"not json".to_vec()).await;
        put(idx("liar", 2), serde_json::to_vec(&entry("someone", 9)).unwrap()).await;
        let exists = |path: ObjectPath| {
            let s3 = Arc::clone(&s3);
            async move { s3.head(&path).await.is_ok() }
        };
        let live = idx("live", 3);
        let orphan = idx("orphan", 5);
        let sweep = |grace: Duration, max: usize, dry_run: bool| {
            let s3 = Arc::clone(&s3);
            async move { reconcile_snapshot_index(&s3, db, grace, &AtomicUsize::new(max), dry_run, None, &crate::block::content_store::test_cond_delete(&s3), &CancellationToken::new()).await.unwrap() }
        };

        // Inside the grace period nothing goes.
        let fresh = sweep(Duration::from_secs(3600), 100, false).await;
        assert_eq!((fresh.index_entries_checked, fresh.index_orphans_found, fresh.index_orphans_deleted), (4, 1, 0));
        assert!(exists(orphan.clone()).await, "a fresh entry waits out the grace period");
        // A dry run and an empty budget delete nothing.
        assert_eq!(sweep(Duration::ZERO, 100, true).await.index_orphans_deleted, 0);
        assert_eq!(sweep(Duration::ZERO, 0, false).await.index_orphans_deleted, 0);
        assert!(exists(orphan.clone()).await);
        // The real pass: the orphan goes; the live, unreadable and mismatched entries and the live manifest stay.
        let report = sweep(Duration::ZERO, 100, false).await;
        assert_eq!(report.index_orphans_deleted, 1);
        assert!(!exists(orphan).await, "the orphaned entry is swept");
        assert!(exists(live).await, "an entry whose manifest exists is never swept");
        assert!(exists(manifest("live", 3)).await);
        assert!(exists(idx("junk", 1)).await, "an unreadable entry is left");
        assert!(exists(idx("liar", 2)).await, "an entry that does not name its own key is left");
        // Idempotent: nothing more to find.
        let again = sweep(Duration::ZERO, 100, false).await;
        assert_eq!((again.index_orphans_found, again.index_orphans_deleted), (0, 0));
    }
}
