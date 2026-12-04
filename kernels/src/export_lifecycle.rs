//! The decisions of an export's lifecycle that decide whether data survives or a claim is true, as pure functions proven with Verus and
//! called verbatim by `glidefs` (`block/router.rs`, `block/api.rs`, `cli/server.rs`). Each is stated against a small model of the real events.
//!
//! * D, [`unwind_removes_local_files`] (`Router::cleanup_failed_create`): a create that fails after `create_export` replayed the WAL deletes
//!   the local files only when the cache owes the store nothing (no dirty, no syncing block). [`thm_d_recovery_data_is_never_deleted_before_it_is_durable`]
//!   proves it over `Acked` / `Flushed` / `Unwind`; [`lemma_flushed_then_unwind_removes_the_files`] is the liveness partner (a drained cache is
//!   cleaned, so a retry does not leak files).
//! * Bless drain, [`detach_kernel::drained`] (`Router::drain_cache`, shared by `drain_export`, the detach and the bless): a base manifest is
//!   published only after a pass that claimed no block and left none dirty or syncing ([`thm_a_published_base_has_every_block`]).
//! * W, [`mutation_gate`] (`Router::purge_export`, `Router::promote_export`): a purge or a promote is admitted only for a token at or above the
//!   one the store holds; a store that cannot be read refuses ([`thm_w_a_stale_holder_cannot_purge_or_promote`]); a refusal ends when the token
//!   catches up or the read succeeds ([`lemma_a_refused_mutation_is_admitted_once_its_token_catches_up`]).
//! * Detach tail, [`owed_after_close`] (`Router::teardown_export`): a detach whose cache did not close is never reported
//!   ([`thm_a_reported_detach_closed_its_cache`]).
//! * Lineage, [`lineage_record`] (snapshot entries, resize): a durable record carries the lineage the store holds; a read that failed
//!   refuses, never records "no lineage" ([`thm_a_record_never_states_less_lineage_than_the_store_holds`]).
//! * Boot, [`boot_verdict`] (`cli/server.rs`): the daemon serves only when every export its node owns was recovered and every static
//!   definition was saved ([`thm_a_node_serves_only_after_every_export_it_owns_was_recovered`]).
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red): `mut_unwind_removes_recovered_wal`, `mut_bless_drain_claimed_only`
//! (a `detach_kernel::drained` mutation), `mut_purge_admits_stale`, `mut_promote_admits_stale`, `mut_detach_forgives_failed_close`,
//! `mut_lineage_failed_is_none`, `mut_boot_serves_with_failures`.

use vstd::prelude::*;

#[allow(unused_imports)]
use crate::detach_kernel;
use crate::fence_kernel::{self, Fence};

verus! {

// ---------------------------------------------------------------------------------------------------------------------------------
// D: the unwind of a failed create
// ---------------------------------------------------------------------------------------------------------------------------------

/// The cache owes the store nothing: no block is dirty and none is syncing (a SYNCING block is evicted only once the manifest names it,
/// `flush_kernel::step`), so everything the WAL and cache files hold is in the store.
pub open spec fn nothing_owed(dirty: int, syncing: int) -> bool {
    dirty == 0 && syncing == 0
}

/// Whether the local files (cache, flushing, meta, WAL) of an export whose create failed may be deleted: `create_export` may have just replayed
/// a WAL of acked, unflushed writes into this cache, and the unwind skips the drain.
#[cfg(not(feature = "mut_unwind_removes_recovered_wal"))]
pub open spec fn unwind_removes_spec(dirty: int, syncing: int) -> bool {
    nothing_owed(dirty, syncing)
}

/// Mutation (today's behaviour): the unwind always deletes the files.
#[cfg(feature = "mut_unwind_removes_recovered_wal")]
pub open spec fn unwind_removes_spec(dirty: int, syncing: int) -> bool {
    true
}

pub fn unwind_removes_local_files(dirty: u64, syncing: u64) -> (remove: bool)
    ensures
        remove == unwind_removes_spec(dirty as int, syncing as int),
        remove ==> nothing_owed(dirty as int, syncing as int),
        nothing_owed(dirty as int, syncing as int) ==> remove,
{
    if cfg!(feature = "mut_unwind_removes_recovered_wal") {
        return true;
    }
    dirty == 0 && syncing == 0
}

/// One export's local state: blocks acked but not durable in the store, and whether the local files that hold them exist.
pub struct Local {
    pub dirty: int,
    pub syncing: int,
    pub files: bool,
}

pub enum LEvent {
    /// Blocks were acked into the cache: a write, or the WAL replayed by `create_export`. The files exist from then on.
    Acked { blocks: nat },
    /// A flush pass published the manifest naming every block: nothing is owed.
    Flushed,
    /// `cleanup_failed_create` ran: it asks the kernel and deletes the files when it says so.
    Unwind,
}

pub open spec fn lstep(s: Local, e: LEvent) -> Local {
    match e {
        LEvent::Acked { blocks } => Local { dirty: s.dirty + blocks, files: true, ..s },
        LEvent::Flushed => Local { dirty: 0, syncing: 0, ..s },
        LEvent::Unwind => if unwind_removes_spec(s.dirty, s.syncing) { Local { files: false, ..s } } else { s },
    }
}

/// Recovery data is never gone from disk before its blocks are durable.
pub open spec fn linv(s: Local) -> bool {
    &&& s.dirty >= 0
    &&& s.syncing >= 0
    &&& !s.files ==> nothing_owed(s.dirty, s.syncing)
}

pub open spec fn lstart() -> Local {
    Local { dirty: 0, syncing: 0, files: false }
}

pub proof fn lemma_every_local_event_keeps_the_invariant(s: Local, e: LEvent)
    requires
        linv(s),
    ensures
        linv(lstep(s, e)),
{
}

/// Theorem D: over every reachable state, an export whose local files are gone owes the store nothing.
pub proof fn thm_d_recovery_data_is_never_deleted_before_it_is_durable(s: Local)
    requires
        linv(s),
    ensures
        !s.files ==> s.dirty == 0 && s.syncing == 0,
{
}

pub proof fn lemma_the_local_start_is_in_the_invariant()
    ensures
        linv(lstart()),
{
}

/// Liveness: from any state, one flush pass and then the unwind leave no files behind (the refusal to delete ends when the drain finishes).
pub proof fn lemma_flushed_then_unwind_removes_the_files(s: Local)
    requires
        linv(s),
    ensures
        !lstep(lstep(s, LEvent::Flushed), LEvent::Unwind).files,
{
}

// ---------------------------------------------------------------------------------------------------------------------------------
// The bless drain: `detach_kernel::drained` ends it
// ---------------------------------------------------------------------------------------------------------------------------------

/// A drain pass ends the bless drain. `detach_kernel::drained` decides it for the bless as for the detach.
#[cfg(not(feature = "mut_bless_drain_claimed_only"))]
pub open spec fn bless_ready_spec(claimed: u64, dirty: u64, syncing: u64) -> bool {
    detach_kernel::drained_spec(claimed, dirty, syncing)
}

/// Mutation (today's bless loop): the drain ends when a pass claimed nothing, whatever stays dirty or syncing.
#[cfg(feature = "mut_bless_drain_claimed_only")]
pub open spec fn bless_ready_spec(claimed: u64, dirty: u64, syncing: u64) -> bool {
    claimed == 0
}

/// The bless of one image: the cache's counts, whether the last pass ended the drain, and, once the base manifest is published, how many blocks
/// it lacks (those not yet in the store).
pub struct Bless {
    pub dirty: int,
    pub syncing: int,
    pub ready: bool,
    pub published: bool,
    pub lacking: int,
}

pub enum BEvent {
    /// The image pull wrote blocks into the cache.
    Write { blocks: nat },
    /// A drain pass: it claimed `claimed` blocks and left `dirty` and `syncing`.
    Pass { claimed: u64, dirty: u64, syncing: u64 },
    /// The base manifest `bases/{name}` was serialized and put.
    Publish,
}

pub open spec fn benabled(b: Bless, e: BEvent) -> bool {
    match e {
        BEvent::Write { .. } => !b.published,
        BEvent::Pass { .. } => !b.published,
        BEvent::Publish => b.ready && !b.published,
    }
}

pub open spec fn bstep(b: Bless, e: BEvent) -> Bless {
    match e {
        BEvent::Write { blocks } => Bless { dirty: b.dirty + blocks, ready: false, ..b },
        BEvent::Pass { claimed, dirty, syncing } => Bless {
            dirty: dirty as int,
            syncing: syncing as int,
            ready: bless_ready_spec(claimed, dirty, syncing),
            ..b
        },
        BEvent::Publish => Bless { published: true, lacking: b.dirty + b.syncing, ..b },
    }
}

pub open spec fn binv(b: Bless) -> bool {
    &&& b.dirty >= 0
    &&& b.syncing >= 0
    &&& b.ready ==> nothing_owed(b.dirty, b.syncing)
    &&& b.published ==> b.lacking == 0
}

pub open spec fn bstart() -> Bless {
    Bless { dirty: 0, syncing: 0, ready: false, published: false, lacking: 0 }
}

pub proof fn lemma_the_bless_start_is_in_the_invariant()
    ensures
        binv(bstart()),
{
}

pub proof fn lemma_every_bless_event_keeps_the_invariant(b: Bless, e: BEvent)
    requires
        binv(b),
        benabled(b, e),
    ensures
        binv(bstep(b, e)),
{
}

/// A blessed base lacks no block: it is published only after a drain pass that claimed none and left none dirty or syncing.
pub proof fn thm_a_published_base_has_every_block(b: Bless)
    requires
        binv(b),
    ensures
        b.published ==> b.lacking == 0,
{
}

/// Liveness: a pass that claims nothing and leaves nothing owed enables the publish (the drain ends under the fairness axiom that a flush
/// pass eventually moves every dirty block to the store, as `drain_export`'s 100 passes assume).
pub proof fn lemma_a_clean_pass_enables_the_publish(b: Bless)
    requires
        binv(b),
        !b.published,
    ensures
        benabled(bstep(b, BEvent::Pass { claimed: 0, dirty: 0, syncing: 0 }), BEvent::Publish),
{
}

// ---------------------------------------------------------------------------------------------------------------------------------
// W: a purge or a promote needs a current token
// ---------------------------------------------------------------------------------------------------------------------------------

/// What the store says the volume's holder token is, read from its manifest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stored {
    /// The manifest holds this token.
    Token { generation: u64, lease_revision: u64 },
    /// The store has no manifest: no holder has stamped the volume, so there is no token to be stale against.
    Unfenced,
    /// The read failed or the manifest does not parse: the holder is unknown.
    Unreadable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mutation {
    /// `DELETE /api/exports/{name}?purge=true`.
    Purge,
    /// `POST /api/exports/{name}/promote`.
    Promote,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Gate {
    Admit,
    /// A newer token owns the volume (proven bad, 409): retrying with the same token cannot succeed.
    Stale,
    /// The holder could not be read (transient, 503): retry.
    Unavailable,
}

pub open spec fn token_admitted(stored: Stored, my_generation: u64, my_lease_revision: u64) -> bool {
    match stored {
        Stored::Token { generation, lease_revision } => fence_kernel::attach_spec(
            fence_kernel::compose_spec(generation, lease_revision) as u128,
            fence_kernel::compose_spec(my_generation, my_lease_revision) as u128,
        ) == Fence::Grant,
        Stored::Unfenced => true,
        Stored::Unreadable => false,
    }
}

#[cfg(not(any(feature = "mut_purge_admits_stale", feature = "mut_promote_admits_stale")))]
pub open spec fn gate_spec(op: Mutation, stored: Stored, my_generation: u64, my_lease_revision: u64) -> Gate {
    match stored {
        Stored::Unreadable => Gate::Unavailable,
        _ => if token_admitted(stored, my_generation, my_lease_revision) { Gate::Admit } else { Gate::Stale },
    }
}

/// Mutation (today's behaviour of a purge): a stale token purges.
#[cfg(all(feature = "mut_purge_admits_stale", not(feature = "mut_promote_admits_stale")))]
pub open spec fn gate_spec(op: Mutation, stored: Stored, my_generation: u64, my_lease_revision: u64) -> Gate {
    match stored {
        Stored::Unreadable => Gate::Unavailable,
        _ => if token_admitted(stored, my_generation, my_lease_revision) || op == Mutation::Purge { Gate::Admit } else { Gate::Stale },
    }
}

/// Mutation (today's behaviour of a promote): a stale token promotes.
#[cfg(all(feature = "mut_promote_admits_stale", not(feature = "mut_purge_admits_stale")))]
pub open spec fn gate_spec(op: Mutation, stored: Stored, my_generation: u64, my_lease_revision: u64) -> Gate {
    match stored {
        Stored::Unreadable => Gate::Unavailable,
        _ => if token_admitted(stored, my_generation, my_lease_revision) || op == Mutation::Promote { Gate::Admit } else { Gate::Stale },
    }
}

#[cfg(all(feature = "mut_promote_admits_stale", feature = "mut_purge_admits_stale"))]
pub open spec fn gate_spec(op: Mutation, stored: Stored, my_generation: u64, my_lease_revision: u64) -> Gate {
    match stored {
        Stored::Unreadable => Gate::Unavailable,
        _ => Gate::Admit,
    }
}

pub fn mutation_gate(op: Mutation, stored: Stored, my_generation: u64, my_lease_revision: u64) -> (g: Gate)
    ensures
        g == gate_spec(op, stored, my_generation, my_lease_revision),
        g == Gate::Admit ==> token_admitted(stored, my_generation, my_lease_revision),
        token_admitted(stored, my_generation, my_lease_revision) ==> g == Gate::Admit,
        g == Gate::Unavailable <==> stored == Stored::Unreadable,
{
    match stored {
        Stored::Unreadable => Gate::Unavailable,
        Stored::Unfenced => Gate::Admit,
        Stored::Token { generation, lease_revision } => {
            // `mut_purge_admits_stale` / `mut_promote_admits_stale`: the holder's token is not asked for.
            if cfg!(feature = "mut_purge_admits_stale") && op == Mutation::Purge {
                return Gate::Admit;
            }
            if cfg!(feature = "mut_promote_admits_stale") && op == Mutation::Promote {
                return Gate::Admit;
            }
            match fence_kernel::fence_attach(generation, lease_revision, my_generation, my_lease_revision) {
                Fence::Grant => Gate::Admit,
                Fence::Reject => Gate::Stale,
            }
        },
    }
}

/// A volume's holder token `(generation, lease_revision)`, and the token the last purge or promote was admitted with and the composite holder
/// token at that moment.
pub struct Vol {
    pub holder_generation: u64,
    pub holder_lease_revision: u64,
    pub mutated: bool,
    pub by: int,
    pub over: int,
}

pub enum VEvent {
    /// A holder with a token at or above the stored one seized the volume.
    Seize { generation: u64, lease_revision: u64 },
    /// A purge or a promote carrying a token, against a store whose read succeeded (`Token`) or failed.
    Mutate { op: Mutation, generation: u64, lease_revision: u64, read_ok: bool },
}

pub open spec fn vstep(v: Vol, e: VEvent) -> Vol {
    match e {
        VEvent::Seize { generation, lease_revision } => if fence_kernel::compose_spec(generation, lease_revision) >= fence_kernel::compose_spec(v.holder_generation, v.holder_lease_revision) {
            Vol { holder_generation: generation, holder_lease_revision: lease_revision, ..v }
        } else {
            v
        },
        VEvent::Mutate { op, generation, lease_revision, read_ok } => {
            let read = if read_ok {
                Stored::Token { generation: v.holder_generation, lease_revision: v.holder_lease_revision }
            } else {
                Stored::Unreadable
            };
            if gate_spec(op, read, generation, lease_revision) == Gate::Admit {
                Vol {
                    mutated: true,
                    by: fence_kernel::compose_spec(generation, lease_revision),
                    over: fence_kernel::compose_spec(v.holder_generation, v.holder_lease_revision),
                    ..v
                }
            } else {
                v
            }
        },
    }
}

pub open spec fn vinv(v: Vol) -> bool {
    v.mutated ==> v.by >= v.over
}

pub proof fn lemma_every_volume_event_keeps_the_invariant(v: Vol, e: VEvent)
    requires
        vinv(v),
    ensures
        vinv(vstep(v, e)),
{
    match e {
        VEvent::Mutate { op, generation, lease_revision, read_ok } => {
            if read_ok {
                fence_kernel::lemma_token_order(v.holder_generation, v.holder_lease_revision, generation, lease_revision);
            }
        },
        _ => {},
    }
}

/// Theorem W for the two mutations the router did not fence: a purge or promote that took effect carried a token at or above the one the
/// store held when it did. A stale holder (a lower token) cannot purge a volume or flip it read-write, and an unreadable store admits nothing.
pub proof fn thm_w_a_stale_holder_cannot_purge_or_promote(
    op: Mutation,
    stored: Stored,
    my_generation: u64,
    my_lease_revision: u64,
)
    ensures
        gate_spec(op, stored, my_generation, my_lease_revision) == Gate::Admit ==> token_admitted(stored, my_generation, my_lease_revision),
        stored is Token && gate_spec(op, stored, my_generation, my_lease_revision) == Gate::Admit ==> fence_kernel::compose_spec(my_generation, my_lease_revision)
            >= fence_kernel::compose_spec(stored->Token_generation, stored->Token_lease_revision),
        stored == Stored::Unreadable ==> gate_spec(op, stored, my_generation, my_lease_revision) != Gate::Admit,
{
    if stored is Token {
        fence_kernel::lemma_token_order(stored->Token_generation, stored->Token_lease_revision, my_generation, my_lease_revision);
    }
}

/// Liveness: a refusal ends. `Stale` is admitted once the caller's token catches up to the holder's (the fence's own completeness,
/// `fence_kernel::thm_a_caught_up_token_is_admitted`); `Unavailable` is admitted once the read succeeds (it depends on the read alone).
pub proof fn lemma_a_refused_mutation_is_admitted_once_its_token_catches_up(op: Mutation, generation: u64, lease_revision: u64)
    ensures
        gate_spec(op, Stored::Token { generation, lease_revision }, generation, lease_revision) == Gate::Admit,
        gate_spec(op, Stored::Unfenced, 0, 0) == Gate::Admit,
{
}

// ---------------------------------------------------------------------------------------------------------------------------------
// The detach tail: the cache closed
// ---------------------------------------------------------------------------------------------------------------------------------

/// What the detach still owes after the teardown tried to close the cache (`cache.shutdown()` saved its metadata and the typestate moved
/// to Draining): the blocks `remaining` already owed, or one when the close failed, so `detach_kernel::detach_reported` cannot report.
pub open spec fn owed_spec(remaining: u64, closed: bool) -> u64 {
    if remaining > 0 { remaining } else if closed { 0 } else { 1 }
}

pub fn owed_after_close(remaining: u64, closed: bool) -> (owed: u64)
    ensures
        owed == owed_spec(remaining, closed),
{
    // `mut_detach_forgives_failed_close`: a cache that failed to close owes nothing.
    if cfg!(feature = "mut_detach_forgives_failed_close") {
        return remaining;
    }
    if remaining > 0 {
        remaining
    } else if closed {
        0
    } else {
        1
    }
}

/// A reported detach flushed everything and closed its cache.
pub proof fn thm_a_reported_detach_closed_its_cache(remaining: u64, closed: bool)
    ensures
        owed_spec(remaining, closed) == 0 ==> remaining == 0 && closed,
        remaining == 0 && closed ==> owed_spec(remaining, closed) == 0,
{
}

// ---------------------------------------------------------------------------------------------------------------------------------
// Lineage: a durable record never states less than the store holds
// ---------------------------------------------------------------------------------------------------------------------------------

/// What reading the volume's `export.json` returned. `Missing` is a definition that holds no lineage (never saved, or purged); only a read
/// that failed leaves the lineage unknown.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DefRead {
    /// The definition names a source.
    Source,
    /// The definition has no source.
    NoSource,
    /// The store has no definition: it holds no lineage.
    Missing,
    /// The read failed (transient) or the definition does not parse (proven bad): the lineage is unknown.
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lineage {
    /// Record the source the definition names.
    WithSource,
    /// Record no source: the definition has none.
    WithoutSource,
    /// Record nothing: the lineage is unknown (the read failed); the caller returns the read's own error.
    Refuse,
}

#[cfg(not(feature = "mut_lineage_failed_is_none"))]
pub open spec fn lineage_spec(r: DefRead) -> Lineage {
    match r {
        DefRead::Source => Lineage::WithSource,
        DefRead::NoSource | DefRead::Missing => Lineage::WithoutSource,
        DefRead::Failed => Lineage::Refuse,
    }
}

/// Mutation (today's `.ok().flatten()`): a failed or empty read records no lineage.
#[cfg(feature = "mut_lineage_failed_is_none")]
pub open spec fn lineage_spec(r: DefRead) -> Lineage {
    match r {
        DefRead::Source => Lineage::WithSource,
        DefRead::NoSource | DefRead::Missing | DefRead::Failed => Lineage::WithoutSource,
    }
}

pub fn lineage_record(r: DefRead) -> (l: Lineage)
    ensures
        l == lineage_spec(r),
        l == Lineage::WithSource ==> r == DefRead::Source,
        l == Lineage::WithoutSource ==> (r == DefRead::NoSource || r == DefRead::Missing),
        r != DefRead::Failed ==> l != Lineage::Refuse,
        l == Lineage::Refuse ==> r == DefRead::Failed,
{
    match r {
        DefRead::Source => Lineage::WithSource,
        DefRead::NoSource | DefRead::Missing => Lineage::WithoutSource,
        DefRead::Failed => {
            if cfg!(feature = "mut_lineage_failed_is_none") {
                return Lineage::WithoutSource;
            }
            Lineage::Refuse
        },
    }
}

/// A record of a volume's lineage (a snapshot entry's parent, the export.json a resize rewrites) states what the store holds: with a source only
/// if the definition had one, without only if it had none. `store_has_source` is the definition's truth; a read is `Source`/`NoSource`/`Missing`
/// only when it saw that truth (a missing definition holds no source), and `Failed` whatever the truth is.
pub proof fn thm_a_record_never_states_less_lineage_than_the_store_holds(store_has_source: bool, r: DefRead)
    requires
        r == DefRead::Source ==> store_has_source,
        r == DefRead::NoSource ==> !store_has_source,
        r == DefRead::Missing ==> !store_has_source,
    ensures
        lineage_spec(r) == Lineage::WithSource ==> store_has_source,
        lineage_spec(r) == Lineage::WithoutSource ==> !store_has_source,
{
}

// ---------------------------------------------------------------------------------------------------------------------------------
// Boot: the node serves only what it recovered
// ---------------------------------------------------------------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Boot {
    Serve,
    /// Boot fails with a typed error; the supervisor retries it.
    Refuse,
}

pub open spec fn failures_spec(map_unreadable: u64, load_failed: u64, create_failed: u64, save_failed: u64) -> int {
    map_unreadable as int + load_failed as int + create_failed as int + save_failed as int
}

#[cfg(not(feature = "mut_boot_serves_with_failures"))]
pub open spec fn boot_spec(map_unreadable: u64, load_failed: u64, create_failed: u64, save_failed: u64) -> Boot {
    if failures_spec(map_unreadable, load_failed, create_failed, save_failed) == 0 { Boot::Serve } else { Boot::Refuse }
}

/// Mutation (today's boot): every failure is a warning and the daemon serves what it has.
#[cfg(feature = "mut_boot_serves_with_failures")]
pub open spec fn boot_spec(map_unreadable: u64, load_failed: u64, create_failed: u64, save_failed: u64) -> Boot {
    Boot::Serve
}

/// Whether the daemon serves after recovering this node's exports (`map_unreadable`: a device map that is corrupt or unreadable, so the set
/// of exports the node owns is unknown; `load_failed`: a mapped export whose definition could not be read; `create_failed`: a recovery
/// (`create_export`: WAL replay, manifest load) that failed; `save_failed`: a static export whose definition could not be saved).
pub fn boot_verdict(map_unreadable: u64, load_failed: u64, create_failed: u64, save_failed: u64) -> (b: Boot)
    ensures
        b == boot_spec(map_unreadable, load_failed, create_failed, save_failed),
        b == Boot::Serve ==> failures_spec(map_unreadable, load_failed, create_failed, save_failed) == 0,
        failures_spec(map_unreadable, load_failed, create_failed, save_failed) == 0 ==> b == Boot::Serve,
{
    if cfg!(feature = "mut_boot_serves_with_failures") {
        return Boot::Serve;
    }
    if map_unreadable == 0 && load_failed == 0 && create_failed == 0 && save_failed == 0 {
        Boot::Serve
    } else {
        Boot::Refuse
    }
}

pub proof fn thm_a_node_serves_only_after_every_export_it_owns_was_recovered(
    map_unreadable: u64,
    load_failed: u64,
    create_failed: u64,
    save_failed: u64,
)
    ensures
        boot_spec(map_unreadable, load_failed, create_failed, save_failed) == Boot::Serve ==> failures_spec(
            map_unreadable,
            load_failed,
            create_failed,
            save_failed,
        ) == 0,
        failures_spec(map_unreadable, load_failed, create_failed, save_failed) == 0 ==> boot_spec(
            map_unreadable,
            load_failed,
            create_failed,
            save_failed,
        ) == Boot::Serve,
{
}

} // verus!
