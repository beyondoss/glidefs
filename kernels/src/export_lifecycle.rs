//! The decisions of an export's lifecycle that decide whether data survives or a claim is true, as pure functions proven with Verus and
//! called verbatim by `glidefs` (`block/router.rs`, `block/api.rs`, `cli/server.rs`). Each is stated against a small model of the real events.
//!
//! * D, [`unwind_removes_local_files`] (`Router::cleanup_failed_create`): a create that fails after `create_export` replayed the WAL deletes
//!   the local files only when the cache owes the store nothing (no dirty, no syncing block). [`thm_d_recovery_data_is_never_deleted_before_it_is_durable`]
//!   proves it over `Acked` / `Flushed` / `Unwind`; [`lemma_flushed_then_unwind_removes_the_files`] is the liveness partner (a drained cache is
//!   cleaned, so a retry does not leak files).
//! * [`local_files_done`] (`Router::remove_local_files`): a purge, unwind or handoff forget of an export's local files is done only with every file
//!   gone ([`thm_a_removal_is_done_only_with_every_local_file_gone`]; a retry without failures is done: [`lemma_a_removal_retried_without_failures_is_done`]).
//! * Bless drain, [`detach_kernel::drained`] (`Router::drain_cache`, shared by `drain_export`, the detach and the bless): a base manifest is
//!   published only after a pass that claimed no block and left none dirty or syncing ([`thm_a_published_base_has_every_block`]).
//! * W, [`mutation_gate`] (`Router::purge_export`, `Router::promote_export`): a purge or a promote is admitted only for a token at or above the
//!   one the store holds; a store that cannot be read refuses ([`thm_w_a_stale_holder_cannot_purge_or_promote`]); a refusal ends when the token
//!   catches up or the read succeeds ([`lemma_a_refused_mutation_is_admitted_once_its_token_catches_up`]).
//! * Detach tail, [`owed_after_close`] (`Router::teardown_export`): a detach whose cache did not close is never reported
//!   ([`thm_a_reported_detach_closed_its_cache`]).
//! * Lineage, [`lineage_record`] (snapshot entries): a durable record carries the lineage the store holds; a read that failed
//!   refuses, never records "no lineage" ([`thm_a_record_never_states_less_lineage_than_the_store_holds`]).
//! * R, [`resize_plan`] (`Router::resize_export`): a resize writes only for a holder that was not replaced, with the token it holds, and only
//!   to grow ([`thm_a_resize_runs_under_the_holders_token`]; liveness: [`lemma_the_holders_resize_is_admitted`]; `mut_resize_drops_the_token`).
//! * Boot, [`boot_fate`] (`cli/server.rs`): an export serves only after it was recovered with its definition saved; a withheld export answers a typed
//!   error and is retried while the others serve ([`thm_an_export_serves_only_after_it_was_recovered`]).
//! * Purge claim ([`thm_no_attach_after_a_purge_claim`]): a purge stamps the Purging record with a conditional PUT before it deletes.
//!
//! * N4, [`lifecycle_gate`]: a resize is one lifecycle state of the name: it refuses create, attach, detach, purge, promote and a second resize
//!   ([`thm_no_operation_runs_inside_a_resize`]; the release ends it: [`lemma_a_resize_that_ends_releases_its_claim`]; `mut_n4_today`).
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red): `mut_unwind_removes_recovered_wal`, `mut_bless_drain_claimed_only`
//! (a `detach_kernel::drained` mutation), `mut_purge_admits_stale`, `mut_promote_admits_stale`, `mut_detach_forgives_failed_close`,
//! `mut_lineage_failed_is_none`, `mut_boot_serves_unrecovered`, `mut_detach_forgives_held_cache`, `mut_local_remove_forgiven`.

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

/// A removal of an export's local files (`Router::remove_local_files`: purge, failed-create unwind, handoff forget) is done exactly when no
/// file's removal failed. A file that is already gone is not a failure. A failed one stays on disk: a purge that reported done would leave a
/// deleted volume's cache and WAL for the next create of the name to replay.
#[cfg(not(feature = "mut_local_remove_forgiven"))]
pub open spec fn local_files_done_spec(failed: int) -> bool {
    failed == 0
}

/// Mutation (today's behaviour): a failed removal is logged and the removal is reported done.
#[cfg(feature = "mut_local_remove_forgiven")]
pub open spec fn local_files_done_spec(failed: int) -> bool {
    true
}

pub fn local_files_done(failed: u64) -> (done: bool)
    ensures
        done == local_files_done_spec(failed as int),
        done ==> failed == 0,
        failed == 0 ==> done,
{
    if cfg!(feature = "mut_local_remove_forgiven") {
        return true;
    }
    failed == 0
}

/// A removal is reported done only with every file gone.
pub proof fn thm_a_removal_is_done_only_with_every_local_file_gone(failed: int)
    ensures
        local_files_done_spec(failed) ==> failed == 0,
{
}

/// Liveness: a removal retried once nothing fails is done (the refusal ends when the cause is cleared).
pub proof fn lemma_a_removal_retried_without_failures_is_done()
    ensures
        local_files_done_spec(0),
{
}

// ---------------------------------------------------------------------------------------------------------------------------------
// The bless drain: `detach_kernel::drained` ends it
// ---------------------------------------------------------------------------------------------------------------------------------

/// Whether a drain pass ends the bless drain: the detach's rule (`detach_kernel::drained_spec`).
#[cfg(not(feature = "mut_bless_drain_claimed_only"))]
pub open spec fn bless_ready_spec(claimed: u64, dirty: u64, syncing: u64) -> bool {
    detach_kernel::drained_spec(claimed, dirty, syncing)
}

/// Mutation (today's bless loop): the drain ends when a pass claimed nothing, whatever stays dirty or syncing.
#[cfg(feature = "mut_bless_drain_claimed_only")]
pub open spec fn bless_ready_spec(claimed: u64, dirty: u64, syncing: u64) -> bool {
    claimed == 0
}

/// The bless drain's decision, called by `Router::drain_cache` for a bless (a detach passes `detach_kernel::drained` to the same loop). It is
/// the detach's own kernel, so what a bless publishes is what a detach would report.
pub fn bless_drained(claimed: u64, dirty: u64, syncing: u64) -> (done: bool)
    ensures
        done == bless_ready_spec(claimed, dirty, syncing),
        done ==> claimed == 0 && dirty == 0 && syncing == 0,
{
    if cfg!(feature = "mut_bless_drain_claimed_only") {
        return claimed == 0;
    }
    detach_kernel::drained(claimed, dirty, syncing)
}

/// The bless of one image: the cache's counts, the last pass's claim count, whether it ended the drain, and, once the base manifest is
/// published, how many blocks it lacks (not yet in the store) and what the last pass had claimed.
pub struct Bless {
    pub dirty: int,
    pub syncing: int,
    pub claimed_last: int,
    pub ready: bool,
    pub published: bool,
    pub lacking: int,
    pub claimed_at_publish: int,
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
            claimed_last: claimed as int,
            ready: bless_ready_spec(claimed, dirty, syncing),
            ..b
        },
        BEvent::Publish => Bless { published: true, lacking: b.dirty + b.syncing, claimed_at_publish: b.claimed_last, ..b },
    }
}

pub open spec fn binv(b: Bless) -> bool {
    &&& b.dirty >= 0
    &&& b.syncing >= 0
    &&& b.ready ==> nothing_owed(b.dirty, b.syncing) && b.claimed_last == 0
    &&& b.published ==> b.lacking == 0 && b.claimed_at_publish == 0
}

pub open spec fn bstart() -> Bless {
    Bless { dirty: 0, syncing: 0, claimed_last: 0, ready: false, published: false, lacking: 0, claimed_at_publish: 0 }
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

/// A blessed base is published only after a drain pass that claimed no block and left none dirty or syncing (so it lacks no block).
pub proof fn thm_a_published_base_has_every_block(b: Bless)
    requires
        binv(b),
    ensures
        b.published ==> b.claimed_at_publish == 0 && b.lacking == 0,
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
// W: a purge or a promote needs a current token; a purge claims the volume before it deletes
// ---------------------------------------------------------------------------------------------------------------------------------

/// What the store says the volume's holder token is, read from its manifest. The token `(u64::MAX, u64::MAX)` is the Purging record: a purge
/// stamped it with a conditional PUT (If-Match on the ETag it read, or create-if-absent) before it deleted anything. Every attach carries a
/// token below it (AX-token-below-seal: placement generations are never `u64::MAX`), so the attach fence refuses it, and a promote refuses it here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stored {
    /// The manifest holds this token.
    Token { generation: u64, lease_revision: u64 },
    /// The store has no manifest: no holder has stamped the volume.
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
    /// A promote is admitted.
    Admit,
    /// A purge is admitted and must first claim the volume: stamp the Purging record (conditional on what it read), then delete.
    Claim,
    /// The volume is already Purging (an earlier purge claimed it and did not finish): the purge resumes without a claim.
    Resume,
    /// A newer token owns the volume, or it is Purging and this is a promote (proven bad, 409).
    Stale,
    /// The holder could not be read (transient, 503): retry.
    Unavailable,
    /// A resize holds the name: every other lifecycle op waits for it to end (409, retry).
    Resizing,
}

pub open spec fn is_sealed(generation: u64, lease_revision: u64) -> bool {
    generation == 0xFFFF_FFFF_FFFF_FFFFu64 && lease_revision == 0xFFFF_FFFF_FFFF_FFFFu64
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

/// Mutation (origin/main): the op never reads the holder's token. A purge goes ahead without a claim, a promote flips, whatever the store holds
/// (an unreadable or Purging record included).
#[cfg(any(feature = "mut_purge_admits_stale", feature = "mut_promote_admits_stale"))]
pub open spec fn forgiven_spec(op: Mutation) -> bool {
    (op == Mutation::Purge && cfg!(feature = "mut_purge_admits_stale")) || (op == Mutation::Promote && cfg!(feature = "mut_promote_admits_stale"))
}

#[cfg(not(any(feature = "mut_purge_admits_stale", feature = "mut_promote_admits_stale")))]
pub open spec fn forgiven_spec(op: Mutation) -> bool {
    false
}

pub open spec fn gate_spec(op: Mutation, stored: Stored, my_generation: u64, my_lease_revision: u64) -> Gate {
    if forgiven_spec(op) {
        match op {
            Mutation::Purge => Gate::Claim,
            Mutation::Promote => Gate::Admit,
        }
    } else {
        match stored {
            Stored::Unreadable => Gate::Unavailable,
            Stored::Token { generation, lease_revision } if is_sealed(generation, lease_revision) => match op {
                Mutation::Purge => Gate::Resume,
                Mutation::Promote => Gate::Stale,
            },
            _ => if !token_admitted(stored, my_generation, my_lease_revision) {
                Gate::Stale
            } else {
                match op {
                    Mutation::Purge => Gate::Claim,
                    Mutation::Promote => Gate::Admit,
                }
            },
        }
    }
}

pub fn mutation_gate(op: Mutation, stored: Stored, my_generation: u64, my_lease_revision: u64) -> (g: Gate)
    ensures
        g == gate_spec(op, stored, my_generation, my_lease_revision),
        (g == Gate::Admit || g == Gate::Claim) ==> token_admitted(stored, my_generation, my_lease_revision),
        g == Gate::Resume ==> op == Mutation::Purge && stored is Token && is_sealed(stored->Token_generation, stored->Token_lease_revision),
        g == Gate::Unavailable <==> stored == Stored::Unreadable,
{
    // `mut_purge_admits_stale` / `mut_promote_admits_stale`: today, the holder's token is not read.
    if cfg!(feature = "mut_purge_admits_stale") && op == Mutation::Purge {
        return Gate::Claim;
    }
    if cfg!(feature = "mut_promote_admits_stale") && op == Mutation::Promote {
        return Gate::Admit;
    }
    match stored {
        Stored::Unreadable => Gate::Unavailable,
        Stored::Unfenced => match op {
            Mutation::Purge => Gate::Claim,
            Mutation::Promote => Gate::Admit,
        },
        Stored::Token { generation, lease_revision } => {
            if generation == 0xFFFF_FFFF_FFFF_FFFFu64 && lease_revision == 0xFFFF_FFFF_FFFF_FFFFu64 {
                return match op {
                    Mutation::Purge => Gate::Resume,
                    Mutation::Promote => Gate::Stale,
                };
            }
            match fence_kernel::fence_attach(generation, lease_revision, my_generation, my_lease_revision) {
                Fence::Reject => Gate::Stale,
                Fence::Grant => match op {
                    Mutation::Purge => Gate::Claim,
                    Mutation::Promote => Gate::Admit,
                },
            }
        },
    }
}

/// Whether the store accepts a stamp in this mode against the record as it is now.
pub open spec fn stamp_ok(v: V, m: fence_kernel::PutMode) -> bool {
    match m {
        fence_kernel::PutMode::Create => !v.exists,
        fence_kernel::PutMode::IfMatch => v.exists && v.ver == v.av,
        #[cfg(feature = "mut_attach_stamp_unconditional")]
        fence_kernel::PutMode::Overwrite => true,
    }
}

/// One volume's store record and one purge. `ver` is the manifest's ETag (every write changes it); `read` records what the purge's last read saw.
pub struct V {
    pub hg: u64,
    pub hl: u64,
    pub ver: int,
    pub claimed: bool,
    pub deleted: bool,
    pub read: bool,
    pub sg: u64,
    pub sl: u64,
    pub sv: int,
    pub by: int,
    pub over: int,
    /// A manifest exists.
    pub exists: bool,
    /// The attach's last read: whether it found a manifest (so holds an ETag), its holder token and its ETag.
    pub a_read: bool,
    pub a_known: bool,
    pub ag: u64,
    pub al: u64,
    pub av: int,
}

pub enum VEvent {
    /// The attach reads the record (fence check against the holder it saw).
    AttachRead,
    /// An attach carrying a token (below the seal), granted by the fence against what it read, stamps its token in the kernel's put mode.
    Seize { g: u64, l: u64 },
    /// The purge reads the record and its ETag.
    Read,
    /// The purge's conditional PUT of the Purging record, carrying the purge's token; it succeeds only on the ETag it read.
    Claim { g: u64, l: u64 },
    /// The purge deletes the manifest, snapshots, index entries and definition.
    Delete,
}

pub open spec fn venabled(v: V, e: VEvent) -> bool {
    match e {
        VEvent::AttachRead => true,
        VEvent::Seize { g, l } => v.a_read && g < 0xFFFF_FFFF_FFFF_FFFFu64 && fence_kernel::compose_spec(g, l) >= fence_kernel::compose_spec(v.ag, v.al)
            && stamp_ok(v, fence_kernel::stamp_mode_spec(v.a_known)),
        VEvent::Read => true,
        VEvent::Claim { g, l } => v.read && v.ver == v.sv && gate_spec(Mutation::Purge, Stored::Token { generation: v.sg, lease_revision: v.sl }, g, l)
            == Gate::Claim,
        VEvent::Delete => v.claimed,
    }
}

pub open spec fn vstep(v: V, e: VEvent) -> V {
    match e {
        VEvent::AttachRead => V { a_read: true, a_known: v.exists, ag: v.hg, al: v.hl, av: v.ver, ..v },
        VEvent::Seize { g, l } => V { hg: g, hl: l, ver: v.ver + 1, exists: true, ..v },
        VEvent::Read => V { read: true, sg: v.hg, sl: v.hl, sv: v.ver, ..v },
        VEvent::Claim { g, l } => V {
            hg: 0xFFFF_FFFF_FFFF_FFFFu64,
            hl: 0xFFFF_FFFF_FFFF_FFFFu64,
            ver: v.ver + 1,
            exists: true,
            claimed: true,
            by: fence_kernel::compose_spec(g, l),
            over: fence_kernel::compose_spec(v.hg, v.hl),
            ..v
        },
        VEvent::Delete => V { deleted: true, ..v },
    }
}

pub open spec fn vinv(v: V) -> bool {
    &&& v.claimed ==> is_sealed(v.hg, v.hl)
    &&& v.deleted ==> v.claimed
    &&& v.claimed ==> v.by >= v.over
    &&& v.sv <= v.ver
    &&& (v.read && v.ver == v.sv) ==> (v.sg == v.hg && v.sl == v.hl)
    &&& v.claimed ==> v.exists
    &&& v.av <= v.ver
    &&& (v.a_read && v.a_known && v.ver == v.av) ==> (v.ag == v.hg && v.al == v.hl)
}

pub proof fn lemma_every_purge_event_keeps_the_invariant(v: V, e: VEvent)
    requires
        vinv(v),
        venabled(v, e),
    ensures
        vinv(vstep(v, e)),
{
    match e {
        VEvent::Seize { g, l } => {
            fence_kernel::lemma_token_order(g, l, 0xFFFF_FFFF_FFFF_FFFFu64, 0xFFFF_FFFF_FFFF_FFFFu64);
            if v.claimed {
                fence_kernel::lemma_token_order(v.ag, v.al, g, l);
            }
        },
        VEvent::Claim { g, l } => {
            fence_kernel::lemma_token_order(v.sg, v.sl, g, l);
        },
        _ => {},
    }
}

/// No attach is admitted after a purge's claim succeeded, whatever it read before: the Purging record outranks every token an attach can carry,
/// and the attach's stamp (`fence_kernel::attach_seize`'s verdict) is `Create` (fails, the record exists) or `IfMatch` on the version it read (fails, the claim moved it).
pub proof fn thm_no_attach_after_a_purge_claim(v: V, g: u64, l: u64)
    requires
        vinv(v),
        v.claimed,
    ensures
        !venabled(v, VEvent::Seize { g, l }),
{
    fence_kernel::lemma_token_order(g, l, 0xFFFF_FFFF_FFFF_FFFFu64, 0xFFFF_FFFF_FFFF_FFFFu64);
    if v.a_read && v.a_known && v.ver == v.av {
        fence_kernel::lemma_token_order(v.ag, v.al, g, l);
    }
}

/// A purge deletes only after its claim, and it claimed only at a token at or above the holder's at that moment.
pub proof fn thm_a_purge_deletes_only_after_its_claim(v: V)
    requires
        vinv(v),
    ensures
        venabled(v, VEvent::Delete) ==> v.claimed,
        v.deleted ==> v.claimed && v.by >= v.over,
{
}

/// Liveness: a purge whose claim failed (the record moved under it) re-reads, and then the claim is enabled or the purge is refused for good
/// (a newer token: `Stale`) or resumes (an earlier purge already claimed: `Resume`): never stuck. Ranking: each failed claim is caused by a
/// distinct write to the record, and attaches only raise the token, so the re-read ends in one of the three.
pub proof fn lemma_a_failed_claim_rereads_and_is_enabled_or_refused(v: V, g: u64, l: u64)
    requires
        vinv(v),
    ensures
        vstep(v, VEvent::Read).ver == vstep(v, VEvent::Read).sv,
        ({
            let r = vstep(v, VEvent::Read);
            let gate = gate_spec(Mutation::Purge, Stored::Token { generation: r.sg, lease_revision: r.sl }, g, l);
            (gate == Gate::Claim ==> venabled(r, VEvent::Claim { g, l })) && (gate == Gate::Claim || gate == Gate::Stale || gate == Gate::Resume)
        }),
{
}

/// Theorem W for the two mutations: a purge or promote that is admitted carried a token at or above the one the store held; an unreadable store
/// admits nothing; a Purging record refuses every promote.
pub proof fn thm_w_a_stale_holder_cannot_purge_or_promote(
    op: Mutation,
    stored: Stored,
    my_generation: u64,
    my_lease_revision: u64,
)
    ensures
        (gate_spec(op, stored, my_generation, my_lease_revision) == Gate::Admit || gate_spec(op, stored, my_generation, my_lease_revision) == Gate::Claim)
            ==> token_admitted(stored, my_generation, my_lease_revision),
        stored is Token && (gate_spec(op, stored, my_generation, my_lease_revision) == Gate::Admit || gate_spec(
            op,
            stored,
            my_generation,
            my_lease_revision,
        ) == Gate::Claim) ==> fence_kernel::compose_spec(my_generation, my_lease_revision) >= fence_kernel::compose_spec(
            stored->Token_generation,
            stored->Token_lease_revision,
        ),
        stored == Stored::Unreadable ==> gate_spec(op, stored, my_generation, my_lease_revision) == Gate::Unavailable,
        stored is Token && is_sealed(stored->Token_generation, stored->Token_lease_revision) ==> gate_spec(
            Mutation::Promote,
            stored,
            my_generation,
            my_lease_revision,
        ) == Gate::Stale,
{
    if stored is Token {
        fence_kernel::lemma_token_order(stored->Token_generation, stored->Token_lease_revision, my_generation, my_lease_revision);
    }
}

/// Liveness: a refusal ends. `Stale` is admitted once the caller's token catches up to the holder's (the fence's own completeness); `Unavailable`
/// once the read succeeds.
pub proof fn lemma_a_refused_mutation_is_admitted_once_its_token_catches_up(generation: u64, lease_revision: u64)
    requires
        !is_sealed(generation, lease_revision),
    ensures
        gate_spec(Mutation::Purge, Stored::Token { generation, lease_revision }, generation, lease_revision) == Gate::Claim,
        gate_spec(Mutation::Promote, Stored::Token { generation, lease_revision }, generation, lease_revision) == Gate::Admit,
        gate_spec(Mutation::Purge, Stored::Unfenced, 0, 0) == Gate::Claim,
        gate_spec(Mutation::Promote, Stored::Unfenced, 0, 0) == Gate::Admit,
{
}

// ---------------------------------------------------------------------------------------------------------------------------------
// The detach tail: the cache closed, its last reference dropped
// ---------------------------------------------------------------------------------------------------------------------------------

/// The cache is closed: its metadata was saved by `shutdown()` (which moves the typestate to Draining, only possible once the cache is unwrapped
/// from its `Arc`) and no other reference to it is left, so no holder can write after the volume reattaches elsewhere.
pub open spec fn closed_spec(metadata_saved: bool, refs_left: u64) -> bool {
    metadata_saved && refs_left == 0
}

/// What the detach still owes after the teardown tried to close the cache and waited for every other reference to drop: the blocks `remaining`
/// already owed, or one when the cache is not closed, so `detach_kernel::detach_reported` cannot report.
pub open spec fn owed_spec(remaining: u64, metadata_saved: bool, refs_left: u64) -> u64 {
    if remaining > 0 { remaining } else if closed_spec(metadata_saved, refs_left) { 0 } else { 1 }
}

pub fn owed_after_close(remaining: u64, metadata_saved: bool, refs_left: u64) -> (owed: u64)
    ensures
        owed == owed_spec(remaining, metadata_saved, refs_left),
{
    // `mut_detach_forgives_failed_close`: a cache whose metadata was not saved owes nothing.
    if cfg!(feature = "mut_detach_forgives_failed_close") {
        return remaining;
    }
    // `mut_detach_forgives_held_cache`: a cache still held by other references counts as closed.
    if cfg!(feature = "mut_detach_forgives_held_cache") {
        return if remaining > 0 { remaining } else if metadata_saved { 0 } else { 1 };
    }
    if remaining > 0 {
        remaining
    } else if metadata_saved && refs_left == 0 {
        0
    } else {
        1
    }
}

/// A reported detach flushed everything and closed its cache: metadata saved, last reference dropped.
pub proof fn thm_a_reported_detach_closed_its_cache(remaining: u64, metadata_saved: bool, refs_left: u64)
    ensures
        owed_spec(remaining, metadata_saved, refs_left) == 0 ==> remaining == 0 && closed_spec(metadata_saved, refs_left),
        remaining == 0 && closed_spec(metadata_saved, refs_left) ==> owed_spec(remaining, metadata_saved, refs_left) == 0,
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

/// Ranking under FA-store-read (a read of the definition eventually succeeds): the refusal is a function of the read alone, so the retry's record
/// is made at the first read that does not fail.
pub proof fn lemma_a_lineage_refusal_ends_when_the_read_succeeds(r: DefRead)
    ensures
        lineage_spec(r) == Lineage::Refuse ==> r == DefRead::Failed,
        r != DefRead::Failed ==> lineage_spec(r) != Lineage::Refuse,
{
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
// Boot: an export serves only after it was recovered, one export at a time
// ---------------------------------------------------------------------------------------------------------------------------------

/// How one export's recovery ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Recovery {
    /// `create_export` succeeded (definition read, WAL replayed, manifest loaded).
    Recovered,
    /// A fork whose manifest is lost (`RouterError::LineageLost`): retrying cannot help until it is re-forked.
    LineageLost,
    /// The volume has a newer owner (`cache_loss::replaced`): this node cannot serve it again under what it holds.
    Superseded,
    /// Any other failure (a definition or manifest that cannot be read, a WAL that does not replay): transient or not, a retry decides.
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fate {
    /// The export is recovered and its definition saved: it serves.
    Serve,
    /// Not served; it answers `410 lineage_lost` and is retried.
    Withhold410,
    /// Not served; it answers `503 recovery_failed` and is retried.
    Withhold503,
    /// Not served; it answers `409 superseded` and is retried.
    Withhold409,
}

#[cfg(not(feature = "mut_boot_serves_unrecovered"))]
pub open spec fn fate_spec(rec: Recovery, saved: bool) -> Fate {
    match rec {
        Recovery::Recovered => if saved { Fate::Serve } else { Fate::Withhold503 },
        Recovery::LineageLost => Fate::Withhold410,
        Recovery::Superseded => Fate::Withhold409,
        Recovery::Failed => Fate::Withhold503,
    }
}

/// Mutation (today's boot): a failed recovery or an unsaved definition is a warning and the export serves.
#[cfg(feature = "mut_boot_serves_unrecovered")]
pub open spec fn fate_spec(rec: Recovery, saved: bool) -> Fate {
    Fate::Serve
}

/// One export's fate at boot (and at every retry), per export: the node's other exports are untouched by it.
pub fn boot_fate(rec: Recovery, saved: bool) -> (f: Fate)
    ensures
        f == fate_spec(rec, saved),
        f == Fate::Serve ==> rec == Recovery::Recovered && saved,
        rec == Recovery::Recovered && saved ==> f == Fate::Serve,
        rec == Recovery::LineageLost ==> f == Fate::Withhold410,
        rec == Recovery::Superseded ==> f == Fate::Withhold409,
        (rec == Recovery::Failed || (rec == Recovery::Recovered && !saved)) ==> f == Fate::Withhold503,
{
    if cfg!(feature = "mut_boot_serves_unrecovered") {
        return Fate::Serve;
    }
    match rec {
        Recovery::Recovered => if saved { Fate::Serve } else { Fate::Withhold503 },
        Recovery::LineageLost => Fate::Withhold410,
        Recovery::Superseded => Fate::Withhold409,
        Recovery::Failed => Fate::Withhold503,
    }
}

/// One export of a node: serving, and whether it was ever recovered with its definition saved.
pub struct Exp {
    pub serving: bool,
    pub recovered: bool,
}

pub enum EEvent {
    /// A recovery attempt (at boot, or the retry) with its outcome.
    Attempt { rec: Recovery, saved: bool },
}

pub open spec fn estep(x: Exp, e: EEvent) -> Exp {
    match e {
        EEvent::Attempt { rec, saved } => {
            let f = fate_spec(rec, saved);
            Exp { serving: f == Fate::Serve, recovered: rec == Recovery::Recovered && saved }
        },
    }
}

pub open spec fn einv(x: Exp) -> bool {
    x.serving ==> x.recovered
}

pub proof fn lemma_every_attempt_keeps_the_invariant(x: Exp, e: EEvent)
    requires
        einv(x),
    ensures
        einv(estep(x, e)),
{
}

/// Theorem: an export serves only after it was recovered with its definition saved.
pub proof fn thm_an_export_serves_only_after_it_was_recovered(x: Exp, rec: Recovery, saved: bool)
    requires
        einv(x),
    ensures
        estep(x, EEvent::Attempt { rec, saved }).serving ==> rec == Recovery::Recovered && saved,
{
}

/// The node's withheld exports; the retry timer (FA-supervisor-retry: while an export is withheld, an attempt on it happens infinitely often)
/// attempts one.
pub struct Node {
    pub withheld: nat,
}

pub open spec fn nstep(n: Node, rec: Recovery, saved: bool) -> Node {
    if n.withheld > 0 && fate_spec(rec, saved) == Fate::Serve { Node { withheld: (n.withheld - 1) as nat } } else { n }
}

/// Ranking under FA-supervisor-retry: an attempt that recovers its export lowers the number of withheld exports, so, each export being attempted
/// infinitely often and the store eventually answering, every withheld export serves. Other exports are never in the rank: one failure takes
/// none of them down.
pub proof fn lemma_a_recovering_attempt_lowers_the_withheld_count(n: Node, rec: Recovery, saved: bool)
    requires
        n.withheld > 0,
        rec == Recovery::Recovered,
        saved,
    ensures
        nstep(n, rec, saved).withheld < n.withheld,
{
}


/// Whether a detach of a withheld export is carried out (the export leaves the retry list): only when no retry can ever serve it, its lineage
/// lost, its volume another owner's or its head gone. Otherwise the detach is refused: nothing was published for it, and the retry would serve it again after the caller was
/// told it is detached. A purge is not this decision: it discards.
pub open spec fn detach_withheld_spec(fate: Fate, headless: bool) -> bool {
    fate == Fate::Withhold410 || fate == Fate::Withhold409 || headless || cfg!(feature = "mut_detach_forgets_withheld")
}

pub fn detach_withheld(fate: Fate, headless: bool) -> (r: bool)
    ensures
        r == detach_withheld_spec(fate, headless),
{
    matches!(fate, Fate::Withhold410 | Fate::Withhold409) || headless || cfg!(feature = "mut_detach_forgets_withheld")
}

/// A detach never gives up an export a retry can still serve.
pub proof fn thm_a_detach_drops_only_what_can_never_serve(fate: Fate, headless: bool)
    ensures
        detach_withheld_spec(fate, headless) ==> fate == Fate::Withhold410 || fate == Fate::Withhold409 || headless,
{
}

/// Liveness: an export that can never serve is detached when asked (no detach is refused for ever with no other way out).
pub proof fn lemma_an_export_that_can_never_serve_is_detached(fate: Fate, headless: bool)
    requires
        fate == Fate::Withhold410 || fate == Fate::Withhold409 || headless,
    ensures
        detach_withheld_spec(fate, headless),
{
}

// ---------------------------------------------------------------------------------------------------------------------------------
// R: a resize runs under the token its export holds
// ---------------------------------------------------------------------------------------------------------------------------------

/// What a close that opens again (a resize's) does with the cache it holds alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reopen {
    /// The block map is saved: the next open serves every write from the cache's files.
    Close,
    /// It is not: the next open would drop what only this cache has, so the cache is kept and drained as a detach drains it.
    Keep,
}

pub open spec fn reopen_close_spec(sync_failed: bool, map_saved: bool) -> Reopen {
    if cfg!(feature = "mut_reopen_discards_unsynced") || (!sync_failed && map_saved) { Reopen::Close } else { Reopen::Keep }
}

/// `sync_failed`: a sync of the cache's files has failed since it was opened. `map_saved`: its block map was saved just now.
pub fn reopen_close(sync_failed: bool, map_saved: bool) -> (r: Reopen)
    ensures
        r == reopen_close_spec(sync_failed, map_saved),
{
    if cfg!(feature = "mut_reopen_discards_unsynced") || (!sync_failed && map_saved) { Reopen::Close } else { Reopen::Keep }
}

/// A close that opens again never discards a block the store lacks: it closes only over a saved block map.
pub proof fn thm_a_reopen_closes_only_over_a_saved_map(sync_failed: bool, map_saved: bool)
    ensures
        reopen_close_spec(sync_failed, map_saved) == Reopen::Close <==> !sync_failed && map_saved,
{
}

/// What `Router::resize_export` does, decided once before it changes anything.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Resize {
    /// A newer holder owns the volume: refused.
    Fenced,
    /// Smaller than the device or than the recorded size: refused.
    Shrink,
    /// The size the device has.
    Noop,
    /// Record the new size on the head with `token`, then open the export again.
    Grow { token: u128 },
}

/// `stored` is the head's token read now, `held` the token the export's cache holds. A holder below the stored token was replaced (the attach's
/// fence, `fence_kernel::attach_fence`). `device` is the size the export shows, `recorded` its manifest's: larger after a grow whose close failed, which
/// the same size repeated finishes. A grown size is written with the holder's own token, never another.
pub open spec fn resize_floor_spec(device: u64, recorded: u64) -> u64 {
    if recorded > device && !cfg_resize_ignores_recorded() { recorded } else { device }
}

#[cfg(not(feature = "mut_resize_ignores_recorded"))]
pub open spec fn cfg_resize_ignores_recorded() -> bool {
    false
}

/// Mutation: a size is judged against the device alone.
#[cfg(feature = "mut_resize_ignores_recorded")]
pub open spec fn cfg_resize_ignores_recorded() -> bool {
    true
}

pub open spec fn resize_plan_spec(stored: u128, held: u128, device: u64, recorded: u64, requested: u64) -> Resize {
    if held < stored {
        Resize::Fenced
    } else if requested < resize_floor_spec(device, recorded) {
        Resize::Shrink
    } else if requested == device {
        Resize::Noop
    } else if cfg!(feature = "mut_resize_drops_the_token") {
        Resize::Grow { token: 0 }
    } else {
        Resize::Grow { token: held }
    }
}

pub fn resize_plan(stored: u128, held: u128, device: u64, recorded: u64, requested: u64) -> (r: Resize)
    ensures
        r == resize_plan_spec(stored, held, device, recorded, requested),
{
    let floor = if recorded > device && !cfg!(feature = "mut_resize_ignores_recorded") { recorded } else { device };
    if let Fence::Reject = fence_kernel::attach_fence(stored, held) {
        Resize::Fenced
    } else if requested < floor {
        Resize::Shrink
    } else if requested == device {
        Resize::Noop
    } else if cfg!(feature = "mut_resize_drops_the_token") {
        Resize::Grow { token: 0 }
    } else {
        Resize::Grow { token: held }
    }
}

/// R: a resize writes only for a holder that was not replaced, with the token it holds, and only to grow the device to no less than the
/// recorded size.
pub proof fn thm_a_resize_runs_under_the_holders_token(stored: u128, held: u128, device: u64, recorded: u64, requested: u64)
    ensures
        resize_plan_spec(stored, held, device, recorded, requested) matches Resize::Grow { token } ==> token == held && held >= stored && requested > device
            && requested >= recorded,
        held < stored ==> resize_plan_spec(stored, held, device, recorded, requested) == Resize::Fenced,
{
}

/// Liveness: the holder's own request to grow past the device, to no less than the recorded size, is never refused.
pub proof fn lemma_the_holders_resize_is_admitted(stored: u128, held: u128, device: u64, recorded: u64, requested: u64)
    requires
        held >= stored,
        requested > device,
        requested >= recorded,
    ensures
        resize_plan_spec(stored, held, device, recorded, requested) is Grow,
{
}

// ---------------------------------------------------------------------------------------------------------------------------------
// N4: a resize is one lifecycle state of the name
// ---------------------------------------------------------------------------------------------------------------------------------

/// The lifecycle operations on a name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LifeOp {
    Create,
    Attach,
    Detach,
    Purge,
    Promote,
    /// A resize asks to claim the name.
    Resize,
}

/// Whether `op` is refused because a resize holds the name: `resizing` (some resize holds it) and the op is a second resize, or any other
/// op that is not the holder's own step (`mine`: this task is the resize, whose remove and recreate are a detach and a create).
pub open spec fn resize_refuses_spec(op: LifeOp, resizing: bool, mine: bool) -> bool {
    if cfg!(feature = "mut_n4_today") {
        false
    } else {
        resizing && (match op {
            LifeOp::Resize => true,
            _ => !mine,
        })
    }
}

/// One decision per name: a resize refuses every lifecycle op (`Gate::Resizing`); otherwise a purge or a promote is the token gate's
/// ([`gate_spec`]) and create, attach and detach are admitted.
pub open spec fn lifecycle_gate_spec(op: LifeOp, resizing: bool, mine: bool, stored: Stored, my_generation: u64, my_lease_revision: u64) -> Gate {
    if resize_refuses_spec(op, resizing, mine) {
        Gate::Resizing
    } else {
        match op {
            LifeOp::Purge => gate_spec(Mutation::Purge, stored, my_generation, my_lease_revision),
            LifeOp::Promote => gate_spec(Mutation::Promote, stored, my_generation, my_lease_revision),
            _ => Gate::Admit,
        }
    }
}

pub fn lifecycle_gate(op: LifeOp, resizing: bool, mine: bool, stored: Stored, my_generation: u64, my_lease_revision: u64) -> (g: Gate)
    ensures
        g == lifecycle_gate_spec(op, resizing, mine, stored, my_generation, my_lease_revision),
{
    if cfg!(feature = "mut_n4_today") {
        return match op {
            LifeOp::Purge => mutation_gate(Mutation::Purge, stored, my_generation, my_lease_revision),
            LifeOp::Promote => mutation_gate(Mutation::Promote, stored, my_generation, my_lease_revision),
            _ => Gate::Admit,
        };
    }
    let refuse = resizing && (match op {
        LifeOp::Resize => true,
        _ => !mine,
    });
    if refuse {
        return Gate::Resizing;
    }
    match op {
        LifeOp::Purge => mutation_gate(Mutation::Purge, stored, my_generation, my_lease_revision),
        LifeOp::Promote => mutation_gate(Mutation::Promote, stored, my_generation, my_lease_revision),
        _ => Gate::Admit,
    }
}

/// The name's state: whether a resize holds it, whether an export is registered under it, and whether a foreign op was admitted while the claim stood.
pub struct RName {
    pub resizing: bool,
    pub registered: bool,
    pub intruded: bool,
}

pub enum REvent {
    Claim,
    /// The resize removes the export (the window opens).
    Remove,
    /// The resize recreates it (the window closes).
    Recreate,
    /// The resize ends, by success or failure: the guard drops.
    Release,
    /// Another operation on the name arrives.
    Other { op: LifeOp },
}

pub open spec fn rstep(n: RName, e: REvent) -> RName {
    match e {
        REvent::Claim => if !resize_refuses_spec(LifeOp::Resize, n.resizing, false) { RName { resizing: true, intruded: false, ..n } } else { n },
        REvent::Remove => RName { registered: false, ..n },
        REvent::Recreate => RName { registered: true, ..n },
        REvent::Release => RName { resizing: false, ..n },
        REvent::Other { op } => if !resize_refuses_spec(op, n.resizing, false) {
            RName { intruded: n.intruded || n.resizing, ..n }
        } else {
            n
        },
    }
}

/// While a resize holds the name no other operation was admitted.
pub open spec fn rinv(n: RName) -> bool {
    n.resizing ==> !n.intruded
}

pub proof fn lemma_every_name_event_keeps_the_invariant(n: RName, e: REvent)
    requires
        rinv(n),
    ensures
        rinv(rstep(n, e)),
{
}

/// N4: no create, attach, detach, purge or promote runs inside a resize: from any state in the invariant, whatever events follow, while the
/// claim stands nothing else was admitted (so none saw the name unregistered between the remove and the recreate).
pub proof fn thm_no_operation_runs_inside_a_resize(n: RName, e: REvent)
    requires
        rinv(n),
    ensures
        rstep(n, e).resizing ==> !rstep(n, e).intruded,
{
    lemma_every_name_event_keeps_the_invariant(n, e);
}

/// Liveness: a refusal ends when the claim is released; and the release is the last event of every resize (success or failure), leaving the name unclaimed.
pub proof fn lemma_a_resize_that_ends_releases_its_claim(n: RName, op: LifeOp, stored: Stored, g: u64, l: u64)
    ensures
        !rstep(n, REvent::Release).resizing,
        lifecycle_gate_spec(op, rstep(n, REvent::Release).resizing, false, stored, g, l) != Gate::Resizing,
{
}

} // verus!
