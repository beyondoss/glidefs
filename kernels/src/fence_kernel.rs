//! The attach fence's decision: the composite token `generation * 2^64 + lease_revision` and the admit rule over it, as pure functions proven
//! with Verus, called verbatim by `glidefs`'s `block::fence` (and so by `enforce_attach_fence` and the attach/commit routes). The twin on
//! instd's side is `recovery_kernel::{compose_token, attach_fence}`; the two are stated by the same lemmas.
//!
//! * [`thm_a_stale_placement_generation_is_refused`]: a token of an older placement generation is refused whatever either lease revision.
//! * [`thm_a_caught_up_token_is_admitted`]: a newer generation, or the same generation with a revision not lower, is admitted; the converse
//!   is refused.
//!
//! * [`attach_seize`] and [`thm_of_two_racing_attaches_only_the_higher_is_the_holder`]: the router's whole attach decision (grant, the token the volume holds
//!   after, whether it stamps), and that of two racing attaches only the higher token is the holder after.
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red, and the glidefs `block::fence` tests fail):
//! `mut_attach_admits_older` (every token is admitted), `mut_token_revision_dominates` (the revision takes the high bits),
//! `mut_seize_stamps_the_lower` (a granted attach leaves the stored token as the holder; red in a kernels test and in Verus).

use vstd::prelude::*;

verus! {

/// Outcome of [`attach_fence`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fence {
    /// `my_token >= stored_token`: admit.
    Grant,
    /// `my_token < stored_token`: a newer token owns the volume; reject.
    Reject,
}

/// The fence's answer as a spec: `>=` on the composite (a node re-attaching with its own token is admitted).
pub open spec fn attach_spec(stored: u128, mine: u128) -> Fence {
    if mine >= stored { Fence::Grant } else { Fence::Reject }
}

pub fn attach_fence(stored_token: u128, my_token: u128) -> (r: Fence)
    ensures
        r == attach_spec(stored_token, my_token),
{
    // `mut_attach_refuses_caught_up`: a token equal to the stored one stays refused, so a refused attach never catches up.
    if cfg!(feature = "mut_attach_refuses_caught_up") && my_token == stored_token {
        return Fence::Reject;
    }
    if my_token >= stored_token || cfg!(feature = "mut_attach_admits_older") {
        Fence::Grant
    } else {
        Fence::Reject
    }
}

pub open spec fn compose_spec(generation: u64, lease_revision: u64) -> int {
    (generation as int) * 0x1_0000_0000_0000_0000int + (lease_revision as int)
}

/// Pack `(generation, lease_revision)` into a `u128` so a plain `>=` is the lexicographic order.
pub fn compose_token(generation: u64, lease_revision: u64) -> (t: u128)
    ensures
        t as int == compose_spec(generation, lease_revision),
{
    // `mut_token_revision_dominates`: the revision takes the high bits, so a newer lease outranks a newer placement generation.
    if cfg!(feature = "mut_token_revision_dominates") {
        return (lease_revision as u128) * 0x1_0000_0000_0000_0000u128 + (generation as u128);
    }
    proof {
        assert((generation as int) * 0x1_0000_0000_0000_0000int <= 0xFFFF_FFFF_FFFF_FFFFint * 0x1_0000_0000_0000_0000int) by (nonlinear_arith)
            requires (generation as int) <= 0xFFFF_FFFF_FFFF_FFFFint;
    }
    (generation as u128) * 0x1_0000_0000_0000_0000u128 + (lease_revision as u128)
}

/// Call-site wrapper: the caller's `(generation, lease_revision)` against the stored one. The back-compat bypass is NOT here.
pub fn fence_attach(stored_generation: u64, stored_lease_revision: u64, my_generation: u64, my_lease_revision: u64) -> (r: Fence)
    ensures
        r == attach_spec(compose_spec(stored_generation, stored_lease_revision) as u128, compose_spec(my_generation, my_lease_revision) as u128),
{
    attach_fence(compose_token(stored_generation, stored_lease_revision), compose_token(my_generation, my_lease_revision))
}

pub proof fn lemma_token_order(g1: u64, r1: u64, g2: u64, r2: u64)
    ensures
        g1 < g2 ==> compose_spec(g1, r1) < compose_spec(g2, r2),
        (g1 == g2 && r1 <= r2) ==> compose_spec(g1, r1) <= compose_spec(g2, r2),
        compose_spec(g1, r1) <= 0xFFFF_FFFF_FFFF_FFFF_FFFF_FFFF_FFFF_FFFFint,
{
    assert(g1 < g2 ==> compose_spec(g1, r1) < compose_spec(g2, r2)) by (nonlinear_arith)
        requires
            0 <= r1 as int <= 0xFFFF_FFFF_FFFF_FFFFint,
            0 <= r2 as int <= 0xFFFF_FFFF_FFFF_FFFFint,
    ;
    assert(compose_spec(g1, r1) <= 0xFFFF_FFFF_FFFF_FFFF_FFFF_FFFF_FFFF_FFFFint) by (nonlinear_arith)
        requires
            0 <= g1 as int <= 0xFFFF_FFFF_FFFF_FFFFint,
            0 <= r1 as int <= 0xFFFF_FFFF_FFFF_FFFFint,
    ;
}

/// P.volume.a-stale-placement-generation-is-refused-at-the-attach: a token of an older placement generation is refused by the attach
/// fence over the composite token, whatever either lease revision is.
pub proof fn thm_a_stale_placement_generation_is_refused(stored_gen: u64, stored_rev: u64, my_gen: u64, my_rev: u64)
    requires
        my_gen < stored_gen,
    ensures
        attach_spec(compose_spec(stored_gen, stored_rev) as u128, compose_spec(my_gen, my_rev) as u128) == Fence::Reject,
{
    lemma_token_order(my_gen, my_rev, stored_gen, stored_rev);
    lemma_token_order(stored_gen, stored_rev, my_gen, my_rev);
}

/// P.volume.a-refused-attach-is-admitted-once-its-token-catches-up: a newer generation, or the same generation with a lease revision that
/// did not fall, is admitted; the same generation with a lower revision is refused.
pub proof fn thm_a_caught_up_token_is_admitted(stored_gen: u64, stored_rev: u64, my_gen: u64, my_rev: u64)
    ensures
        (my_gen > stored_gen || (my_gen == stored_gen && my_rev >= stored_rev))
            ==> attach_spec(compose_spec(stored_gen, stored_rev) as u128, compose_spec(my_gen, my_rev) as u128) == Fence::Grant,
        (my_gen < stored_gen || (my_gen == stored_gen && my_rev < stored_rev))
            ==> attach_spec(compose_spec(stored_gen, stored_rev) as u128, compose_spec(my_gen, my_rev) as u128) == Fence::Reject,
{
    lemma_token_order(stored_gen, stored_rev, my_gen, my_rev);
    lemma_token_order(my_gen, my_rev, stored_gen, stored_rev);
}

/// How a seize stamps its token into the volume's manifest, decided with the verdict from what the attach read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PutMode {
    /// The attach read no manifest: create it, failing if one exists (a purge may have sealed it since).
    Create,
    /// The attach read a manifest with this ETag: replace exactly that version.
    IfMatch,
    /// Today's unconditional PUT: overwrites whatever is there, a Purging record included.
    #[cfg(feature = "mut_attach_stamp_unconditional")]
    Overwrite,
}

#[cfg(not(feature = "mut_attach_stamp_unconditional"))]
pub open spec fn stamp_mode_spec(etag_known: bool) -> PutMode {
    if etag_known { PutMode::IfMatch } else { PutMode::Create }
}

#[cfg(feature = "mut_attach_stamp_unconditional")]
pub open spec fn stamp_mode_spec(etag_known: bool) -> PutMode {
    PutMode::Overwrite
}

/// What the attach fence decides about one attach, and the token the volume holds after it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Attach {
    /// Grant or reject.
    pub fence: Fence,
    /// The `(generation, lease_revision)` the volume holds after this attach: the caller's on a grant, the stored one on a reject.
    pub holder_generation: u64,
    pub holder_lease_revision: u64,
    /// The caller's token is higher than the stored one, so the grant must stamp it into the manifest (the seize). Equal tokens (an idempotent
    /// re-attach, and the `0/0` caller against an unfenced volume) stamp nothing.
    pub seize: bool,
    /// The grant writes the head: the token rose (`seize`) or the stored holder is not the caller (T4.14 (b): every holder change moves `ver`).
    /// An equal token from the same holder writes nothing.
    pub write: bool,
    /// How the seize's stamp is put: `Create` when no manifest was read, `IfMatch` on the ETag that was; never unconditional.
    pub stamp: PutMode,
}

/// The step the attach takes on the stored token: `mine >= stored` grants and the holder becomes `mine`; otherwise the holder stays `stored`.
pub open spec fn attach_step_spec(stored: int, mine: int) -> (Fence, int) {
    if mine >= stored { (Fence::Grant, mine) } else { (Fence::Reject, stored) }
}

/// `enforce_attach_fence`'s decision (glidefs `block::router`): the fence's answer, the token the volume holds after, and whether the grant
/// stamps a new token. Called verbatim by the router, under the manifest's `If-Match` compare-and-swap for the stamp.
pub fn attach_seize(stored_generation: u64, stored_lease_revision: u64, stored_holder: u128, my_generation: u64, my_lease_revision: u64, me: u128, etag_known: bool) -> (r: Attach)
    ensures
        r.write == (r.fence == Fence::Grant && (r.seize || stored_holder != me)),
        r.fence == Fence::Reject ==> !r.write,
        r.stamp == stamp_mode_spec(etag_known),
        etag_known ==> r.stamp == PutMode::IfMatch,
        !etag_known ==> r.stamp == PutMode::Create,
        (r.fence, compose_spec(r.holder_generation, r.holder_lease_revision))
            == attach_step_spec(compose_spec(stored_generation, stored_lease_revision), compose_spec(my_generation, my_lease_revision)),
        r.fence == Fence::Grant ==> (r.holder_generation == my_generation && r.holder_lease_revision == my_lease_revision),
        r.fence == Fence::Reject ==> (r.holder_generation == stored_generation && r.holder_lease_revision == stored_lease_revision),
        r.seize == (r.fence == Fence::Grant && (my_generation != stored_generation || my_lease_revision != stored_lease_revision)),
{
    let stored = compose_token(stored_generation, stored_lease_revision);
    let mine = compose_token(my_generation, my_lease_revision);
    proof {
        // Two distinct pairs compose to two distinct tokens, so equal tokens are exactly equal pairs.
        lemma_token_injective(stored_generation, stored_lease_revision, my_generation, my_lease_revision);
    }
    // `mut_attach_stamp_unconditional`: today's stamp is an unconditional PUT.
    #[cfg(feature = "mut_attach_stamp_unconditional")]
    let stamp = PutMode::Overwrite;
    #[cfg(not(feature = "mut_attach_stamp_unconditional"))]
    let stamp = if etag_known { PutMode::IfMatch } else { PutMode::Create };
    match attach_fence(stored, mine) {
        Fence::Grant => {
            // `mut_seize_stamps_the_lower`: a granted attach leaves the stored (lower) token as the holder.
            if cfg!(feature = "mut_seize_stamps_the_lower") {
                return Attach {
                    fence: Fence::Grant,
                    holder_generation: stored_generation,
                    holder_lease_revision: stored_lease_revision,
                    seize: false,
                    write: stored_holder != me,
                    stamp,
                };
            }
            Attach {
                fence: Fence::Grant,
                holder_generation: my_generation,
                holder_lease_revision: my_lease_revision,
                seize: my_generation != stored_generation || my_lease_revision != stored_lease_revision,
                write: my_generation != stored_generation || my_lease_revision != stored_lease_revision || (stored_holder != me && !cfg!(feature = "mut_attach_skips_holder_change")),
                stamp,
            }
        },
        Fence::Reject => Attach {
            fence: Fence::Reject,
            holder_generation: stored_generation,
            holder_lease_revision: stored_lease_revision,
            seize: false,
            write: false,
            stamp,
        },
    }
}

/// Two pairs compose to one token only when they are the same pair.
pub proof fn lemma_token_injective(g1: u64, r1: u64, g2: u64, r2: u64)
    ensures
        compose_spec(g1, r1) == compose_spec(g2, r2) <==> (g1 == g2 && r1 == r2),
{
    lemma_token_order(g1, r1, g2, r2);
    lemma_token_order(g2, r2, g1, r1);
    if g1 == g2 {
        assert(compose_spec(g1, r1) == compose_spec(g2, r2) <==> r1 == r2);
    }
}

/// P.volume.glidefs-grants-an-attach-only-at-the-highest-token. The volume's stored token is the highest that has attached: every step leaves
/// it at the larger of itself and the caller's (`holder == max`), and a grant needs the caller's to be at least the stored one. So of two attaches
/// racing with different tokens `a < b` against a volume at `stored <= b`, in either order the holder after is `b`, and when `a` comes after `b`
/// it is refused. Nothing is assumed of the order: the manifest's `If-Match` makes each step read-compare-write one step.
pub proof fn thm_of_two_racing_attaches_only_the_higher_is_the_holder(stored: int, a: int, b: int)
    requires
        a < b,
        stored <= b,
    ensures
        // `a` then `b`: both are granted when `a >= stored`, and the holder is `b`.
        attach_step_spec(attach_step_spec(stored, a).1, b).1 == b,
        // `b` then `a`: `a` is refused, and the holder is `b`.
        attach_step_spec(attach_step_spec(stored, b).1, a).0 == Fence::Reject,
        attach_step_spec(attach_step_spec(stored, b).1, a).1 == b,
        // A grant is only ever at a token at least the highest attached so far, and a refusal never moves the holder.
        forall|s: int, m: int| (attach_step_spec(s, m).0 == Fence::Grant) == (m >= s),
        forall|s: int, m: int| attach_step_spec(s, m).1 == (if m >= s { m } else { s }),
{
}

/// What a manifest sync does about the token the manifest carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncStamp {
    /// The writer's held token is at least the stored one: the sync stamps it (a no-op when equal) and goes on.
    Stamp { generation: u64, lease_revision: u64 },
    /// The stored token is higher than the writer's: a newer holder owns the volume; the sync is refused and the writer latches fenced.
    Fenced,
}

/// The sync's decision in spec: the token the manifest carries after, or `None` for a refusal.
#[cfg(not(any(feature = "mut_w3_sync_stamps_held_always", feature = "mut_w3_sync_fences_its_own_token")))]
pub open spec fn sync_spec(stored: int, held: int) -> Option<int> {
    if held >= stored { Some(held) } else { None }
}

/// Mutation: every sync stamps the writer's token, a lower one included (today's `vm.generation = held`).
#[cfg(feature = "mut_w3_sync_stamps_held_always")]
pub open spec fn sync_spec(stored: int, held: int) -> Option<int> {
    Some(held)
}

/// Mutation: a writer whose token equals the stored one is refused (liveness).
#[cfg(feature = "mut_w3_sync_fences_its_own_token")]
pub open spec fn sync_spec(stored: int, held: int) -> Option<int> {
    if held > stored { Some(held) } else { None }
}

/// `flush_dirty_inner`'s whole token decision before a manifest PUT: stamp the writer's token only when it is at least the stored one, else
/// refuse. Called verbatim by `WriteCache` (glidefs `block::write_cache::flush`) with the in-memory manifest's token and the writer's held one.
pub fn sync_stamp(stored_generation: u64, stored_lease_revision: u64, held_generation: u64, held_lease_revision: u64) -> (r: SyncStamp)
    ensures
        match r {
            SyncStamp::Stamp { generation, lease_revision } => sync_spec(
                compose_spec(stored_generation, stored_lease_revision),
                compose_spec(held_generation, held_lease_revision),
            ) == Some(compose_spec(generation, lease_revision)),
            SyncStamp::Fenced => sync_spec(
                compose_spec(stored_generation, stored_lease_revision),
                compose_spec(held_generation, held_lease_revision),
            ) is None,
        },
{
    let stored = compose_token(stored_generation, stored_lease_revision);
    let held = compose_token(held_generation, held_lease_revision);
    proof {
        lemma_token_injective(stored_generation, stored_lease_revision, held_generation, held_lease_revision);
    }
    if cfg!(feature = "mut_w3_sync_stamps_held_always") {
        return SyncStamp::Stamp { generation: held_generation, lease_revision: held_lease_revision };
    }
    if cfg!(feature = "mut_w3_sync_fences_its_own_token") && held == stored {
        return SyncStamp::Fenced;
    }
    match attach_fence(stored, held) {
        Fence::Grant => SyncStamp::Stamp { generation: held_generation, lease_revision: held_lease_revision },
        Fence::Reject => SyncStamp::Fenced,
    }
}

/// Whether a writer whose manifest PUT lost the `If-Match` race latches fenced, given the token it holds and the one the store's manifest now
/// carries: the store's is strictly higher. A held token of `0/0` is no exception (an unattached writer against a fenced volume latches).
#[cfg(not(any(feature = "mut_w3_zero_held_never_latches", feature = "mut_w3_latches_an_equal_token")))]
pub open spec fn latch_spec(held: int, s3: int) -> bool {
    s3 > held
}

/// Mutation: a writer holding token 0 never latches (today's `if held_token == 0 { return None }`).
#[cfg(feature = "mut_w3_zero_held_never_latches")]
pub open spec fn latch_spec(held: int, s3: int) -> bool {
    held != 0 && s3 > held
}

/// Mutation: a writer whose token equals the store's latches (liveness).
#[cfg(feature = "mut_w3_latches_an_equal_token")]
pub open spec fn latch_spec(held: int, s3: int) -> bool {
    s3 >= held
}

/// `fenced_by_newer_token`'s decision (glidefs `WriteCache`): latch the cache fenced (every later write refused) iff the store's token is strictly
/// above the one this writer holds.
pub fn fence_latch(held_generation: u64, held_lease_revision: u64, s3_generation: u64, s3_lease_revision: u64) -> (r: bool)
    ensures
        r == latch_spec(compose_spec(held_generation, held_lease_revision), compose_spec(s3_generation, s3_lease_revision)),
{
    let held = compose_token(held_generation, held_lease_revision);
    let s3 = compose_token(s3_generation, s3_lease_revision);
    if cfg!(feature = "mut_w3_zero_held_never_latches") && held == 0 {
        return false;
    }
    if cfg!(feature = "mut_w3_latches_an_equal_token") && s3 == held {
        return true;
    }
    // `attach_fence(stored = s3, mine = held)` refuses exactly when the store's token is above the writer's.
    matches!(attach_fence(s3, held), Fence::Reject)
}

/// Whether a granted attach installs its token in the cache (and clears the fenced latch): a grant with nothing to stamp, or whose stamp (the
/// manifest's `If-Match` PUT) won. Called by `enforce_attach_fence` after the PUT's outcome is known.
#[cfg(not(feature = "mut_n3_install_before_cas"))]
pub open spec fn install_spec(fence: Fence, seize: bool, put_won: bool) -> bool {
    fence is Grant && (!seize || put_won)
}

/// Mutation: a grant installs its token whether or not its stamp won (today: the token is set before the CAS).
#[cfg(feature = "mut_n3_install_before_cas")]
pub open spec fn install_spec(fence: Fence, seize: bool, put_won: bool) -> bool {
    fence is Grant
}

pub fn attach_install(fence: Fence, seize: bool, put_won: bool) -> (r: bool)
    ensures
        r == install_spec(fence, seize, put_won),
{
    if cfg!(feature = "mut_n3_install_before_cas") {
        return matches!(fence, Fence::Grant);
    }
    matches!(fence, Fence::Grant) && (!seize || put_won)
}

/// Whether a handoff successor adopts the token the predecessor held: only the token the store carries (the predecessor is the holder). A lower
/// one (the predecessor was fenced) and a higher one (a token the store never saw) are refused, so the successor never holds a token below the
/// store's, and never one the store did not stamp.
#[cfg(not(feature = "mut_w3_adopts_any_token"))]
pub open spec fn adopt_spec(stored: int, snap: int) -> bool {
    snap == stored
}

/// Mutation: the successor adopts whatever token the snapshot carries.
#[cfg(feature = "mut_w3_adopts_any_token")]
pub open spec fn adopt_spec(stored: int, snap: int) -> bool {
    true
}

pub fn adopt_seed(stored_generation: u64, stored_lease_revision: u64, snap_generation: u64, snap_lease_revision: u64) -> (r: bool)
    ensures
        r == adopt_spec(compose_spec(stored_generation, stored_lease_revision), compose_spec(snap_generation, snap_lease_revision)),
{
    if cfg!(feature = "mut_w3_adopts_any_token") {
        return true;
    }
    proof {
        lemma_token_injective(stored_generation, stored_lease_revision, snap_generation, snap_lease_revision);
    }
    stored_generation == snap_generation && stored_lease_revision == snap_lease_revision
}

/// One writer against the store's token. `held` is the token its cache holds; `latched` is its `fenced` flag (every write refused while set).
pub struct Tok {
    pub stored: int,
    pub held: int,
    pub latched: bool,
}

pub enum TEvent {
    /// Another export's attach with token `t` against the store (`attach_seize`).
    OtherAttach(int),
    /// This writer's own attach with token `t` (`attach_seize`); `won`: its stamp's `If-Match` PUT won (`attach_install` decides the install).
    SelfAttach(int, bool),
    /// This writer's manifest sync (`sync_stamp`).
    Sync,
    /// The writer's process restarted (kill -9 included): its cache recovers the token it installed, which was durable before the grant
    /// (`WriteCache::install_held_token`, `<name>.token`), so `held` survives; the latch is process state and clears.
    Restart,
    /// A handoff successor seeded its cache from the predecessor's `ExportSnapshot` token `t` (only when `adopt_spec` holds).
    Seed(int),
    /// A manifest PUT lost the `If-Match` race and the writer read the store's token (`fence_latch`).
    Observe,
}

/// A held token is never above the stored one: every installed token was stamped.
pub open spec fn tinv(w: Tok) -> bool {
    0 <= w.held && w.held <= w.stored
}

pub proof fn lemma_the_tstart_is_in_the_invariant()
    ensures
        tinv(tstart()),
{
}

/// P.volume.glidefs-an-installed-token-was-stamped: from the start, through every event (anyone's attach, this writer's attach whether or not
/// its stamp won, a sync, a restart, a handoff seed), the token the cache holds is never above the one the store carries: an attach whose
/// stamp lost installs nothing, and a successor seeds only the store's own token.
pub proof fn thm_an_installed_token_was_stamped(w: Tok, e: TEvent)
    requires
        tinv(w),
    ensures
        tinv(tstep(w, e)),
{
    match e {
        TEvent::OtherAttach(t) => { assert(attach_step_spec(w.stored, t).1 >= w.stored); },
        TEvent::SelfAttach(t, won) => {
            let a = attach_step_spec(w.stored, t);
            assert(tstep(w, e).stored >= w.stored);
            if install_spec(a.0, t != w.stored, won) {
                assert(a.0 is Grant);
                assert(t >= w.stored);
                if t != w.stored { assert(won); assert(tstep(w, e).stored == t); } else { assert(tstep(w, e).stored == w.stored); }
            }
        },
        TEvent::Sync => {},
        TEvent::Restart => {},
        TEvent::Seed(t) => {},
        TEvent::Observe => {},
    }
}

pub open spec fn tstart() -> Tok {
    Tok { stored: 0, held: 0, latched: false }
}

pub open spec fn tstep(w: Tok, e: TEvent) -> Tok {
    match e {
        TEvent::OtherAttach(t) => Tok { stored: attach_step_spec(w.stored, t).1, ..w },
        TEvent::SelfAttach(t, won) => {
            let a = attach_step_spec(w.stored, t);
            let seize = t != w.stored;
            let stored = if a.0 is Grant && seize && won { t } else { w.stored };
            if install_spec(a.0, seize, won) { Tok { stored, held: t, latched: false } } else { Tok { stored, ..w } }
        },
        TEvent::Sync => match sync_spec(w.stored, w.held) {
            Some(s) => Tok { stored: s, ..w },
            None => Tok { latched: true, ..w },
        },
        TEvent::Restart => Tok { latched: false, ..w },
        TEvent::Seed(t) => if adopt_spec(w.stored, t) { Tok { held: t, ..w } } else { w },
        TEvent::Observe => Tok { latched: w.latched || latch_spec(w.held, w.stored), ..w },
    }
}

/// P.volume.glidefs-the-stored-token-never-falls: whichever event runs (an attach by anyone, a sync, a restart that recovers its token, a handoff
/// seed, a lost-race observation), the token the store carries after is at least the one before: a restarted or stale writer's sync cannot lower it.
pub proof fn thm_the_stored_token_never_falls(w: Tok, e: TEvent)
    ensures
        tstep(w, e).stored >= w.stored,
{
}

/// P.volume.glidefs-a-lost-race-writer-below-the-store-is-fenced: after a writer observes the store's token above the one it holds, it is
/// latched fenced and admits no write, whatever its held token is (`0/0` included); a writer at or above the store's token is not latched
/// by the observation (liveness partner: it keeps writing, and its sync is stamped).
pub proof fn thm_a_writer_below_the_store_latches_when_it_observes(w: Tok)
    ensures
        w.stored > w.held ==> tstep(w, TEvent::Observe).latched,
        (w.stored <= w.held && !w.latched) ==> !tstep(w, TEvent::Observe).latched,
        w.held >= w.stored ==> sync_spec(w.stored, w.held) == Some(w.held),
        w.held < w.stored ==> sync_spec(w.stored, w.held) is None,
{
}

/// Liveness partner of the sync's refusal: a writer seeded with the token it held (a handoff successor) or granted by an attach (a restart) and
/// not below the store's is stamped, so a refused writer is un-refused by an attach at or above the store's token.
pub proof fn lemma_a_seeded_writer_at_the_store_token_syncs(w: Tok)
    ensures
        tstep(tstep(w, TEvent::Seed(w.stored)), TEvent::Sync).stored == w.stored,
        adopt_spec(w.stored, w.stored),
        !tstep(tstep(w, TEvent::Seed(w.stored)), TEvent::Sync).latched == !w.latched,
{
}

/// Whether the attach fence decides on the read the route made before the create (`first`) or reads again: the read is kept only while the cache's
/// handle (`handle_ver`, `None` = the cache holds no head) has not passed it. The create that is attaching seizes the head itself (its token, its
/// writer mark), so a decision on the older read would see a head without the mark it holds and be refused `MarkHeld` (bug 31: every wake after a clean
/// sleep).
pub open spec fn keep_first_spec(first_ver: u64, handle_ver: Option<u64>) -> bool {
    match handle_ver {
        Some(h) => h <= first_ver,
        None => true,
    }
}

/// Called verbatim by `Router::enforce_attach_fence_on` and by the handoff model (`models/src/handoff.rs`, `AttRead`).
/// `mut_fence_decides_on_stale_read`: the route's read is kept whatever the handle holds.
pub fn keep_first_read(first_ver: u64, handle_ver: Option<u64>) -> (keep: bool)
    ensures
        keep == keep_first_spec(first_ver, handle_ver),
{
    if cfg!(feature = "mut_fence_decides_on_stale_read") {
        return true;
    }
    match handle_ver {
        Some(h) => h <= first_ver,
        None => true,
    }
}

/// A read the cache's handle has passed is never kept; liveness partner: one it has not passed (or no handle) is kept, so the attach still costs one GET
/// when nothing moved.
pub proof fn thm_a_passed_read_is_read_again(first_ver: u64, h: u64)
    ensures
        h > first_ver ==> !keep_first_spec(first_ver, Some(h)),
        h <= first_ver ==> keep_first_spec(first_ver, Some(h)),
        keep_first_spec(first_ver, None),
{
}

} // verus!

#[cfg(test)]
mod keep_first_tests {
    use super::*;

    /// `thm_a_passed_read_is_read_again`: red under `mut_fence_decides_on_stale_read`.
    #[test]
    fn a_read_the_handle_passed_is_read_again() {
        assert!(!keep_first_read(3, Some(4)), "the open's own seize moved the head past the route's read");
        assert!(keep_first_read(4, Some(4)));
        assert!(keep_first_read(5, Some(4)));
        assert!(keep_first_read(3, None));
    }
}

#[cfg(test)]
mod w_tests {
    use super::*;

    const POINTS: [u64; 6] = [0, 1, 2, 7, u64::MAX - 1, u64::MAX];

    /// `thm_the_stored_token_never_falls`: a sync stamps the writer's token only when it is at least the stored one.
    #[test]
    fn a_sync_never_lowers_the_stored_token() {
        for sg in POINTS {
            for sr in POINTS {
                for g in POINTS {
                    for r in POINTS {
                        let up = g > sg || (g == sg && r >= sr);
                        match sync_stamp(sg, sr, g, r) {
                            SyncStamp::Stamp { generation, lease_revision } => {
                                assert!(up, "stamped a lower token: stored ({sg},{sr}) held ({g},{r})");
                                assert_eq!((generation, lease_revision), (g, r));
                            }
                            SyncStamp::Fenced => assert!(!up, "refused a caught-up token: stored ({sg},{sr}) held ({g},{r})"),
                        }
                    }
                }
            }
        }
        assert_eq!(sync_stamp(5, 3, 0, 0), SyncStamp::Fenced);
        assert_eq!(sync_stamp(0, 0, 0, 0), SyncStamp::Stamp { generation: 0, lease_revision: 0 });
    }

    /// `thm_a_writer_below_the_store_latches_when_it_observes`: the store's token strictly above the held one latches, a `0/0` holder included.
    #[test]
    fn a_writer_below_the_store_latches_even_holding_zero() {
        for hg in POINTS {
            for hr in POINTS {
                for g in POINTS {
                    for r in POINTS {
                        let above = g > hg || (g == hg && r > hr);
                        assert_eq!(fence_latch(hg, hr, g, r), above, "held ({hg},{hr}) store ({g},{r})");
                    }
                }
            }
        }
        assert!(fence_latch(0, 0, 5, 1));
        assert!(!fence_latch(0, 0, 0, 0));
    }

    /// `lemma_a_seeded_writer_at_the_store_token_syncs`: a writer holding exactly the stored token is stamped, and does not latch.
    #[test]
    fn a_seeded_writer_at_the_store_token_syncs() {
        for g in POINTS {
            for r in POINTS {
                assert_eq!(sync_stamp(g, r, g, r), SyncStamp::Stamp { generation: g, lease_revision: r });
                assert!(!fence_latch(g, r, g, r));
            }
        }
    }

    /// `thm_an_installed_token_was_stamped`: a seizing attach installs its token only when its stamp won; an equal-token grant installs without one;
    /// a refusal never installs.
    #[test]
    fn an_attach_installs_its_token_only_after_its_stamp_won() {
        assert!(!attach_install(Fence::Grant, true, false), "the CAS lost");
        assert!(attach_install(Fence::Grant, true, true));
        assert!(attach_install(Fence::Grant, false, false), "nothing to stamp");
        assert!(!attach_install(Fence::Reject, true, true));
        assert!(!attach_install(Fence::Reject, false, false));
    }

    /// `thm_an_installed_token_was_stamped` (Seed): a successor adopts only the token the store carries.
    #[test]
    fn a_successor_adopts_only_the_stored_token() {
        for g in POINTS {
            for r in POINTS {
                assert!(adopt_seed(g, r, g, r));
                assert!(!adopt_seed(g, r, g, r.wrapping_add(1)), "a token the store never saw");
                assert!(!adopt_seed(g, r, g.wrapping_add(1), r));
            }
        }
        assert!(!adopt_seed(5, 3, 0, 0), "a fenced predecessor's lower token");
    }
}
