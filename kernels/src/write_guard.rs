//! Two guards of a write's read-modify-write, as pure functions proven with Verus, called by `glidefs`'s `BlockHandler`
//! (`lock_write_range`, `write_cache::write_materialized`).
//!
//! * [`shard_of`]: the lock shard of a block. Two writers that touch one block take the same shard lock, so their read-modify-writes of it do not
//!   interleave ([`thm_x_a_writers_of_a_shared_block_take_one_lock`], [`thm_x_two_holders_of_a_shard_never_share_a_block`]). The shards of a
//!   range are taken in ascending order, so no wait cycle forms ([`lemma_x_a_wait_goes_to_a_higher_ranked_holder`]).
//! * [`preimage_lands`]: a materialized pre-image (a block fetched from the store under a claim) is landed only if the claim's token is still the
//!   block's live token and the block is still `CLEAN`, decided with the data-file write lock held. Every guest write invalidates the token
//!   before it makes the block present, so a pre-image fetched before a guest write never lands over it
//!   ([`thm_x_a_stale_preimage_never_lands`]); the write lock drains the writers that were already past the gate.
//!
//! Environment (premises, not claims about our code): E-mutex (a held shard lock excludes the others; a holder releases), E-rwlock (the
//! data-file write lock is granted only when no read-lock holder remains; a holder releases).
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red): `mut_x4_preimage_ignores_token` (the token is not consulted),
//! `mut_x5_preimage_ignores_clean` (the state is not consulted), `mut_x6_shard_out_of_range` (the shard is not reduced to the lock array).

use vstd::prelude::*;

verus! {

pub open spec fn shard_spec(b: u64, shards: usize) -> usize {
    (b % (shards as u64)) as usize
}

/// `shards` is a power of two (the lock array's length). The shard of block `b`.
#[cfg(not(feature = "mut_x6_shard_out_of_range"))]
pub fn shard_of(b: u64, shards: usize) -> (r: usize)
    requires
        shards > 0,
        (shards as u64) & ((shards - 1) as u64) == 0,
    ensures
        r < shards,
        r == shard_spec(b, shards),
{
    proof {
        let n = shards as u64;
        assert((b & ((n - 1) as u64)) == b % n) by (bit_vector)
            requires
                n > 0,
                n & ((n - 1) as u64) == 0,
        ;
    }
    (b & ((shards - 1) as u64)) as usize
}

/// Mutation: the block index indexes the lock array unreduced.
#[cfg(feature = "mut_x6_shard_out_of_range")]
pub fn shard_of(b: u64, shards: usize) -> (r: usize)
    requires
        shards > 0,
        (shards as u64) & ((shards - 1) as u64) == 0,
    ensures
        r < shards,
        r == shard_spec(b, shards),
{
    b as usize
}

/// The shards a write of blocks `s..=e` locks.
pub open spec fn range_shards(s: u64, e: u64, shards: usize) -> ISet<usize> {
    ISet::new(|x: usize| exists|c: u64| s <= c <= e && shard_spec(c, shards) == x)
}

/// Writers whose block ranges share a block lock a common shard.
pub proof fn thm_x_a_writers_of_a_shared_block_take_one_lock(s1: u64, e1: u64, s2: u64, e2: u64, c: u64, shards: usize)
    requires
        shards > 0,
        s1 <= c <= e1,
        s2 <= c <= e2,
    ensures
        range_shards(s1, e1, shards).contains(shard_spec(c, shards)),
        range_shards(s2, e2, shards).contains(shard_spec(c, shards)),
{
}

/// A writer inside its read-modify-write of `b` holds `shard_spec(b)`; two writers hold one shard only if it is the same lock, which E-mutex
/// grants to one. So two writers inside a read-modify-write of the same block never overlap, and two that overlap are on blocks of one shard.
pub proof fn thm_x_two_holders_of_a_shard_never_share_a_block(b1: u64, b2: u64, shards: usize, held1: usize, held2: usize)
    requires
        shards > 0,
        held1 == shard_spec(b1, shards),
        held2 == shard_spec(b2, shards),
        held1 != held2,
    ensures
        b1 != b2,
{
}

/// Each writer's rank is the highest shard it holds; it waits for a shard higher than every shard it holds (ascending acquisition). A wait for a
/// shard some other writer holds therefore goes to a writer of higher rank, so a chain of waits strictly rises and no cycle forms. With E-mutex's
/// release, the writer of the highest rank in any set of waiting writers is not waiting, so it proceeds and releases.
pub proof fn lemma_x_a_wait_goes_to_a_higher_ranked_holder(rank_a: int, wants_a: int, rank_b: int)
    requires
        wants_a > rank_a,
        rank_b >= wants_a,
    ensures
        rank_a < rank_b,
{
}

// ---- the pre-image of a materialization ----

pub open spec fn preimage_lands_spec(token_live: bool, clean: bool) -> bool {
    token_live && clean
}

/// `token_live`: the claim's token is the block's live token (`PromoteClaimBitmap::if_valid`); `clean`: the block is `CLEAN`.
#[cfg(not(any(feature = "mut_x4_preimage_ignores_token", feature = "mut_x5_preimage_ignores_clean")))]
pub fn preimage_lands(token_live: bool, clean: bool) -> (r: bool)
    ensures
        r == preimage_lands_spec(token_live, clean),
        r ==> token_live && clean,
{
    token_live && clean
}

/// Mutations: the token is not consulted (a block re-claimed by a later writer is landed over); the state is not consulted (a block a guest write
/// committed is landed over).
#[cfg(any(feature = "mut_x4_preimage_ignores_token", feature = "mut_x5_preimage_ignores_clean"))]
pub fn preimage_lands(token_live: bool, clean: bool) -> (r: bool)
    ensures
        r == preimage_lands_spec(token_live, clean),
        r ==> token_live && clean,
{
    if cfg!(feature = "mut_x4_preimage_ignores_token") { clean } else { token_live }
}

/// One block, one claim. `touched`: a guest write made the block present since the claim (every such write invalidates the token first, in the same
/// step as the present).
pub struct Blk {
    pub claimed: bool,
    pub token_live: bool,
    pub touched: bool,
    pub clean: bool,
}

pub enum BEv {
    /// A materialization claims the block: a fresh live token.
    Claim,
    /// A guest write makes the block present: invalidate the token, then CLEAN.
    GuestPresent,
    /// The guest write's commit: the block is DIRTY.
    GuestCommit,
    /// The materialization's landing decision with the data-file write lock held.
    Land,
}

pub open spec fn bstep(s: Blk, e: BEv) -> Blk {
    match e {
        BEv::Claim => Blk { claimed: true, token_live: true, touched: false, clean: true },
        BEv::GuestPresent => Blk { token_live: false, touched: true, clean: true, ..s },
        BEv::GuestCommit => Blk { clean: false, ..s },
        BEv::Land => Blk { claimed: false, token_live: false, ..s },
    }
}

pub open spec fn binv(s: Blk) -> bool {
    // The token is live exactly while no guest write touched the block since the claim.
    s.claimed ==> (s.token_live == !s.touched)
}

pub proof fn lemma_x_a_step_keeps_the_token_honest(s: Blk, e: BEv)
    requires
        binv(s),
    ensures
        binv(bstep(s, e)),
{
}

/// A materialization lands its pre-image only on a block no guest write touched since the claim: the pre-image is then the block's content.
pub proof fn thm_x_a_stale_preimage_never_lands(s: Blk)
    requires
        binv(s),
        s.claimed,
        preimage_lands_spec(s.token_live, s.clean),
    ensures
        !s.touched,
        s.clean,
{
}

/// Liveness: a claim whose block no guest wrote lands. A refusal is the guest's newer data, not the pre-image's absence.
pub proof fn lemma_x_an_untouched_clean_claim_lands(s: Blk)
    requires
        binv(s),
        s.claimed,
        !s.touched,
        s.clean,
    ensures
        preimage_lands_spec(s.token_live, s.clean),
{
}

} // verus!
