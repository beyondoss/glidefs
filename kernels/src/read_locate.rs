//! Where a read finds a block: the decision `WriteCache::locate_block` (`glidefs/src/block/write_cache/read.rs`) takes for every read path
//! (`read`, the ublk read plan, `resolve_block`, readahead). A block a node does not hold locally (`NOT_PRESENT`: every block of a node that has
//! just attached a volume another node wrote) is read from the store through the volume manifest's pack index, by the content hash the index
//! names; a block no pack names is zeros.
//!
//! * [`local_candidate`]: the local file may answer only a `DIRTY` or `SYNCING` block (then its read must also succeed); `NOT_PRESENT` and `CLEAN` (claimed, data
//!   possibly not yet written: the file is sparse zeros) never answer, so a block this node does not hold is never read from its own file.
//! * [`cold_location`]: once the manifest's packs were searched: a block the index names (`resolved`) with data (`comp_length != 0`) is the clean
//!   cache's copy of that hash or a fetch from the store, never zeros; zeros only for a block no pack names, or one a pack names as a zero tombstone.
//!
//! * [`walk_step`]: the walk over a chunk's packs, newest first, leaves a pack behind only on that pack's own index: an index that is not in hand
//!   (not cached, evicted, unreadable) is needed, never passed over (an older pack would answer with older bytes, or none with zeros).
//!
//! [`thm_a_block_a_node_lacks_and_the_manifest_names_is_read_from_the_store`] states the first two together.
//!
//! Mutations (`scripts/verify-kernels.sh --features <m>` must go red): `mut_absent_block_reads_local` (a block not present locally is read from
//! the local file), `mut_named_block_reads_zero` (a block the index names, not in the clean cache, reads as zeros), `mut_missing_index_passed_over`
//! (the walk goes on to an older pack past an index it does not hold).

use vstd::prelude::*;

verus! {

pub const NOT_PRESENT: u8 = 0;
pub const CLEAN: u8 = 1;
pub const DIRTY: u8 = 2;
pub const SYNCING: u8 = 3;

/// Where a block's bytes come from, past the local file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cold {
    /// Unwritten (no pack names it) or a zero tombstone.
    Zero,
    /// The clean cache holds the block's content, addressed by the hash the pack index names.
    Cached,
    /// Fetch it from the store at the coordinates the pack index names.
    Fetch,
}

pub open spec fn local_candidate_spec(state: u8) -> bool {
    state == DIRTY || state == SYNCING
}

/// May the local file answer this block? Only a `DIRTY` or `SYNCING` one (its data is on the SSD); the caller then reads it, and falls through
/// to the store when the read finds the block evicted in between.
pub fn local_candidate(state: u8) -> (c: bool)
    ensures
        c == local_candidate_spec(state),
{
    if cfg!(feature = "mut_absent_block_reads_local") {
        return true;
    }
    state == DIRTY || state == SYNCING
}

pub open spec fn cold_location_spec(resolved: bool, comp_length: u32, cached: bool) -> Cold {
    if !resolved || comp_length == 0 {
        Cold::Zero
    } else if cached {
        Cold::Cached
    } else {
        Cold::Fetch
    }
}

/// `resolved`: some pack of the block's chunk names the block (newest first); `comp_length`: its compressed length (0 = zero tombstone);
/// `cached`: the clean cache holds that hash.
pub fn cold_location(resolved: bool, comp_length: u32, cached: bool) -> (c: Cold)
    ensures
        c == cold_location_spec(resolved, comp_length, cached),
{
    if cfg!(feature = "mut_named_block_reads_zero") && resolved && !cached {
        return Cold::Zero;
    }
    if !resolved || comp_length == 0 {
        Cold::Zero
    } else if cached {
        Cold::Cached
    } else {
        Cold::Fetch
    }
}

/// What the walk holds of one pack's index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Index {
    /// The index is in hand and names the block.
    Names,
    /// The index is in hand and does not name the block.
    Lacks,
    /// The index is not in hand: never read, evicted, or the read of it failed.
    NotInHand,
}

/// What the walk does with that pack.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Walk {
    /// This pack answers for the block.
    Answer,
    /// Go on to the next older pack.
    Older,
    /// The index must be fetched, or the read fails.
    Needed,
}

pub open spec fn walk_spec(index: Index) -> Walk {
    match index {
        Index::Names => Walk::Answer,
        Index::Lacks => Walk::Older,
        Index::NotInHand => Walk::Needed,
    }
}

/// One step of the newest-first walk over a chunk's packs. A pack is left behind only when its index is in hand and lacks the block, so
/// whatever answers (an older pack, or zeros when none is left) was preceded by the index of every newer pack.
pub fn walk_step(index: Index) -> (w: Walk)
    ensures
        w == walk_spec(index),
        w == Walk::Older <==> index == Index::Lacks,
        w == Walk::Answer <==> index == Index::Names,
{
    match index {
        Index::Names => Walk::Answer,
        Index::Lacks => Walk::Older,
        Index::NotInHand => {
            if cfg!(feature = "mut_missing_index_passed_over") {
                return Walk::Older;
            }
            Walk::Needed
        }
    }
}

/// Liveness partner of the refusal: an index in hand always answers or moves the walk on, so a walk that holds every index it meets ends.
pub proof fn lemma_an_index_in_hand_is_never_needed_again(index: Index)
    requires
        index != Index::NotInHand,
    ensures
        walk_spec(index) != Walk::Needed,
{
}

/// A block a node does not hold locally (`NOT_PRESENT`, whatever the local read says) is never answered by the local file; and one the pack index
/// names with data is read from the store (the clean cache's copy of the same hash, or a fetch), never as zeros.
pub proof fn thm_a_block_a_node_lacks_and_the_manifest_names_is_read_from_the_store(
    comp_length: u32,
    cached: bool,
)
    requires
        comp_length != 0,
    ensures
        !local_candidate_spec(NOT_PRESENT),
        !local_candidate_spec(CLEAN),
        cold_location_spec(true, comp_length, cached) == (if cached { Cold::Cached } else { Cold::Fetch }),
        cold_location_spec(true, comp_length, cached) != Cold::Zero,
{
}

} // verus!
