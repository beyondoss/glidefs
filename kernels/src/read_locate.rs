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
//! [`thm_a_block_a_node_lacks_and_the_manifest_names_is_read_from_the_store`] states them together.
//!
//! Mutations (`scripts/verify-kernels.sh --features <m>` must go red): `mut_absent_block_reads_local` (a block not present locally is read from
//! the local file), `mut_named_block_reads_zero` (a block the index names, not in the clean cache, reads as zeros).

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
