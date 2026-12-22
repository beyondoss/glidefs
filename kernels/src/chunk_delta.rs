//! What can differ between one chunk of two volume manifests that read from one store: the decision
//! `BlockHandler::blocks_differing_from` takes before a delta push skips bytes without reading them (`ext4::diff_to_tar`).
//!
//! A pack is immutable and a block is read from the newest pack of its chunk that names it, else it is zeros. So where the target's list is
//! the base's with packs appended, a block no appended pack names reads the same in both
//! ([`thm_a_block_no_appended_pack_names_reads_the_same`]). Any other pair of lists (a compaction, a rewrite) says nothing, and every
//! block of the chunk is read and compared.
//!
//! Mutation (`scripts/verify-kernels.sh --features <m>` must go red): `mut_delta_any_longer_list_is_appended` (a list at least as long as
//! the base's counts as appended to it, whatever it holds).

use vstd::prelude::*;

verus! {

/// `common` is the length of the two lists' common prefix. `Some(n)`: the target can differ from the base only in the blocks its packs from
/// `n` on name. `None`: in any block.
pub fn appended_from(base_len: usize, target_len: usize, common: usize) -> (r: Option<usize>)
    ensures
        r == (if common == base_len && base_len <= target_len { Some(base_len) } else { None::<usize> }),
{
    if cfg!(feature = "mut_delta_any_longer_list_is_appended") {
        return if base_len <= target_len { Some(base_len) } else { None };
    }
    if common == base_len && base_len <= target_len { Some(base_len) } else { None }
}

/// A chunk's content at `block`: the newest (last) pack that names it, `None` for zeros.
pub open spec fn resolve<V>(packs: Seq<Map<u32, V>>, block: u32) -> Option<V>
    decreases packs.len(),
{
    if packs.len() == 0 {
        None
    } else if packs.last().dom().contains(block) {
        Some(packs.last()[block])
    } else {
        resolve(packs.drop_last(), block)
    }
}

/// Soundness of the skip.
pub proof fn thm_a_block_no_appended_pack_names_reads_the_same<V>(base: Seq<Map<u32, V>>, target: Seq<Map<u32, V>>, block: u32)
    requires
        base.len() <= target.len(),
        target.subrange(0, base.len() as int) == base,
        forall|i: int| base.len() <= i < target.len() ==> !(#[trigger] target[i]).dom().contains(block),
    ensures
        resolve(target, block) == resolve(base, block),
    decreases target.len(),
{
    if target.len() == base.len() {
        assert(target =~= base);
    } else {
        let shorter = target.drop_last();
        assert(shorter.subrange(0, base.len() as int) =~= base);
        thm_a_block_no_appended_pack_names_reads_the_same(base, shorter, block);
    }
}

} // verus!
