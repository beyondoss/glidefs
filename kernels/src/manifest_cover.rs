//! Whether the manifest in the store names the packs a flush is about to evict blocks for, as pure functions proven with Verus, called
//! verbatim by `glidefs`'s `WriteCache::flush_dirty_body` (the atomic flush: upload, manifest sync, evict).
//!
//! A flush appends the packs it uploaded to the in-memory manifest and then PUTs it. When the PUT fails the in-memory manifest names packs the
//! store's does not (it is *ahead*). The next flush finds those packs there: its per-export dedup skips them and its cross-flush dedup judges
//! blocks dominated by them, so it stages nothing, and a flush that staged nothing used to evict with `covered = true` without a PUT: blocks
//! evicted for packs no stored manifest names, lost at the next restart (NEW-4).
//!
//! * [`needs_put`]: a flush PUTs the manifest when it staged a pack or the in-memory manifest is ahead of the last one stored.
//! * [`covered`]: blocks are evicted only when no PUT was needed or the PUT landed.
//!
//! The model ([`Cover`], [`step`]) is the in-memory manifest `vm`, the stored manifest `store` (the packs each names), the flag `ahead` and
//! the blocks evicted. [`thm_an_evicted_block_is_named_by_the_stored_manifest`]: every evicted block's pack is in the stored manifest, through
//! any number of flushes whose PUT fails or lands (inductive: [`lemma_every_event_keeps_the_invariant`]).
//! Liveness: [`lemma_an_ahead_manifest_is_put_by_the_next_flush`] (a failed PUT is retried by the next flush whatever it stages, and its
//! landing evicts), [`lemma_a_flush_with_nothing_ahead_puts_nothing`] (no extra PUT on the steady path).
//!
//! The stored manifest is this writer's only while this writer owns the head. A pass that writes no commit asks ([`must_ask_owner`]):
//! [`thm_only_the_owner_publishes_blocks`], `mut_unwritten_flush_unasked`.
//!
//! Mutation (`scripts/verify-kernels.sh --features mut_new4_today` must go red): the flush PUTs only when it staged a pack (as before).

use vstd::prelude::*;

verus! {

pub open spec fn needs_put_spec(staged: bool, ahead: bool) -> bool {
    if cfg!(feature = "mut_new4_today") { staged } else { staged || ahead }
}

pub fn needs_put(staged: bool, ahead: bool) -> (b: bool)
    ensures
        b == needs_put_spec(staged, ahead),
{
    if cfg!(feature = "mut_new4_today") {
        staged
    } else {
        staged || ahead
    }
}

pub open spec fn covered_spec(needed: bool, landed: bool) -> bool {
    !needed || landed
}

pub fn covered(needed: bool, landed: bool) -> (b: bool)
    ensures
        b == covered_spec(needed, landed),
{
    !needed || landed
}

/// Whether a flush pass asks the head if this writer still owns it: the pass is about to evict blocks as published and no commit of its was
/// written (every block is named by the manifest already, or the commit would have changed nothing: `head_kernel::commit_needed`), so it has
/// heard nothing from the store. A superseded writer's manifest is not the volume's, and what it names says nothing of what the volume holds.
///
/// Mutation: `mut_unwritten_flush_unasked` never asks.
pub fn must_ask_owner(evicting: bool, committed: bool) -> (b: bool)
    ensures
        b == must_ask_owner_spec(evicting, committed),
{
    evicting && !committed && !cfg!(feature = "mut_unwritten_flush_unasked")
}

pub open spec fn must_ask_owner_spec(evicting: bool, committed: bool) -> bool {
    evicting && !committed && !cfg!(feature = "mut_unwritten_flush_unasked")
}

/// Whether a pass can end without an error: a commit lands only for the head's owner (the head's CAS and its token fence, `head_kernel`), and
/// the question [`must_ask_owner_spec`] puts is answered yes only to the owner.
pub open spec fn pass_ends_ok(evicting: bool, committed: bool, owner: bool) -> bool {
    &&& committed ==> owner
    &&& must_ask_owner_spec(evicting, committed) ==> owner
}

/// A pass that reports blocks published was the owner's: a superseded writer's evicts none, whether or not there was anything to commit.
pub proof fn thm_only_the_owner_publishes_blocks(evicting: bool, committed: bool, owner: bool)
    requires
        pass_ends_ok(evicting, committed, owner),
        evicting,
    ensures
        owner,
{
}

/// Liveness (completeness): the owner is never refused, and a pass with no block to evict asks nothing (a drain with nothing dirty makes no
/// request).
pub proof fn lemma_the_owner_passes_and_an_idle_pass_asks_nothing(evicting: bool, committed: bool)
    ensures
        pass_ends_ok(evicting, committed, true),
        !must_ask_owner_spec(false, committed),
        committed ==> !must_ask_owner_spec(evicting, committed),
{
}

/// The model: packs named by the in-memory manifest and by the stored one, whether the in-memory one is ahead, the packs blocks were evicted for.
pub struct Cover {
    pub vm: Set<int>,
    pub store: Set<int>,
    pub ahead: bool,
    pub evicted: Set<int>,
}

/// One flush of a block whose data is in pack `pack`: the flush stages `pack` unless the manifest already names it (the per-export dedup skip;
/// a block dominated by an existing pack is the same case), then PUTs or not as [`needs_put_spec`] says, and the PUT lands or not.
pub open spec fn step(c: Cover, pack: int, put_lands: bool) -> Cover {
    let staged = !c.vm.contains(pack);
    let vm = c.vm.insert(pack);
    let ahead = c.ahead || staged;
    let needed = needs_put_spec(staged, c.ahead);
    let landed = needed && put_lands;
    let store = if landed { vm } else { c.store };
    Cover {
        vm,
        store,
        ahead: if landed { false } else { ahead },
        evicted: if covered_spec(needed, landed) { c.evicted.insert(pack) } else { c.evicted },
    }
}

pub open spec fn inv(c: Cover) -> bool {
    &&& c.store.subset_of(c.vm)
    &&& c.evicted.subset_of(c.store)
    &&& !c.ahead ==> c.vm == c.store
}

pub proof fn lemma_the_empty_start_is_in_the_invariant(c: Cover)
    requires
        c.vm == Set::<int>::empty(),
        c.store == Set::<int>::empty(),
        c.evicted == Set::<int>::empty(),
        !c.ahead,
    ensures
        inv(c),
{
}

pub proof fn lemma_every_event_keeps_the_invariant(c: Cover, pack: int, put_lands: bool)
    requires
        inv(c),
    ensures
        inv(step(c, pack, put_lands)),
{
    let n = step(c, pack, put_lands);
    let staged = !c.vm.contains(pack);
    let needed = needs_put_spec(staged, c.ahead);
    assert(c.vm.insert(pack).contains(pack));
    assert forall|p: int| c.vm.contains(p) implies c.vm.insert(pack).contains(p) by {}
    if !needed {
        assert(!staged && !c.ahead);
        assert(c.vm == c.store);
        assert(c.store.contains(pack));
        assert(c.vm.insert(pack) =~= c.vm);
    }
    assert(n.store.subset_of(n.vm));
    assert(n.evicted.subset_of(n.store));
    if !n.ahead {
        assert(n.vm =~= n.store);
    }
}

/// NEW-4: every block evicted was evicted for a pack the stored manifest names, so a restart reads every block it evicted.
pub proof fn thm_an_evicted_block_is_named_by_the_stored_manifest(c: Cover, pack: int, put_lands: bool)
    requires
        inv(c),
    ensures
        forall|p: int| step(c, pack, put_lands).evicted.contains(p) ==> step(c, pack, put_lands).store.contains(p),
{
    lemma_every_event_keeps_the_invariant(c, pack, put_lands);
}

/// Liveness: after a failed PUT (the manifest is ahead) the next flush PUTs, whatever it stages; once that lands its block is evicted.
pub proof fn lemma_an_ahead_manifest_is_put_by_the_next_flush(c: Cover, pack: int)
    requires
        inv(c),
        c.ahead,
    ensures
        ({
            let n = step(c, pack, true);
            n.store == n.vm && !n.ahead && n.evicted.contains(pack)
        }),
{
}

/// No extra PUT on the steady path: a flush of a block whose pack is already stored, with nothing ahead, evicts without a PUT.
pub proof fn lemma_a_flush_with_nothing_ahead_puts_nothing(c: Cover, pack: int)
    requires
        inv(c),
        !c.ahead,
        c.vm.contains(pack),
    ensures
        !needs_put_spec(!c.vm.contains(pack), c.ahead),
        step(c, pack, false).evicted.contains(pack),
{
}

} // verus!

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_manifest_ahead_of_the_store_is_put_before_anything_is_evicted() {
        // Nothing staged, but the in-memory manifest is ahead: PUT, and evict only if it landed.
        assert!(needs_put(false, true));
        assert!(!covered(needs_put(false, true), false));
        assert!(covered(needs_put(false, true), true));
        // Nothing staged, nothing ahead: no PUT, covered.
        assert!(!needs_put(false, false));
        assert!(covered(needs_put(false, false), false));
        // A staged pack is PUT.
        assert!(needs_put(true, false));
        assert!(!covered(needs_put(true, false), false));
    }
}
