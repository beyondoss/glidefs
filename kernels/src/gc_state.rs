//! The collector's own memory and its report (`cli/gc.rs`, `cli/gc/state.rs`). The memory is one object per pool (dead marks of its packs and
//! `oci/` blobs, first sights of `Creating` heads) and one for the database (dead marks of layers). It is read before its pool is collected and
//! written after with a conditional request, so a stored state is always one a run made from the state before it: two runs never merge.

use vstd::prelude::*;

verus! {

/// What the run found where the state is kept.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Prior {
    /// No object.
    Absent,
    /// An object, read and parsed.
    Read,
    /// An object that does not parse.
    Corrupt,
    /// The read failed: nothing is known of the object.
    Unreadable,
}

/// What the run does with the object when it is done.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Write {
    Nothing,
    /// PUT create-only.
    Create,
    /// PUT `If-Match` on the version read.
    Replace,
    /// DELETE `If-Match` on the version read.
    Remove,
}

/// `changed`: the state after the run differs from the one read. `empty`: it holds nothing.
pub fn save_plan(prior: Prior, dry_run: bool, changed: bool, empty: bool) -> (w: Write)
    ensures
        (dry_run || prior == Prior::Unreadable) ==> w == Write::Nothing,
        w == Write::Create <==> !dry_run && prior == Prior::Absent && !empty,
        w == Write::Replace <==> !dry_run && !empty && ((prior == Prior::Read && changed) || prior == Prior::Corrupt),
        w == Write::Remove <==> !dry_run && empty && (prior == Prior::Read || prior == Prior::Corrupt),
{
    if dry_run {
        return Write::Nothing;
    }
    match prior {
        Prior::Unreadable => Write::Nothing,
        Prior::Absent => if empty { Write::Nothing } else { Write::Create },
        // Mutation `mut_gc_state_empty_kept`: a state that emptied is not removed, so the marks the run dropped stay stored.
        Prior::Read => if empty {
            if cfg!(feature = "mut_gc_state_empty_kept") { Write::Nothing } else { Write::Remove }
        } else if changed {
            Write::Replace
        } else {
            Write::Nothing
        },
        Prior::Corrupt => if empty { Write::Remove } else { Write::Replace },
    }
}

/// A pool state object found by listing them: removed only if the run found no such pool (`If-Match` on the version listed, so one written since
/// is left).
pub fn listed_plan(pool_found: bool) -> (w: Write)
    ensures
        w == Write::Remove <==> !pool_found,
        w == Write::Nothing <==> pool_found,
{
    // Mutation `mut_gc_live_state_removed`: every listed state is removed, so no pool keeps what a run saw.
    if pool_found && !cfg!(feature = "mut_gc_live_state_removed") { Write::Nothing } else { Write::Remove }
}

/// What a stored dead mark says of the object under its key now: whether it is a mark of it, and whether it has aged the grace period.
/// `of_this_object`: the mark was made of the object that stands there (its write time matches). A mark of an earlier object under the same key
/// marks nothing and has no age.
pub fn mark_age(of_this_object: bool, marked_ms: u64, now_ms: u64, grace_ms: u64) -> (r: (bool, bool))
    ensures
        r.0 == of_this_object,
        r.1 <==> of_this_object && marked_ms + grace_ms <= now_ms,
{
    // Mutation `mut_gc_mark_ignores_object`: an earlier object's mark ages its replacement.
    let ours = of_this_object || cfg!(feature = "mut_gc_mark_ignores_object");
    (ours, ours && now_ms >= marked_ms && now_ms - marked_ms >= grace_ms)
}

/// What a run may say of itself. `covered`: every pool it found was judged to the end, the database-wide sweeps ran to the end and it was not
/// stopped. `complete`: covered, and `--max-deletes` left nothing. `ok` (exit 0): covered and nothing failed; the delete limit alone is not a failure.
pub fn run_verdict(found: usize, judged: usize, sweeps_done: bool, stopped: bool, limit_reached: bool, no_faults: bool) -> (r: (bool, bool))
    ensures
        r.0 <==> judged == found && sweeps_done && !stopped && !limit_reached,
        r.1 <==> judged == found && sweeps_done && !stopped && no_faults,
{
    // Mutation `mut_gc_coverage_unchecked`: a pool that was not judged does not count against the run.
    let covered = (judged == found || cfg!(feature = "mut_gc_coverage_unchecked")) && sweeps_done && !stopped;
    // Mutation `mut_gc_limit_unreported`: a run that left deletes over calls itself complete.
    (covered && (!limit_reached || cfg!(feature = "mut_gc_limit_unreported")), covered && no_faults)
}

} // verus!
