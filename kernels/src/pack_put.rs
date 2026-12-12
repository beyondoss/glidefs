//! What a create-only pack PUT that came back "already exists" proves: pure, proven with Verus, called verbatim by `ContentStore::upload_pack`
//! (the single-PUT pack). S3 answers a conditional create (`If-None-Match: *`) with 409 `ConditionalRequestConflict` when another operation on
//! the key (a collector's DELETE of the same key) overlaps the PUT, and the client maps that 409 to `AlreadyExists` without a retry. So
//! `AlreadyExists` alone does not say the pack is in the store; the caller commits index entries into it, so it is verified first.
//!
//! * [`after_exists`]: after `AlreadyExists`, with the HEAD of the key (`probe`) and the creates that have failed so far (`failed`, counting
//!   this one): `Stored` only when the key is present at the pack's own size (the pack is a dedup hit); `Create` (create it again) only when
//!   the key is absent and `attempts::Site::PackCreate` has tries left; `Fail` otherwise (an object of another size stands, the HEAD did not
//!   answer, or the creates ran out): the caller returns an error and never reports the pack stored.
//! * Safety [`lemma_a_pack_is_stored_only_if_present_at_its_size`]: `Stored` implies the HEAD saw the key at the pack's size.
//!   [`lemma_an_absent_key_is_never_stored`] and [`lemma_an_unknown_probe_is_never_stored`] are its two corners.
//! * Liveness [`lemma_an_absent_key_is_created_again_until_the_bound`] with [`lemma_a_loop_that_finds_the_key_absent_gives_up_at_its_bound`]:
//!   an absent key is created again while the site has tries, and a loop that finds it absent every time ends after exactly `bound` creates
//!   (the ranking `bound - failed`, no fairness axiom).
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red, and the `pack_put` tests in `kernels/tests` and `glidefs`'s
//! `an_already_exists_pack_that_is_absent_is_not_reported_stored` fail): `mut_alreadyexists_is_present` (the verify is skipped: every
//! `AlreadyExists` is `Stored`), `mut_absent_after_conflict_is_ok` (an absent key is `Stored`).

use vstd::prelude::*;

use crate::attempts::{Next, Site};

verus! {

/// What the HEAD after `AlreadyExists` saw.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Probe {
    /// An object stands at the key; `size_matches`: its size is the pack's.
    Present { size_matches: bool },
    /// The store says there is no object at the key (the conflicting operation was a delete).
    Absent,
    /// The HEAD failed or answered nothing usable.
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    /// The pack is in the store: a dedup hit, the caller may name it.
    Stored,
    /// The key is absent: create it again (the caller counts the try).
    Create,
    /// Report an error; the pack is not stored.
    Fail,
}

#[cfg(not(any(feature = "mut_alreadyexists_is_present", feature = "mut_absent_after_conflict_is_ok")))]
pub open spec fn after_exists_spec(probe: Probe, failed: u32) -> Verdict {
    match probe {
        Probe::Present { size_matches } => if size_matches { Verdict::Stored } else { Verdict::Fail },
        Probe::Absent => if crate::attempts::next_spec(Site::PackCreate, failed, true) is Again { Verdict::Create } else { Verdict::Fail },
        Probe::Unknown => Verdict::Fail,
    }
}

/// Mutation: every `AlreadyExists` is a dedup hit (no verify).
#[cfg(feature = "mut_alreadyexists_is_present")]
pub open spec fn after_exists_spec(probe: Probe, failed: u32) -> Verdict {
    Verdict::Stored
}

/// Mutation: an absent key is reported stored.
#[cfg(all(feature = "mut_absent_after_conflict_is_ok", not(feature = "mut_alreadyexists_is_present")))]
pub open spec fn after_exists_spec(probe: Probe, failed: u32) -> Verdict {
    match probe {
        Probe::Present { size_matches } => if size_matches { Verdict::Stored } else { Verdict::Fail },
        Probe::Absent => Verdict::Stored,
        Probe::Unknown => Verdict::Fail,
    }
}

/// The verdict on a create-only pack PUT that answered `AlreadyExists` (`failed` counts it).
pub fn after_exists(probe: Probe, failed: u32) -> (r: Verdict)
    ensures
        r == after_exists_spec(probe, failed),
{
    #[cfg(feature = "mut_alreadyexists_is_present")]
    {
        Verdict::Stored
    }
    #[cfg(all(feature = "mut_absent_after_conflict_is_ok", not(feature = "mut_alreadyexists_is_present")))]
    {
        match probe {
            Probe::Present { size_matches } => if size_matches { Verdict::Stored } else { Verdict::Fail },
            Probe::Absent => Verdict::Stored,
            Probe::Unknown => Verdict::Fail,
        }
    }
    #[cfg(not(any(feature = "mut_alreadyexists_is_present", feature = "mut_absent_after_conflict_is_ok")))]
    {
        match probe {
            Probe::Present { size_matches } => if size_matches { Verdict::Stored } else { Verdict::Fail },
            Probe::Absent => {
                match crate::attempts::next_try(Site::PackCreate, failed, true) {
                    Next::Again => Verdict::Create,
                    Next::GiveUp => Verdict::Fail,
                }
            }
            Probe::Unknown => Verdict::Fail,
        }
    }
}

/// Safety: a pack is reported stored only when the HEAD saw the key at the pack's size.
pub proof fn lemma_a_pack_is_stored_only_if_present_at_its_size(probe: Probe, failed: u32)
    requires
        after_exists_spec(probe, failed) is Stored,
    ensures
        probe == (Probe::Present { size_matches: true }),
{
}

/// Corner: an absent key is never reported stored.
pub proof fn lemma_an_absent_key_is_never_stored(failed: u32)
    ensures
        !(after_exists_spec(Probe::Absent, failed) is Stored),
{
}

/// Corner: a HEAD that did not answer never counts the pack stored.
pub proof fn lemma_an_unknown_probe_is_never_stored(failed: u32)
    ensures
        after_exists_spec(Probe::Unknown, failed) is Fail,
{
}

/// Liveness: an absent key is created again while the site has tries left, and given up on at the bound.
pub proof fn lemma_an_absent_key_is_created_again_until_the_bound(failed: u32)
    ensures
        (failed < crate::attempts::bound_spec(Site::PackCreate)) == (after_exists_spec(Probe::Absent, failed) is Create),
        failed >= crate::attempts::bound_spec(Site::PackCreate) ==> after_exists_spec(Probe::Absent, failed) is Fail,
{
}

/// The creates a loop makes from `failed` failures on when the key is absent every time. Ranking: `bound - failed`.
pub open spec fn creates_from(failed: u32) -> nat
    decreases crate::attempts::bound_spec(Site::PackCreate) - failed,
    when failed < crate::attempts::bound_spec(Site::PackCreate)
{
    if after_exists_spec(Probe::Absent, (failed + 1) as u32) is Create { 1 + creates_from((failed + 1) as u32) } else { 1 }
}

/// Liveness: a loop that finds the key absent every time makes exactly `bound` creates and ends with `Fail`.
pub proof fn lemma_a_loop_that_finds_the_key_absent_gives_up_at_its_bound(failed: u32)
    requires
        failed < crate::attempts::bound_spec(Site::PackCreate),
    ensures
        creates_from(failed) == crate::attempts::bound_spec(Site::PackCreate) - failed,
    decreases crate::attempts::bound_spec(Site::PackCreate) - failed,
{
    if after_exists_spec(Probe::Absent, (failed + 1) as u32) is Create {
        lemma_a_loop_that_finds_the_key_absent_gives_up_at_its_bound((failed + 1) as u32);
    }
}

} // verus!
