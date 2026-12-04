//! What a promote of a snapshot to `bases/{name}` answers, as a pure function proven with Verus, called by `ExportRouter::promote_snapshot_to_base`.
//! A promote is idempotent only for the same content: a base already holding the snapshot's manifest answers `AlreadyThere`; a base holding any other
//! manifest is a `Conflict` (the API answers 409), never a success that published nothing.
//!
//! * [`promote_verdict`]: `Publish` when no base exists, `AlreadyThere` when the base's bytes equal the snapshot's, `Conflict` otherwise.
//! * [`thm_a_successful_promote_leaves_the_snapshot_as_the_base`]: after `Publish` (the base is the snapshot's bytes) or `AlreadyThere`, the base holds
//!   exactly the snapshot's manifest; only `Conflict` leaves another.
//! * [`lemma_a_conflict_ends_by_naming_a_free_base`]: a refused promote under a name no base holds is `Publish` (the caller's way out is a new name).
//!
//! Mutation (`scripts/verify-kernels.sh --features mut_oci10_today` must go red): an existing base answers `AlreadyThere` whatever it holds (today,
//! `router.rs:2594-2608`).

use vstd::prelude::*;

verus! {

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Promote {
    Publish,
    AlreadyThere,
    Conflict,
}

#[cfg(not(feature = "mut_oci10_today"))]
pub open spec fn verdict_spec(existing: Option<Seq<u8>>, snapshot: Seq<u8>) -> Promote {
    match existing {
        None => Promote::Publish,
        Some(b) => if b == snapshot { Promote::AlreadyThere } else { Promote::Conflict },
    }
}

/// Today: an existing base is `AlreadyThere` whatever it holds.
#[cfg(feature = "mut_oci10_today")]
pub open spec fn verdict_spec(existing: Option<Seq<u8>>, snapshot: Seq<u8>) -> Promote {
    match existing {
        None => Promote::Publish,
        Some(_) => Promote::AlreadyThere,
    }
}

/// The base after the promote: a `Publish` writes the snapshot's bytes, the others leave it.
pub open spec fn base_after(existing: Option<Seq<u8>>, snapshot: Seq<u8>, v: Promote) -> Option<Seq<u8>> {
    match v {
        Promote::Publish => Some(snapshot),
        _ => existing,
    }
}

fn bytes_equal(a: &[u8], b: &[u8]) -> (r: bool)
    ensures
        r == (a@ == b@),
{
    if a.len() != b.len() {
        return false;
    }
    let mut i: usize = 0;
    while i < a.len()
        invariant
            a@.len() == b@.len(),
            0 <= i <= a.len(),
            forall|j: int| 0 <= j < i ==> a@[j] == b@[j],
        decreases a.len() - i,
    {
        if a[i] != b[i] {
            return false;
        }
        i += 1;
    }
    proof {
        assert(a@ =~= b@);
    }
    true
}

pub fn promote_verdict(existing: Option<&[u8]>, snapshot: &[u8]) -> (v: Promote)
    ensures
        v == verdict_spec(match existing { Some(b) => Some(b@), None => None }, snapshot@),
{
    match existing {
        None => Promote::Publish,
        Some(b) => {
            if cfg!(feature = "mut_oci10_today") {
                return Promote::AlreadyThere;
            }
            if bytes_equal(b, snapshot) { Promote::AlreadyThere } else { Promote::Conflict }
        }
    }
}

/// After a promote that is not a conflict, the base holds exactly the snapshot's manifest.
pub proof fn thm_a_successful_promote_leaves_the_snapshot_as_the_base(existing: Option<Seq<u8>>, snapshot: Seq<u8>)
    ensures
        verdict_spec(existing, snapshot) != Promote::Conflict ==> base_after(existing, snapshot, verdict_spec(existing, snapshot)) == Some(snapshot),
{
}

/// Liveness: a promote under a name no base holds is published (a refused caller picks a free name; no fairness needed).
pub proof fn lemma_a_conflict_ends_by_naming_a_free_base(snapshot: Seq<u8>)
    ensures
        verdict_spec(None, snapshot) == Promote::Publish,
{
}

} // verus!
