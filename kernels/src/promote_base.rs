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
//!
//! Every bless (the HTTP one, `ExportRouter::run_bless_oci_task_inner`, and the CLI's, all through `ContentStore::publish_base`) is a second writer of `bases/{name}`: it checks the name is free when the request
//! arrives, pulls for minutes, then publishes. A base another node's bless or a promote published meanwhile is the same case as a promote's:
//! [`bless_verdict`] is [`promote_verdict`] for the bless's bytes (a bless publishes into a free name, is a no-op for identical bytes, and is a
//! conflict otherwise; it never replaces another writer's base).
//!
//! * [`thm_a_bless_never_replaces_another_base`] (OCI-8): a bless whose bytes differ from the base's leaves that base as it was.
//! * [`thm_a_bless_publishes_only_into_a_free_name`] (OCI-8): `Publish` only when no base exists, so the PUT is create-only.
//! * [`lemma_a_refused_bless_ends_by_naming_a_free_base`]: a bless of a name no base holds is published.
//!
//! Mutation (`--features mut_oci8_today` must go red): the bless publishes over whatever base is there (today, `router.rs:3227`
//! `replace_manifest`: a HEAD for the version, then `If-Match` on it).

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

/// What a bless of `ours` answers when the store holds `existing` under the name at publish time. Today (`mut_oci8_today`): `Publish` whatever
/// the base holds, the PUT being `If-Match` on the version just read.
#[cfg(not(feature = "mut_oci8_today"))]
pub open spec fn bless_spec(existing: Option<Seq<u8>>, ours: Seq<u8>) -> Promote {
    verdict_spec(existing, ours)
}

#[cfg(feature = "mut_oci8_today")]
pub open spec fn bless_spec(existing: Option<Seq<u8>>, ours: Seq<u8>) -> Promote {
    Promote::Publish
}

pub fn bless_verdict(existing: Option<&[u8]>, ours: &[u8]) -> (v: Promote)
    ensures
        v == bless_spec(match existing { Some(b) => Some(b@), None => None }, ours@),
{
    if cfg!(feature = "mut_oci8_today") {
        return Promote::Publish;
    }
    promote_verdict(existing, ours)
}

/// A bless that finds another base with other bytes leaves it as it was.
pub proof fn thm_a_bless_never_replaces_another_base(b: Seq<u8>, ours: Seq<u8>)
    requires
        b != ours,
    ensures
        base_after(Some(b), ours, bless_spec(Some(b), ours)) == Some(b),
{
}

/// `Publish` (the only verdict that writes) needs a free name: the publish is create-only.
pub proof fn thm_a_bless_publishes_only_into_a_free_name(existing: Option<Seq<u8>>, ours: Seq<u8>)
    ensures
        bless_spec(existing, ours) == Promote::Publish ==> existing.is_none(),
{
}

/// Liveness: a bless of a name no base holds is published (a refused caller picks a free name; no fairness needed).
pub proof fn lemma_a_refused_bless_ends_by_naming_a_free_base(ours: Seq<u8>)
    ensures
        bless_spec(None, ours) == Promote::Publish,
{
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

// ---- A scratch bless claims its name ----
//
// A bless scratch's packs are held by markers the collector reclaims once the bless is dead (`gc_liveness::marker_reclaimable_at`: a token a TTL and a
// margin old). A PUT that landed after that, naming a pack the collector then deleted, is the one thing a clock cannot exclude: a request's latency is
// the store's. So the bless does not publish with a create-only PUT into a free name. It first PUTs a CLAIM at `bases/{name}` (a placeholder, create-only,
// carrying its scratch token), and publishes its base with `If-Match` on that claim. The collector deletes the claim, `If-Match` on the version it read,
// BEFORE it reclaims the scratch's markers (`reap_verdict`): a PUT that lands after is refused by the store, whatever its latency. A name holding a
// claim is taken, like a name holding a base.
//
// * [`thm_a_scratch_publish_writes_only_over_its_own_claim`]: a scratch's bless writes only as `IfMatchClaim`, and only when the name holds its own claim.
// * [`thm_a_reaped_scratch_cannot_write_the_name`]: after the reaper has run for a scratch, that scratch's bless writes nothing, whatever the slot held.
// * [`thm_a_name_with_a_claim_is_taken`]: a claim is written only into a free name and resumed only by the token that wrote it.
// * [`thm_the_reaper_never_deletes_a_base`]: the reaper deletes a claim of the token named, never a base and never another bless's claim.
// Liveness partners: [`lemma_a_free_name_is_claimed`], [`lemma_a_reaped_claim_frees_the_name_for_a_rerun`], [`lemma_a_dead_blesss_claim_is_reaped`].
//
// Mutation (`--features mut_bless_put_plain` must go red): the bless's publish is a plain PUT, not `If-Match` on its claim.

/// What `bases/{name}` holds, as a bless sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Slot {
    /// No object.
    Free,
    /// A bless's claim, carrying that bless's scratch token.
    Claimed(u64),
    /// A base; `same`: its content equals the manifest this bless would publish (`bless_verdict` is `AlreadyThere`).
    Base { same: bool },
}

/// How a bless publishes into the slot it found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Put {
    /// A bless with no scratch (`ours` is `None`): PUT only if the name is still free.
    CreateOnly,
    /// A scratch's bless: PUT only if the claim it holds is still the version read.
    IfMatchClaim,
    /// Mutant only: a PUT over whatever is there.
    Overwrite,
    /// The base is already there.
    AlreadyThere,
    /// Another writer holds the name (a base with other content, another bless's claim): nothing is written.
    Conflict,
    /// A scratch's claim is gone (the collector reaped it): nothing is written, and the bless fails visibly.
    Refused,
}

/// `ours`: the scratch token of a bless that claimed the name (`None`: a bless with no scratch, whose packs no collector reclaims by time).
pub open spec fn bless_put_spec(slot: Slot, ours: Option<u64>) -> Put {
    match slot {
        Slot::Base { same } => if same { Put::AlreadyThere } else { Put::Conflict },
        Slot::Free => match ours {
            None => Put::CreateOnly,
            Some(_) => Put::Refused,
        },
        Slot::Claimed(t) => match ours {
            Some(o) => if o == t {
                if cfg!(feature = "mut_bless_put_plain") { Put::Overwrite } else { Put::IfMatchClaim }
            } else {
                Put::Conflict
            },
            None => Put::Conflict,
        },
    }
}

pub fn bless_put(slot: Slot, ours: Option<u64>) -> (r: Put)
    ensures
        r == bless_put_spec(slot, ours),
{
    match slot {
        Slot::Base { same } => if same { Put::AlreadyThere } else { Put::Conflict },
        Slot::Free => match ours {
            None => Put::CreateOnly,
            Some(_) => Put::Refused,
        },
        Slot::Claimed(t) => match ours {
            Some(o) => if o == t {
                if cfg!(feature = "mut_bless_put_plain") { Put::Overwrite } else { Put::IfMatchClaim }
            } else {
                Put::Conflict
            },
            None => Put::Conflict,
        },
    }
}

/// A verdict that writes the name.
pub open spec fn put_writes(p: Put) -> bool {
    p == Put::CreateOnly || p == Put::IfMatchClaim || p == Put::Overwrite
}

/// A scratch's bless writes the name only as an `If-Match` on its own claim: the store refuses that PUT once the claim is deleted, whenever it lands.
/// Red under `mut_bless_put_plain`.
pub proof fn thm_a_scratch_publish_writes_only_over_its_own_claim(slot: Slot, token: u64)
    ensures
        put_writes(bless_put_spec(slot, Some(token))) ==> (bless_put_spec(slot, Some(token)) == Put::IfMatchClaim && slot == Slot::Claimed(token)),
{
}

/// A bless with no scratch publishes as before (OCI-8): create-only into a free name, never over a claim or another base.
pub proof fn thm_a_plain_bless_never_writes_over_a_claim_or_a_base(slot: Slot)
    ensures
        put_writes(bless_put_spec(slot, None)) ==> slot == Slot::Free,
{
}

/// What a bless does at its start with the name's slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Claim {
    /// PUT the claim create-only.
    Create,
    /// The claim is this bless's own (a retry after a lost answer): nothing to write.
    Resume,
    /// Another bless's claim holds the name.
    Taken,
    /// A base stands: this bless needs no claim, because it can never write the name (`bless_put_spec` over a base is `AlreadyThere` or `Conflict`);
    /// a rerun of a bless that already published is a no-op, as before.
    Settled,
}

pub open spec fn claim_spec(slot: Slot, token: u64) -> Claim {
    match slot {
        Slot::Free => Claim::Create,
        Slot::Claimed(t) => if t == token { Claim::Resume } else { Claim::Taken },
        Slot::Base { .. } => Claim::Settled,
    }
}

pub fn claim_verdict(slot: Slot, token: u64) -> (r: Claim)
    ensures
        r == claim_spec(slot, token),
{
    match slot {
        Slot::Free => Claim::Create,
        Slot::Claimed(t) => if t == token { Claim::Resume } else { Claim::Taken },
        Slot::Base { .. } => Claim::Settled,
    }
}

/// A name holding another bless's claim is taken: a claim is written only into a free name and resumed only by the token that wrote it.
pub proof fn thm_a_name_with_a_claim_is_taken(slot: Slot, token: u64, other: u64)
    requires
        other != token,
    ensures
        claim_spec(slot, token) == Claim::Create ==> slot == Slot::Free,
        claim_spec(slot, token) == Claim::Resume ==> slot == Slot::Claimed(token),
        claim_spec(Slot::Claimed(other), token) == Claim::Taken,
{
}

/// A bless that finds a base takes no claim and writes nothing: it is `AlreadyThere` or `Conflict`, as OCI-8 has it.
pub proof fn thm_a_bless_over_a_base_takes_no_claim_and_writes_nothing(same: bool, token: u64, ours: Option<u64>)
    ensures
        claim_spec(Slot::Base { same }, token) == Claim::Settled,
        !put_writes(bless_put_spec(Slot::Base { same }, ours)),
{
}

/// Liveness: a free name is claimed (no fairness needed).
pub proof fn lemma_a_free_name_is_claimed(token: u64)
    ensures
        claim_spec(Slot::Free, token) == Claim::Create,
{
}

/// What the collector does with the slot of a scratch whose markers it is about to reclaim (`token`: the scratch's).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reap {
    /// DELETE the claim, `If-Match` on the version read.
    Delete,
    /// Nothing of this scratch's is there.
    Leave,
}

pub open spec fn reap_spec(slot: Slot, token: u64) -> Reap {
    match slot {
        Slot::Claimed(t) => if t == token { Reap::Delete } else { Reap::Leave },
        _ => Reap::Leave,
    }
}

pub fn reap_verdict(slot: Slot, token: u64) -> (r: Reap)
    ensures
        r == reap_spec(slot, token),
{
    match slot {
        Slot::Claimed(t) => if t == token { Reap::Delete } else { Reap::Leave },
        _ => Reap::Leave,
    }
}

/// The reaper deletes only the claim of the token it was given: never a base, never another bless's claim.
pub proof fn thm_the_reaper_never_deletes_a_base(slot: Slot, token: u64)
    ensures
        reap_spec(slot, token) == Reap::Delete ==> slot == Slot::Claimed(token),
{
}

/// The slot once the collector has run its verdict (`reap_spec`) for `token`'s scratch: the claim is deleted, anything else stands.
pub open spec fn after_reap(slot: Slot, token: u64) -> Slot {
    match reap_spec(slot, token) {
        Reap::Delete => Slot::Free,
        Reap::Leave => slot,
    }
}

/// The rule: whatever `bases/{name}` held, once the collector has reaped a scratch's slot that scratch's bless cannot write the name. The store
/// refuses its `If-Match` PUT (the claim it names is gone), a late one included, and a new publish starts from the slot read and finds nothing of its own.
pub proof fn thm_a_reaped_scratch_cannot_write_the_name(slot: Slot, token: u64)
    ensures
        !put_writes(bless_put_spec(after_reap(slot, token), Some(token))),
{
}

/// Liveness: a dead bless's own claim, once reaped, leaves a name any fresh bless claims (no fairness needed): the refused bless ends by a rerun.
pub proof fn lemma_a_reaped_claim_frees_the_name_for_a_rerun(token: u64, rerun: u64)
    ensures
        claim_spec(after_reap(Slot::Claimed(token), token), rerun) == Claim::Create,
{
}

/// Liveness: a dead bless's claim (the reaper is given its token) is deleted.
pub proof fn lemma_a_dead_blesss_claim_is_reaped(token: u64)
    ensures
        reap_spec(Slot::Claimed(token), token) == Reap::Delete,
{
}

} // verus!
