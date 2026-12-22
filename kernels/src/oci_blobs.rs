//! Which blobs of an export's `oci/` tree the collector may reclaim, as the same decision theorem G makes for a pack, with the naming this tree has.
//! A publish (`oci-distribution`'s `run_publish`) uploads layer blobs and a config blob under `{prefix}/oci/blobs/sha256/{hex}`, then writes the
//! manifests `oci/manifests/{tag}` and `oci/manifests/sha256/{digest}` that name them. A publish that fails after its uploads, and a republished tag
//! whose old manifest is gone, leave blobs no manifest names; nothing reclaimed them (OCI-11).
//!
//! The protocol is the layer pool's (`reconcile_layers`, itself theorem G's: claim, list the markers, scan the roots again, delete): a publisher
//! puts a pending-publish marker `oci/pending/{hex}/{tag}.mk` BEFORE it uploads, reads the collector claims after it
//! (`gc_liveness::upload_verdict`) and removes the marker once its manifests are written; the collector keeps every blob a manifest names, claims
//! an unnamed one after its grace, lists the markers, reads the manifests again and deletes only if `gc_liveness::delete_decision` says so. A
//! manifest that cannot be read makes the scan incomplete: nothing is deleted.
//!
//! * Interleaving: theorem G's state machine takes a [`gc_liveness::Kind`]; `gc_liveness::thm_g_no_named_blob_is_deleted` is G over a `Kind::Blob`
//!   object (its one root class is the OCI manifests), and the production steps call `upload_verdict`, `scan_after(Kind::Blob, ..)` and `delete_decision`.
//! * [`manifest_digests`]: the digests one manifest names are its config digest followed by every layer digest, in order (a missing config
//!   would let the collector delete the config of a live image).
//! * [`blob_named`]: a blob is named exactly when some manifest of the scan lists its digest.
//! * [`blob_action`] and [`blob_delete`]: [`gc_liveness::gc_action`] and [`gc_liveness::delete_decision`] with `in_manifest = blob_named` and no snapshots.
//! * [`thm_a_named_blob_is_never_claimed_or_deleted`]: along the collector's two decisions, a blob some manifest names is neither claimed nor deleted.
//! * Liveness: [`lemma_an_unnamed_blob_is_reclaimed_within_two_passes`] (a blob no manifest names, no blocking marker, is deleted within two passes
//!   under `grace_fairness`; theorem G's [`gc_liveness::lemma_an_unnamed_pack_is_reclaimed_within_two_passes`] on this naming) and
//!   [`lemma_a_blob_a_publish_names_is_named`] (the partner of the refusal to delete a named blob: a publish's manifest names its blobs, so a
//!   finished publish is never reclaimed and an abandoned one is).
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red): `mut_oci11_today` (the collector never names an `oci/` blob: nothing is
//! ever reclaimed, today), `mut_oci11_ignores_config` (a manifest names its layers only).

#[cfg(verus_only)]
use crate::gc_liveness::{action_spec, delete_decision_spec, grace_fairness, qpass, Q};
use crate::gc_liveness::{delete_decision, gc_action, FinalAction, GcAction};
use vstd::prelude::*;

verus! {

/// Some digest of the scan equals `d`.
pub open spec fn named_in(all: Seq<Seq<u8>>, d: Seq<u8>) -> bool {
    exists|j: int| 0 <= j < all.len() && #[trigger] all[j] == d
}

/// What appending one manifest's digests to the scan's list gives: the config's, then the layers' in order.
pub open spec fn appended(all: Seq<Seq<u8>>, config: Seq<u8>, layers: Seq<Seq<u8>>) -> Seq<Seq<u8>> {
    all + seq![config] + layers
}

/// Append the digests one manifest names to `all`: its config, then each layer.
pub fn manifest_digests(all: &mut Vec<Vec<u8>>, config: Vec<u8>, layers: &mut Vec<Vec<u8>>)
    ensures
        final(all)@.map_values(|x: Vec<u8>| x@) == appended(old(all)@.map_values(|x: Vec<u8>| x@), config@, old(layers)@.map_values(|x: Vec<u8>| x@)),
{
    if !cfg!(feature = "mut_oci11_ignores_config") {
        all.push(config);
    }
    all.append(layers);
}

pub(crate) fn digest_equal(a: &[u8], b: &[u8]) -> (r: bool)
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

/// Whether the scan's digests name the blob `d`.
pub fn blob_named(all: &[Vec<u8>], d: &[u8]) -> (r: bool)
    ensures
        r == named_in(all@.map_values(|x: Vec<u8>| x@), d@),
{
    if cfg!(feature = "mut_oci11_today") {
        // Origin: no code path names an `oci/` blob (`gc.rs` lists `chunks/`, `manifests/`, `layers/` and `images/` only).
        return false;
    }
    let mut j: usize = 0;
    while j < all.len()
        invariant
            0 <= j <= all.len(),
            forall|k: int| 0 <= k < j ==> all@[k]@ != d@,
        decreases all.len() - j,
    {
        if digest_equal(&all[j], d) {
            proof {
                assert(all@.map_values(|x: Vec<u8>| x@)[j as int] == d@);
            }
            return true;
        }
        j += 1;
    }
    proof {
        let m = all@.map_values(|x: Vec<u8>| x@);
        assert(forall|k: int| 0 <= k < m.len() ==> m[k] != d@);
    }
    false
}

/// The collector's first-scan decision for a listed blob: [`gc_action`] with the blob's naming.
pub fn blob_action(named: bool, complete: bool, blocked: bool, marked: bool, grace_elapsed: bool) -> (a: GcAction)
    ensures
        a == action_spec(named, false, complete, blocked, marked, grace_elapsed),
{
    gc_action(named, false, complete, blocked, marked, grace_elapsed)
}

/// The delete decision after the claim, the marker listing and the second read of the manifests.
pub fn blob_delete(claimed: bool, blocking: bool, named_now: bool, complete: bool) -> (r: FinalAction)
    ensures
        r == delete_decision_spec(claimed, blocking, named_now, false, complete),
{
    delete_decision(claimed, blocking, named_now, false, complete)
}

/// Safety: a blob some manifest of the scan names is neither claimed (first scan) nor deleted (second), whatever the markers, claims and grace.
pub proof fn thm_a_named_blob_is_never_claimed_or_deleted(
    all: Seq<Seq<u8>>,
    d: Seq<u8>,
    complete: bool,
    blocked: bool,
    marked: bool,
    grace_elapsed: bool,
    claimed: bool,
    blocking: bool,
)
    requires
        named_in(all, d),
    ensures
        action_spec(named_in(all, d), false, complete, blocked, marked, grace_elapsed) != GcAction::Claim,
        delete_decision_spec(claimed, blocking, named_in(all, d), false, complete) != FinalAction::Delete,
{
}

/// The naming of a manifest: a blob is named after appending a manifest exactly when it was named before, or it is the config, or a layer.
pub proof fn lemma_a_blob_a_publish_names_is_named(all: Seq<Seq<u8>>, config: Seq<u8>, layers: Seq<Seq<u8>>, d: Seq<u8>)
    ensures
        named_in(appended(all, config, layers), d) <==> (named_in(all, d) || d == config || named_in(layers, d)),
        named_in(appended(all, config, layers), config),
{
    let a = appended(all, config, layers);
    if named_in(a, d) {
        let j = choose|j: int| 0 <= j < a.len() && a[j] == d;
        if j < all.len() {
            assert(all[j] == d);
        } else if j == all.len() {
            assert(d == config);
        } else {
            assert(layers[j - all.len() - 1] == d);
        }
    }
    if named_in(all, d) {
        let j = choose|j: int| 0 <= j < all.len() && all[j] == d;
        assert(a[j] == d);
    }
    if d == config {
        assert(a[all.len() as int] == config);
    }
    if named_in(layers, d) {
        let j = choose|j: int| 0 <= j < layers.len() && layers[j] == d;
        assert(a[all.len() + 1 + j] == d);
    }
    assert(a[all.len() as int] == config);
}

/// Liveness: a blob no manifest names and no marker blocks is deleted within TWO collector passes (a dead mark, then the claim and the delete),
/// under `grace_fairness`.
pub proof fn lemma_an_unnamed_blob_is_reclaimed_within_two_passes(all: Seq<Seq<u8>>, d: Seq<u8>, q: Q, ge: spec_fn(bool) -> bool)
    requires
        !named_in(all, d),
        grace_fairness(ge),
    ensures
        !qpass(qpass(q, ge), ge).exists,
{
    crate::gc_liveness::lemma_an_unnamed_pack_is_reclaimed_within_two_passes(q, ge);
}

} // verus!
