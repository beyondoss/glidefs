//! The `oci/` tree of an export (`{db}/exports/{prefix}/oci/`): the blobs `oci-distribution`'s publish uploads and the manifests that name them
//! (`OCI-11`). The collector reclaims a blob no manifest names by theorem G's protocol (`glidefs_kernels::oci_blobs`), so a publish that failed
//! after its uploads leaves nothing behind, and a publish in flight is never reclaimed.
//!
//! ```text
//! oci/blobs/sha256/{hex}          layer and config blobs
//! oci/manifests/{tag}             manifest by tag
//! oci/manifests/sha256/{hex}      manifest by digest
//! oci/pending/{hex}/{tag}.{owner}.mk  a publish's pending marker on a blob it uploads or reuses
//! oci/claims/{hex}/{token}        a collector's claim on a blob, one key per collector token
//! ```

use std::collections::HashSet;
use std::sync::Arc;

use anyhow::{Context, Result};
use futures::StreamExt;
use object_store::path::Path as ObjectPath;
pub use glidefs_kernels::gc_liveness::{Owner, Release};
use object_store::{ObjectStore, PutPayload};

/// Strip the `sha256:` prefix.
pub fn digest_hex(digest: &str) -> &str {
    digest.strip_prefix("sha256:").unwrap_or(digest)
}

pub fn blobs_prefix(oci_base: &str) -> String {
    format!("{}/blobs/sha256/", oci_base.trim_end_matches('/'))
}

pub fn blob_key(oci_base: &str, hex: &str) -> String {
    format!("{}{}", blobs_prefix(oci_base), hex)
}

pub fn manifests_prefix(oci_base: &str) -> String {
    format!("{}/manifests/", oci_base.trim_end_matches('/'))
}

/// A publish's pending-publish marker on a blob, standing from before the blob is uploaded until the manifests naming it are written:
/// `{oci}/pending/{hex}/{tag}.{owner}.mk`, one per publish (its [`Owner`]), so two publishes of one tag hold two markers and each removes
/// only its own. Markers of the older `{tag}.mk` form are removed only by the operator's `abandon_bless_markers`.
pub fn blob_marker_key(oci_base: &str, hex: &str, tag: &str, owner: Owner) -> String {
    if cfg!(feature = "mut_oci_marker_by_name_today") {
        // Origin: the marker is keyed by the tag alone, so two publishes of one tag share it.
        return format!("{}/pending/{}/{}.mk", oci_base.trim_end_matches('/'), hex, tag);
    }
    format!("{}/pending/{}/{}.{:016x}.mk", oci_base.trim_end_matches('/'), hex, tag, owner.token())
}

/// A fresh owner for one bless or publish (64 random bits).
pub fn fresh_owner() -> Owner {
    Owner::fresh()
}

/// The object store's marker PUT, the only impl of [`MarkerPut`](glidefs_kernels::gc_liveness::MarkerPut): [`Marked`](glidefs_kernels::gc_liveness::Marked)
/// is made only from this PUT's own `Ok`. The fn takes the `PutMark` only `Marked::put` mints.
pub struct StoreMarkers<'a>(pub &'a Arc<dyn ObjectStore>);

impl glidefs_kernels::gc_liveness::MarkerPut for StoreMarkers<'_> {
    type Error = object_store::Error;
    async fn put_marker(&self, mark: glidefs_kernels::gc_liveness::PutMark, key: &str) -> Result<(), Self::Error> {
        // The key names the mark's owner (`{tag}.{owner:016x}.mk`): a PUT at a key carrying another owner's token is refused, so the mark cannot
        // write another writer's marker. Nothing is written on a mismatch; the caller sees the error.
        if !cfg!(feature = "mut_marker_put_any_key") && !key.ends_with(&format!(".{:016x}.mk", mark.owner().token())) {
            return Err(object_store::Error::Generic { store: "oci marker", source: format!("marker key {key:?} does not carry the mark's owner").into() });
        }
        self.0.put(&ObjectPath::from(key), PutPayload::from_static(b"")).await.map(|_| ())
    }
}

pub fn pending_prefix(oci_base: &str) -> String {
    format!("{}/pending/", oci_base.trim_end_matches('/'))
}

/// A collector's claim on a blob: one key per collector token; only its owner removes it.
pub fn blob_claim_key(oci_base: &str, hex: &str, token: u64) -> String {
    format!("{}/claims/{}/{}", oci_base.trim_end_matches('/'), hex, token)
}

/// What one try to hold a blob came to.
#[derive(Debug, PartialEq, Eq)]
pub enum Hold {
    /// The marker stands and no claim does: upload.
    Held(Release),
    /// A collector's claim stands: the marker is removed; try again after the collector is done with the blob.
    Retry,
}

/// Mark the blob for `tag` (idempotent), then read the collectors' claims (theorem G's writer step, `gc_liveness::upload_verdict`): a claim
/// removes the marker and is `Retry` while tries remain (`attempt` of `max`), then an error. The caller uploads only on `Held`.
pub async fn hold_blob_for_publish(store: &Arc<dyn ObjectStore>, oci_base: &str, hex: &str, tag: &str, owner: Owner, attempt: u32, max: u32) -> Result<Hold> {
    use glidefs_kernels::gc_liveness::{Held, Marked, Slot};
    let marker = ObjectPath::from(blob_marker_key(oci_base, hex, tag, owner));
    let marked = Marked::put(&StoreMarkers(store), owner, marker.as_ref()).await.context("put blob marker")?;
    let claims = ObjectPath::from(format!("{}/claims/{}", oci_base.trim_end_matches('/'), hex));
    let claim = match store.list(Some(&claims)).next().await {
        Some(Ok(_)) => Slot::Claimed,
        None => Slot::Free,
        Some(Err(e)) => {
            // The claims could not be read: the marker goes, and one that cannot is counted (it pins the blob while the publisher lives).
            let e = anyhow::Error::from(e).context("read blob claims");
            return Err(match retract_blob_marker(store, &marker, marked.claims_unreadable()).await {
                Ok(()) => e,
                Err(d) => e.context(d.to_string()),
            });
        }
    };
    match marked.verdict(claim, attempt, max) {
        Held::Proceed(release) => Ok(Hold::Held(release)),
        // A claim stands: the marker must go before the retry or the failure is reported, or the blob stays pinned while this holder lives.
        Held::Retry(r) => {
            retract_blob_marker(store, &marker, r).await?;
            Ok(Hold::Retry)
        }
        Held::GiveUp(r) => {
            retract_blob_marker(store, &marker, r).await?;
            anyhow::bail!("blob {hex} stays claimed by a collector: retry the publish once it is gone")
        }
    }
}

/// Remove a blob marker the kernel licensed removing (`Retract`); one that cannot be removed is counted and returned.
async fn retract_blob_marker(store: &Arc<dyn ObjectStore>, marker: &ObjectPath, _licence: glidefs_kernels::gc_liveness::Retract) -> Result<()> {
    crate::failloud::gone(store.delete(marker).await).map_err(|d| {
        crate::failloud::record(crate::failloud::Leak::OciMarker, marker.as_ref(), &d);
        anyhow::anyhow!("could not remove the marker {marker}: {d}")
    })
}

/// [`hold_blob_for_publish`] until it holds the blob or runs out of tries.
pub async fn hold_blob(store: &Arc<dyn ObjectStore>, oci_base: &str, hex: &str, tag: &str, owner: Owner, max: u32) -> Result<Release> {
    let mut attempt = 0u32;
    loop {
        if let Hold::Held(release) = hold_blob_for_publish(store, oci_base, hex, tag, owner, attempt, max).await? {
            return Ok(release);
        }
        attempt += 1;
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }
}

/// The publish is over (its manifests are written, or it failed): remove its own markers (its `Release`s name its owner). Idempotent.
pub async fn release_blobs(store: &Arc<dyn ObjectStore>, oci_base: &str, held: &[(String, Release)], tag: &str) {
    for (hex, release) in held {
        let marker = ObjectPath::from(blob_marker_key(oci_base, hex, tag, release.owner()));
        // A marker that stays pins its blob while the publisher lives: counted (`glidefs_failloud_total{kind="oci_marker"}`), as `release_layers` does.
        if let Err(e) = crate::failloud::gone(store.delete(&marker).await) {
            crate::failloud::record(crate::failloud::Leak::OciMarker, marker.as_ref(), &e);
        }
    }
}

/// The hex digests of the blobs an OCI image manifest names: its config, then its layers. `None` when the bytes are not a manifest that names
/// both (the scan is then incomplete: nothing is deleted).
pub fn manifest_blob_digests(bytes: &[u8]) -> Option<(Vec<u8>, Vec<Vec<u8>>)> {
    let v: serde_json::Value = serde_json::from_slice(bytes).ok()?;
    let config = digest_hex(v.get("config")?.get("digest")?.as_str()?).as_bytes().to_vec();
    let layers = v
        .get("layers")?
        .as_array()?
        .iter()
        .map(|l| Some(digest_hex(l.get("digest")?.as_str()?).as_bytes().to_vec()))
        .collect::<Option<Vec<_>>>()?;
    Some((config, layers))
}

/// The blobs stored under `oci/blobs/sha256/`: each one's hex name and when it was written.
pub async fn list_blobs(store: &Arc<dyn ObjectStore>, oci_base: &str) -> Result<Vec<(String, chrono::DateTime<chrono::Utc>)>> {
    let prefix = blobs_prefix(oci_base);
    let mut stream = store.list(Some(&ObjectPath::from(prefix.clone())));
    let mut out = Vec::new();
    while let Some(meta) = stream.next().await {
        let meta = meta?;
        if let Some(hex) = meta.location.as_ref().strip_prefix(&prefix)
            && !hex.contains('/')
        {
            out.push((hex.to_string(), meta.last_modified));
        }
    }
    Ok(out)
}

/// The blobs with a pending marker.
pub async fn marked_blobs(store: &Arc<dyn ObjectStore>, oci_base: &str) -> Result<HashSet<String>> {
    let prefix = pending_prefix(oci_base);
    let mut stream = store.list(Some(&ObjectPath::from(prefix.clone())));
    let mut out = HashSet::new();
    while let Some(meta) = stream.next().await {
        let key = meta?.location.to_string();
        if let Some(rel) = key.strip_prefix(&prefix)
            && let Some((hex, _)) = rel.split_once('/')
        {
            out.insert(hex.to_string());
        }
    }
    Ok(out)
}

/// Read every manifest under `oci/manifests/` and gather the digests they name through the kernel's `manifest_digests`. `(digests, complete)`:
/// a manifest that cannot be listed, read or understood makes the scan incomplete.
async fn read_manifests(store: &Arc<dyn ObjectStore>, oci_base: &str) -> (Vec<Vec<u8>>, bool) {
    let prefix = ObjectPath::from(manifests_prefix(oci_base));
    let mut all: Vec<Vec<u8>> = Vec::new();
    let mut keys = Vec::new();
    let mut stream = store.list(Some(&prefix));
    while let Some(meta) = stream.next().await {
        match meta {
            Ok(m) => keys.push(m.location),
            Err(_) => return (all, false),
        }
    }
    for key in keys {
        let bytes = match store.get(&key).await {
            Ok(r) => match r.bytes().await {
                Ok(b) => b,
                Err(_) => return (all, false),
            },
            // Gone since the listing: it names nothing now.
            Err(object_store::Error::NotFound { .. }) => continue,
            Err(_) => return (all, false),
        };
        let Some((config, mut layers)) = manifest_blob_digests(&bytes) else {
            return (all, false);
        };
        glidefs_kernels::oci_blobs::manifest_digests(&mut all, config, &mut layers);
    }
    (all, true)
}

/// One scan of a blob's roots in the kernel's order (`gc_liveness::scan_after(Kind::Blob, ..)`, the order theorem G is proven over for an
/// `oci/` blob): the digests the roots name and whether every root was read. A root that cannot be read ends the scans.
pub async fn scan_manifests(store: &Arc<dyn ObjectStore>, oci_base: &str) -> (Vec<Vec<u8>>, bool) {
    use glidefs_kernels::gc_liveness::{Kind, Root, scan_after};
    let mut all: Vec<Vec<u8>> = Vec::new();
    let mut complete = true;
    let mut prev = None;
    while let Some(root) = scan_after(Kind::Blob, prev) {
        if complete {
            match root {
                Root::Manifests => (all, complete) = read_manifests(store, oci_base).await,
                // A blob has no snapshots: `scan_after(Kind::Blob, ..)` never yields this class.
                Root::Snapshots => {}
            }
        }
        prev = Some(root);
    }
    (all, complete)
}

/// How many times a publish asks to hold a blob a collector has claimed (the collector deletes it, its claim goes, the next try finds none).
pub fn hold_attempts() -> u32 {
    glidefs_kernels::attempts::bound(glidefs_kernels::attempts::Site::HoldBlob)
}

#[cfg(test)]
mod failloud_tests {
    use super::*;
    use crate::failloud::{Leak, count, test_store::DeleteFailing};

    /// A claim stands, so the marker must go; a marker that cannot be removed is an error (never `Retry` over a stranded marker), counted.
    #[tokio::test]
    async fn a_marker_that_cannot_be_removed_under_a_claim_fails_the_hold() {
        let fail = Arc::new(DeleteFailing::new("/pending/"));
        let store: Arc<dyn ObjectStore> = Arc::clone(&fail) as Arc<dyn ObjectStore>;
        let claim = ObjectPath::from("oci/claims/abc/7");
        store.put(&claim, PutPayload::from_static(b"")).await.unwrap();
        let before = count(Leak::OciMarker);
        let owner = fresh_owner();
        let r = hold_blob_for_publish(&store, "oci", "abc", "t", owner, 0, 3).await;
        assert!(r.is_err(), "a stranded marker under a claim is a failure, got {r:?}");
        assert!(count(Leak::OciMarker) > before, "and it is counted");
        fail.heal();
        assert_eq!(hold_blob_for_publish(&store, "oci", "abc", "t", owner, 0, 3).await.unwrap(), Hold::Retry, "healed: the marker goes and the hold retries");
    }

    /// The publish is over: a marker `release_blobs` cannot remove still pins its blob, so it is counted, not only logged.
    #[tokio::test]
    async fn a_marker_that_release_cannot_remove_is_counted() {
        let fail = Arc::new(DeleteFailing::new("/pending/"));
        let store: Arc<dyn ObjectStore> = Arc::clone(&fail) as Arc<dyn ObjectStore>;
        let owner = fresh_owner();
        let marker = ObjectPath::from(blob_marker_key("oci", "abc", "t", owner));
        let Hold::Held(release) = hold_blob_for_publish(&store, "oci", "abc", "t", owner, 0, 3).await.unwrap() else { panic!("no claim stands: held") };
        let before = count(Leak::OciMarker);
        release_blobs(&store, "oci", &[("abc".to_string(), release)], "t").await;
        assert!(count(Leak::OciMarker) > before, "a marker that stayed after the publish is counted");
        assert!(store.head(&marker).await.is_ok(), "and it is still there: this owner's marker is stranded");
        fail.heal();
        // a go-ahead is spent once, so the retry is the SAME bless (the same owner) held again through the kernel's path: it takes its own stranded marker's
        // place and its release removes it
        let Hold::Held(release) = hold_blob_for_publish(&store, "oci", "abc", "t", owner, 0, 3).await.unwrap() else { panic!("no claim stands: held") };
        release_blobs(&store, "oci", &[("abc".to_string(), release)], "t").await;
        assert_eq!(count(Leak::OciMarker), before + 1, "a release that removes the marker counts nothing");
        assert!(matches!(store.head(&marker).await, Err(object_store::Error::NotFound { .. })), "the first owner's stranded marker is gone: the retry cleaned up its own");
    }

    /// A fresh owner is never an earlier one: two writers do not share a marker.
    #[test]
    fn test_fresh_owners_are_distinct() {
        let owners: HashSet<u64> = (0..64).map(|_| fresh_owner().token()).collect();
        assert_eq!(owners.len(), 64, "a fresh owner is never an earlier one");
    }

    /// The marker PUT writes only the mark's own owner's key: another owner's key is refused and nothing lands. Red under `mut_marker_put_any_key`.
    #[tokio::test]
    async fn a_marker_put_cannot_write_another_owners_key() {
        use glidefs_kernels::gc_liveness::Marked;
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let (mine, theirs) = (fresh_owner(), fresh_owner());
        let their_key = blob_marker_key("oci", "abc", "t", theirs);
        assert!(Marked::put(&StoreMarkers(&store), mine, &their_key).await.is_err(), "another owner's key is refused");
        assert!(store.head(&ObjectPath::from(their_key)).await.is_err(), "nothing was written");
        let my_key = blob_marker_key("oci", "abc", "t", mine);
        assert!(Marked::put(&StoreMarkers(&store), mine, &my_key).await.is_ok(), "its own key is written");
        assert!(store.head(&ObjectPath::from(my_key)).await.is_ok());
    }

    /// Two publishes of one tag hold one blob; one fails and releases; the survivor's marker still stands, so the collector keeps the blob its
    /// manifests are about to name. red under `mut_oci_marker_by_name_today` (main's key `{tag}.mk` is shared: the failed publish removes the survivor's).
    #[tokio::test]
    async fn a_failed_publish_does_not_release_another_publishs_marker_of_the_same_tag() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let ra = hold_blob(&store, "oci", "abc", "t", fresh_owner(), 1).await.unwrap();
        let rb = hold_blob(&store, "oci", "abc", "t", fresh_owner(), 1).await.unwrap();
        release_blobs(&store, "oci", &[("abc".to_string(), ra)], "t").await;
        assert!(marked_blobs(&store, "oci").await.unwrap().contains("abc"), "the surviving publish's marker stands: the collector keeps its blob");
        release_blobs(&store, "oci", &[("abc".to_string(), rb)], "t").await;
        assert!(marked_blobs(&store, "oci").await.unwrap().is_empty(), "both released: nothing pins the blob");
    }
}
