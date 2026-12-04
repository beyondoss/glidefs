//! The `oci/` tree of an export (`{db}/exports/{prefix}/oci/`): the blobs `oci-distribution`'s publish uploads and the manifests that name them
//! (`OCI-11`). The collector reclaims a blob no manifest names by theorem G's protocol (`glidefs_kernels::oci_blobs`), so a publish that failed
//! after its uploads leaves nothing behind, and a publish in flight is never reclaimed.
//!
//! ```text
//! oci/blobs/sha256/{hex}          layer and config blobs
//! oci/manifests/{tag}             manifest by tag
//! oci/manifests/sha256/{hex}      manifest by digest
//! oci/pending/{hex}/{tag}.mk      a publish's pending marker on a blob it uploads or reuses
//! oci/claims/{hex}/{token}        a collector's claim on a blob, one key per collector token
//! ```

use std::collections::HashSet;
use std::sync::Arc;

use anyhow::{Context, Result};
use futures::StreamExt;
use object_store::path::Path as ObjectPath;
use glidefs_kernels::gc_liveness::Ph;
use object_store::ObjectStore;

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

/// A publish's pending-publish marker on a blob, standing from before the blob is uploaded until the manifests naming it are written.
pub fn blob_marker_key(oci_base: &str, hex: &str, tag: &str, token: u64) -> String {
    format!("{}/pending/{}/{}@{}.mk", oci_base.trim_end_matches('/'), hex, tag, token)
}

pub fn pending_prefix(oci_base: &str) -> String {
    format!("{}/pending/", oci_base.trim_end_matches('/'))
}

/// A collector's claim on a blob: one key per collector token; only its owner removes it.
pub fn blob_claim_key(oci_base: &str, hex: &str, token: u64) -> String {
    format!("{}/claims/{}/{}", oci_base.trim_end_matches('/'), hex, token)
}

/// Where a publish's writer stands on a blob (`gc_liveness::writer_step`'s `to`): `Some(Ph::Pub)` once its marker holds the blob.
pub type Phase = Option<Ph>;

/// What one try to hold a blob came to.
#[derive(Debug, PartialEq, Eq)]
pub enum Hold {
    /// The marker stands and no claim does: upload. Where the writer stands (`writer_step`).
    Held(Option<Ph>),
    /// A collector's claim stands: the marker is removed; try again after the collector is done with the blob.
    Retry,
}

/// Mark the blob for `tag` (idempotent), then read the collectors' claims (theorem G's writer step, `gc_liveness::upload_verdict`): a claim
/// removes the marker and is `Retry` while tries remain (`attempt` of `max`), then an error. The caller uploads only on `Held`.
pub async fn hold_blob_for_publish(store: &Arc<dyn ObjectStore>, oci_base: &str, hex: &str, tag: &str, token: u64, attempt: u32, max: u32) -> Result<Hold> {
    use glidefs_kernels::gc_liveness::{Slot, UploadVerdict, WEv, upload_verdict, writer_step};
    let marker = ObjectPath::from(blob_marker_key(oci_base, hex, tag, token));
    let put = writer_step(None, WEv::Mark);
    crate::effects::store().put_marker(&**store, &marker, put.act).await.context("put blob marker")?;
    let claims = ObjectPath::from(format!("{}/claims/{}", oci_base.trim_end_matches('/'), hex));
    let claim = match store.list(Some(&claims)).next().await {
        Some(Ok(_)) => Slot::Claimed,
        None => Slot::Free,
        Some(Err(e)) => {
            let _ = crate::effects::store().delete_own_marker(&**store, &marker, writer_step(put.to, WEv::Failed).act).await;
            return Err(e).context("read blob claims");
        }
    };
    let verdict = upload_verdict(claim, attempt, max);
    let checked = writer_step(put.to, WEv::Checked(verdict));
    match verdict {
        UploadVerdict::Proceed => Ok(Hold::Held(checked.to)),
        verdict => {
            let _ = crate::effects::store().delete_own_marker(&**store, &marker, checked.act).await;
            if verdict == UploadVerdict::FreshId {
                Ok(Hold::Retry)
            } else {
                anyhow::bail!("blob {hex} stays claimed by a collector: retry the publish once it is gone")
            }
        }
    }
}

/// [`hold_blob_for_publish`] until it holds the blob or runs out of tries.
pub async fn hold_blob(store: &Arc<dyn ObjectStore>, oci_base: &str, hex: &str, tag: &str, token: u64, max: u32) -> Result<Option<Ph>> {
    let mut attempt = 0u32;
    loop {
        if let Hold::Held(phase) = hold_blob_for_publish(store, oci_base, hex, tag, token, attempt, max).await? {
            return Ok(phase);
        }
        attempt += 1;
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }
}

/// The publish is over: remove its markers, by the writer's step (`published`: its manifests are written, so the step is `Published` then
/// `Released`; else it gave up). Each entry is `(blob, where its writer stands)`. Idempotent.
pub async fn release_blobs(store: &Arc<dyn ObjectStore>, oci_base: &str, held: &[(String, Option<Ph>)], tag: &str, token: u64, published: bool) {
    use glidefs_kernels::gc_liveness::{WEv, writer_step};
    for (hex, phase) in held {
        let marker = ObjectPath::from(blob_marker_key(oci_base, hex, tag, token));
        let act = if published {
            // Called once the publish committed its owner record and wrote its manifests: Committed, Published, then Released.
            let committed = writer_step(*phase, WEv::Committed);
            writer_step(writer_step(committed.to, WEv::Published).to, WEv::Released).act
        } else {
            writer_step(*phase, WEv::GaveUp).act
        };
        if act != glidefs_kernels::gc_liveness::MarkAct::Remove {
            continue;
        }
        if let Err(e) = crate::effects::store().delete_own_marker(&**store, &marker, act).await {
            tracing::warn!(error = %e, blob = %hex, "failed to remove a blob's pending-publish marker");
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

/// The hex names of the blobs stored under `oci/blobs/sha256/`.
pub async fn list_blobs(store: &Arc<dyn ObjectStore>, oci_base: &str) -> Result<Vec<String>> {
    let prefix = blobs_prefix(oci_base);
    let mut stream = store.list(Some(&ObjectPath::from(prefix.clone())));
    let mut out = Vec::new();
    while let Some(meta) = stream.next().await {
        let key = meta?.location.to_string();
        if let Some(hex) = key.strip_prefix(&prefix)
            && !hex.contains('/')
        {
            out.push(hex.to_string());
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
pub const HOLD_ATTEMPTS: u32 = 5;
