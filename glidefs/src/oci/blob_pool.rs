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

/// A publish's pending-publish marker on a blob, standing from before the blob is uploaded until the manifests naming it are written.
pub fn blob_marker_key(oci_base: &str, hex: &str, tag: &str) -> String {
    format!("{}/pending/{}/{}.mk", oci_base.trim_end_matches('/'), hex, tag)
}

pub fn pending_prefix(oci_base: &str) -> String {
    format!("{}/pending/", oci_base.trim_end_matches('/'))
}

/// A collector's claim on a blob: one key per collector token; only its owner removes it.
pub fn blob_claim_key(oci_base: &str, hex: &str, token: u64) -> String {
    format!("{}/claims/{}/{}", oci_base.trim_end_matches('/'), hex, token)
}

/// Mark the blob for `tag` (idempotent), then read the collectors' claims: a claim stands, the marker is removed and the publish is to be
/// retried (the collector deletes the blob; the retry uploads it afresh). `gc_liveness::upload_verdict` decides.
pub async fn hold_blob_for_publish(store: &Arc<dyn ObjectStore>, oci_base: &str, hex: &str, tag: &str) -> Result<()> {
    use glidefs_kernels::gc_liveness::{Slot, UploadVerdict, upload_verdict};
    let marker = ObjectPath::from(blob_marker_key(oci_base, hex, tag));
    store.put(&marker, PutPayload::from_static(b"")).await.context("put blob marker")?;
    let claims = ObjectPath::from(format!("{}/claims/{}", oci_base.trim_end_matches('/'), hex));
    let claim = match store.list(Some(&claims)).next().await {
        Some(Ok(_)) => Slot::Claimed,
        None => Slot::Free,
        Some(Err(e)) => {
            let _ = store.delete(&marker).await;
            return Err(e).context("read blob claims");
        }
    };
    match upload_verdict(claim, 0, 1) {
        UploadVerdict::Proceed => Ok(()),
        _ => {
            let _ = store.delete(&marker).await;
            anyhow::bail!("blob {hex} is claimed by a collector: retry the publish once it is gone")
        }
    }
}

/// The publish is over (its manifests are written, or it failed): remove its markers. Idempotent.
pub async fn release_blobs(store: &Arc<dyn ObjectStore>, oci_base: &str, hexes: &[String], tag: &str) {
    for hex in hexes {
        let marker = ObjectPath::from(blob_marker_key(oci_base, hex, tag));
        if let Err(e) = store.delete(&marker).await
            && !matches!(e, object_store::Error::NotFound { .. })
        {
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
pub async fn scan_manifests(store: &Arc<dyn ObjectStore>, oci_base: &str) -> (Vec<Vec<u8>>, bool) {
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
