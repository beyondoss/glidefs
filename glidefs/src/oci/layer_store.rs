#![allow(clippy::cast_possible_wrap, clippy::cast_sign_loss, clippy::cast_possible_truncation)]
//! Content-addressed OCI **layer** storage — the heart of layer-surviving dedup.
//!
//! Instead of flattening an image's layers into one ext4 (where a shared base
//! layer lands at different block offsets per image and never dedups), each OCI
//! layer is converted independently to a deterministic, overlay-preserving ext4
//! and stored once under a global, content-addressed namespace keyed by the
//! layer digest and the converter's version ([`layer_id`]):
//!
//! ```text
//! {db_path}/layers/{sha256-hex}.c{N}/manifests/layer   ← VolumeManifest
//! {db_path}/layers/{sha256-hex}.c{N}/chunks/****/*.pack ← content-addressed packs
//! {db_path}/images/{name}                          ← ImageDescriptor (layer list)
//! ```
//!
//! Two images that share a layer write to the *same* `layers/{digest}` path, so
//! the packs are identical and stored exactly once. Storing is idempotent: a
//! layer already present (manifest HEAD hit) is skipped. A layer an older
//! converter stored has another id, so it is never reused; once no descriptor
//! names it, `glidefs gc` deletes it like any other unreferenced layer.

use std::io::{Read, Seek, SeekFrom};
use std::sync::Arc;

use anyhow::{Context, Result};
use ext4::tar_convert::{convert_layer_to_ext4, ConvertOptions};
use ext4::writer::WriterOption;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, PutPayload};
use glidefs_kernels::gc_liveness::{Owner, Release};
use crate::oci::blob_pool::StoreMarkers;
use serde::{Deserialize, Serialize};

use crate::block::content_store::ContentStore;
use crate::oci::ext4_store::{deterministic_uuid, store_ext4_stream, BLOCK_SIZE};

/// Manifest name for a stored layer (its sole VolumeManifest).
const LAYER_MANIFEST_NAME: &str = "layer";

/// Strip the `sha256:` algorithm prefix, leaving the hex digest used as the
/// content-addressed path segment.
fn digest_hex(digest: &str) -> &str {
    digest.strip_prefix("sha256:").unwrap_or(digest)
}

/// The version of the layer conversion. Raise it whenever the converter writes other bytes for the same tar
/// (`the_layer_conversion_is_the_one_its_version_names` fails until you do).
const LAYER_CONVERSION: u32 = 3;

/// The name a layer is stored, claimed, marked and described under: `{digest}.c{N}`. [`hold_layer_for_publish`], [`release_layers`]
/// and [`ensure_layer_stored`] take the OCI digest and apply it; an [`ImageDescriptor`] and every `*_key` / path function hold ids.
pub fn layer_id(digest: &str) -> String {
    format!("{digest}.c{LAYER_CONVERSION}")
}

/// Global content-addressed base path of the stored layer `id`: `{db_path}/layers/{hex}.c{N}`.
///
/// Deliberately *not* under any per-image `exports/{prefix}` namespace — the
/// shared location is what lets the same layer dedup across different images.
pub fn layer_base_path(db_path: &str, id: &str) -> String {
    format!("{}/layers/{}", db_path, digest_hex(id))
}

/// S3 key for an image descriptor: `{db_path}/images/{name}`.
pub fn image_key(db_path: &str, name: &str) -> String {
    format!("{}/images/{}", db_path, name)
}

/// A layered bless's pending-publish marker on a layer it stores or reuses, standing from before the layer is used until the image
/// descriptor naming it is written: `{db_path}/layer-pending/{hex}/{image}.{owner}.mk`, one per bless (its [`Owner`]), so two blesses of one
/// image name hold two markers and each removes only its own. The collector does not delete a layer with a marker. Markers of the older
/// `{image}.mk` form (one per name) are removed only by the operator's `abandon_bless_markers`.
pub fn layer_marker_key(db_path: &str, digest: &str, image: &str, owner: Owner) -> String {
    if cfg!(feature = "mut_oci_marker_by_name_today") {
        // Origin: the marker is keyed by the image name alone, so two blesses of one name share it.
        return format!("{}/layer-pending/{}/{}.mk", db_path, digest_hex(digest), image);
    }
    format!("{}/layer-pending/{}/{}.{:016x}.mk", db_path, digest_hex(digest), image, owner.token())
}

/// Is `file` (a marker's file name) a pending-publish marker of `name`: `{name}.mk` (the older, per-name form) or `{name}.{16 hex}.mk`?
pub fn marker_file_is_for(file: &str, name: &str) -> bool {
    let Some(stem) = file.strip_suffix(".mk") else { return false };
    stem == name || stem.strip_prefix(name).and_then(|t| t.strip_prefix('.')).is_some_and(|h| h.len() == 16 && h.bytes().all(|b| b.is_ascii_hexdigit()))
}

/// A collector's claim on a layer: `{db_path}/layer-claims/{hex}/{token}`, one key per collector token; only its owner removes it.
pub fn layer_claim_key(db_path: &str, digest: &str, token: u64) -> String {
    format!("{}/layer-claims/{}/{}", db_path, digest_hex(digest), token)
}

/// Mark the layer for `image` (idempotent), then read the collector's claim: claimed, the marker is removed and the bless fails to be
/// retried (the collector deletes the layer; the retry stores it afresh). `gc_liveness::upload_verdict` decides.
pub async fn hold_layer_for_publish(object_store: &Arc<dyn ObjectStore>, db_path: &str, digest: &str, image: &str, owner: Owner) -> Result<Release> {
    let id = layer_id(digest);
    #[cfg(feature = "mut_g14_today")]
    return origin_reuse_without_a_look(owner).await;
    #[cfg(not(feature = "mut_g14_today"))]
    hold_layer_checked(object_store, db_path, &id, image, owner).await
}

/// Origin's layered bless (`mut_g14_today`): a layer is reused with no marker PUT and no look at a claim. The `Marked` comes from a no-op
/// `MarkerPut` (the PUT origin never made); the one impl outside the object store's, allowed by `gate-sites.py` only under a `mut_` cfg.
#[cfg(feature = "mut_g14_today")]
async fn origin_reuse_without_a_look(owner: Owner) -> Result<Release> {
    use glidefs_kernels::gc_liveness::{Held, Marked, MarkerPut, PutMark, Slot};
    struct NoPut;
    #[cfg(feature = "mut_g14_today")]
    impl MarkerPut for NoPut {
        type Error = std::convert::Infallible;
        async fn put_marker(&self, _mark: PutMark, _key: &str) -> Result<(), Self::Error> {
            Ok(())
        }
    }
    let marked = Marked::put(&NoPut, owner, "").await.unwrap_or_else(|e| match e {});
    let Held::Proceed(release) = marked.verdict(Slot::Free, 0, 1) else { unreachable!("a free slot proceeds") };
    Ok(release)
}

async fn hold_layer_checked(object_store: &Arc<dyn ObjectStore>, db_path: &str, id: &str, image: &str, owner: Owner) -> Result<Release> {
    use futures::StreamExt;
    use glidefs_kernels::gc_liveness::{Held, Marked, Slot};
    let marker = ObjectPath::from(layer_marker_key(db_path, id, image, owner));
    let marked = Marked::put(&StoreMarkers(object_store), owner, marker.as_ref()).await.context("put layer marker")?;
    let claims_prefix = ObjectPath::from(format!("{}/layer-claims/{}", db_path.trim_end_matches('/'), digest_hex(id)));
    let claim = match object_store.list(Some(&claims_prefix)).next().await {
        Some(Ok(_)) => Slot::Claimed,
        None => Slot::Free,
        Some(Err(e)) => {
            let e = anyhow::Error::from(e).context("read layer claims");
            return Err(match retract_layer_marker(object_store, &marker, marked.claims_unreadable()).await {
                Ok(()) => e,
                Err(d) => e.context(d.to_string()),
            });
        }
    };
    match marked.verdict(claim, 0, 1) {
        Held::Proceed(release) => Ok(release),
        Held::Retry(r) | Held::GiveUp(r) => {
            retract_layer_marker(object_store, &marker, r).await?;
            anyhow::bail!("layer {id} is claimed by a collector: retry the bless once it is gone")
        }
    }
}

/// Remove a layer marker the kernel licensed removing (`Retract`); one that cannot be removed is counted (it pins the layer while the
/// bless lives) and returned.
async fn retract_layer_marker(object_store: &Arc<dyn ObjectStore>, marker: &ObjectPath, _licence: glidefs_kernels::gc_liveness::Retract) -> Result<()> {
    crate::failloud::gone(object_store.delete(marker).await).map_err(|d| {
        crate::failloud::record(crate::failloud::Leak::OciMarker, marker.as_ref(), &d);
        anyhow::anyhow!("could not remove the marker {marker}: {d}")
    })
}

/// The image descriptor naming these layers is written: remove this bless's own markers (its `Release`s name its owner, so another bless's
/// marker of the same image name stands).
pub async fn release_layers(object_store: &Arc<dyn ObjectStore>, db_path: &str, held: &[(String, Release)], image: &str) {
    for (digest, release) in held {
        let marker = ObjectPath::from(layer_marker_key(db_path, &layer_id(digest), image, release.owner()));
        if let Err(e) = crate::failloud::gone(object_store.delete(&marker).await) {
            crate::failloud::record(crate::failloud::Leak::OciMarker, marker.as_ref(), &e);
        }
    }
}

/// A layered bless is over, whatever its outcome `r`: remove the markers of every layer it held, so a failed bless does not pin them until
/// an operator clears `layer-pending/`. `r` passes through unchanged (a marker that cannot be removed is counted by [`release_layers`]).
pub async fn settle_layers<T>(object_store: &Arc<dyn ObjectStore>, db_path: &str, held: &[(String, Release)], image: &str, r: Result<T>) -> Result<T> {
    if cfg!(feature = "mut_layer_marker_kept_on_error_today") && r.is_err() {
        // Origin: only a bless that wrote its descriptor released its markers; a failed one left them standing.
        return r;
    }
    release_layers(object_store, db_path, held, image).await;
    r
}

/// Outcome of storing one layer.
#[derive(Debug, Clone)]
pub struct StoredLayer {
    /// The stored layer's [`layer_id`]: what an [`ImageDescriptor`] names.
    pub id: String,
    /// True if the layer was already present (idempotent skip).
    pub already_present: bool,
    /// Bytes uploaded for this layer (0 when skipped).
    pub stored_bytes: u64,
}

/// An image as an ordered list of content-addressed layers. This is all that is
/// stored per image — the layer artifacts hold the actual blocks.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ImageDescriptor {
    /// OCI image reference this was blessed from (informational).
    pub image_ref: String,
    /// OCI config digest (`sha256:...`).
    pub config_digest: String,
    /// Stored layers' ids ([`layer_id`]), bottom-to-top.
    pub layers: Vec<String>,
    /// Compressed size of each layer blob, parallel to `layers`.
    pub layer_sizes: Vec<u64>,
}

impl ImageDescriptor {
    pub fn to_json(&self) -> Result<Vec<u8>> {
        Ok(serde_json::to_vec_pretty(self)?)
    }
    pub fn from_json(bytes: &[u8]) -> Result<Self> {
        Ok(serde_json::from_slice(bytes)?)
    }
}

/// Deterministic device size for a layer's ext4 image.
///
/// Derived solely from the decompressed tar length so the same layer always
/// produces the same geometry (hence byte-identical ext4 → identical packs).
/// Zero blocks past the real content are skipped at store time, so oversizing
/// costs nothing in storage.
fn layer_device_size(tar_len: u64) -> u64 {
    // ×3 (not ×2): extra headroom for block-grid alignment padding, which
    // inflates the logical ext4. The padding is holes/zeros dropped by the
    // block store, so it costs address space, not stored bytes.
    (tar_len.saturating_mul(3).max(64 * 1024 * 1024)).next_power_of_two()
}

/// How layer `id` is converted. The UUID is derived from the id, so the output is byte-identical across images — the property
/// that makes the packs dedup.
fn layer_options(id: &str, device_size: u64) -> ConvertOptions {
    ConvertOptions {
        convert_backslash: false,
        writer_options: vec![
            WriterOption::MaximumDiskSize(device_size as i64),
            WriterOption::Uuid(deterministic_uuid(id)),
            WriterOption::Journal(1024), // 4 MiB journal — same as bless
            // Align large file payloads to the dedup block grid (the volume's
            // 128 KiB block size) so the same file dedups across layers/images.
            WriterOption::AlignData { align: BLOCK_SIZE, min_size: BLOCK_SIZE },
        ],
    }
}

/// Ensure a single OCI layer is stored as a content-addressed ext4 artifact.
///
/// `decompressed_tar` is the layer's *decompressed* tar stream (seekable).
/// Idempotent: if the layer's manifest already exists, returns immediately
/// without re-converting or re-uploading.
pub async fn ensure_layer_stored<R: Read + Seek>(
    object_store: &Arc<dyn ObjectStore>,
    db_path: &str,
    digest: &str,
    mut decompressed_tar: R,
    cond_delete: Arc<dyn crate::metastore::CondDelete>,
) -> Result<StoredLayer> {
    let id = layer_id(digest);
    let base = layer_base_path(db_path, &id);
    let content_store = Arc::new(ContentStore::new(Arc::clone(object_store), &base, cond_delete));

    // Idempotent skip: the layer is content-addressed, so an existing manifest
    // means the identical bytes are already stored.
    if content_store
        .head_manifest(LAYER_MANIFEST_NAME)
        .await
        .context("HEAD layer manifest")?
    {
        return Ok(StoredLayer {
            id,
            already_present: true,
            stored_bytes: 0,
        });
    }

    // Size the device from the decompressed tar length (deterministic per layer).
    let tar_len = decompressed_tar.seek(SeekFrom::End(0))?;
    decompressed_tar.seek(SeekFrom::Start(0))?;
    let device_size = layer_device_size(tar_len);

    // Convert the layer to an overlay-preserving, deterministic ext4.
    let opts = layer_options(&id, device_size);
    let mut ext4_tmp = tempfile::tempfile().context("layer ext4 tempfile")?;
    convert_layer_to_ext4(&mut decompressed_tar, &mut ext4_tmp, &opts)
        .context("convert layer to ext4")?;
    ext4_tmp.seek(SeekFrom::Start(0))?;

    // Stream the ext4 into content-addressed packs + manifest under layers/{id}.
    let (volume_manifest, stats) =
        store_ext4_stream(&content_store, ext4_tmp, device_size, crate::block::block_map::COMPRESSION_BLESS, &crate::block::content_store::PublishOwner::new(LAYER_MANIFEST_NAME, 0, 0)).await?;
    content_store
        .replace_manifest_published(LAYER_MANIFEST_NAME, volume_manifest.serialize()?)
        .await
        .context("put layer manifest")?;

    Ok(StoredLayer {
        id,
        already_present: false,
        stored_bytes: stats.bytes_uploaded,
    })
}

/// Persist an image descriptor at `images/{name}`: create-only when the name is new, `If-Match` the version read when it exists
/// (`content_store::put_json_guarded`, `manifest_publish::publish_mode`). A bless of the same name that wrote between the read and this PUT
/// makes it fail (`PreconditionFailed`, nothing replaced unread): rerun the bless. Never a blind overwrite.
pub async fn put_image_descriptor(
    object_store: &Arc<dyn ObjectStore>,
    db_path: &str,
    name: &str,
    descriptor: &ImageDescriptor,
) -> Result<()> {
    let path = ObjectPath::from(image_key(db_path, name));
    if cfg!(feature = "mut_oci_descriptor_overwrite_today") {
        // Origin: an unconditional PUT; a bless that raced this one is replaced unread.
        // (UFCS: the mutant is main's blind PUT, not a production effect site.)
        ObjectStore::put(object_store.as_ref(), &path, PutPayload::from(descriptor.to_json()?)).await.context("put image descriptor")?;
        return Ok(());
    }
    crate::block::content_store::put_json_guarded(object_store.as_ref(), &path, descriptor.to_json()?)
        .await
        .context("put image descriptor")?;
    Ok(())
}

/// Load an image descriptor, or None if it does not exist.
pub async fn get_image_descriptor(
    object_store: &Arc<dyn ObjectStore>,
    db_path: &str,
    name: &str,
) -> Result<Option<ImageDescriptor>> {
    let path = ObjectPath::from(image_key(db_path, name));
    match object_store.get(&path).await {
        Ok(resp) => {
            let bytes = resp.bytes().await.context("read image descriptor")?;
            Ok(Some(ImageDescriptor::from_json(&bytes)?))
        }
        Err(object_store::Error::NotFound { .. }) => Ok(None),
        Err(e) => Err(e).context("get image descriptor"),
    }
}

/// List all image descriptor names under `{db_path}/images/`.
pub async fn list_image_descriptors(
    object_store: &Arc<dyn ObjectStore>,
    db_path: &str,
) -> Result<Vec<String>> {
    use futures::StreamExt;
    let prefix_str = format!("{}/images/", db_path);
    let prefix = ObjectPath::from(prefix_str.clone());
    let mut names = Vec::new();
    let mut stream = object_store.list(Some(&prefix));
    while let Some(meta) = stream.next().await {
        let meta = meta.context("list images")?;
        let loc = meta.location.to_string();
        if let Some(rel) = loc.strip_prefix(&prefix_str)
            && !rel.is_empty()
        {
            names.push(rel.to_string());
        }
    }
    Ok(names)
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;
    use object_store::memory::InMemory;

    fn tar_with(files: &[(&str, &[u8])]) -> Vec<u8> {
        let mut b = tar::Builder::new(Vec::new());
        for (path, data) in files {
            let mut h = tar::Header::new_gnu();
            h.set_path(path).unwrap();
            h.set_size(data.len() as u64);
            h.set_mode(0o644);
            h.set_entry_type(tar::EntryType::Regular);
            h.set_cksum();
            b.append(&h, *data).unwrap();
        }
        b.into_inner().unwrap()
    }

    async fn count_objects(store: &Arc<dyn ObjectStore>, prefix: &str) -> usize {
        let p = ObjectPath::from(prefix.to_string());
        store
            .list(Some(&p))
            .filter_map(|r| async move { r.ok() })
            .count()
            .await
    }

    #[tokio::test]
    async fn ensure_layer_stored_is_idempotent() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db = "db";
        let digest = "sha256:1111111111111111111111111111111111111111111111111111111111111111";
        let tar = tar_with(&[("a.txt", b"hello"), ("b.txt", b"world")]);

        let r1 = ensure_layer_stored(&store, db, digest, std::io::Cursor::new(tar.clone()), crate::block::content_store::test_cond_delete(&store))
            .await
            .unwrap();
        assert!(!r1.already_present);
        assert!(r1.stored_bytes > 0);
        let n1 = count_objects(&store, &layer_base_path(db, &r1.id)).await;
        assert!(n1 >= 2, "expected manifest + ≥1 pack, got {n1}");

        // Re-store the same digest → idempotent skip, no new objects.
        let r2 = ensure_layer_stored(&store, db, digest, std::io::Cursor::new(tar), crate::block::content_store::test_cond_delete(&store))
            .await
            .unwrap();
        assert!(r2.already_present);
        assert_eq!(r2.stored_bytes, 0);
        let n2 = count_objects(&store, &layer_base_path(db, &r2.id)).await;
        assert_eq!(n1, n2, "no new objects on idempotent re-store");
    }

    /// The bytes a layer converts to are pinned to [`LAYER_CONVERSION`]: a converter change that keeps the version would leave
    /// layers stored by the old one in use. Changed bytes: raise the version, then record the new hash.
    #[test]
    fn the_layer_conversion_is_the_one_its_version_names() {
        let long = "n".repeat(120);
        let mut b = tar::Builder::new(Vec::new());
        let entries = [
            (tar::EntryType::Directory, "d/", ""),
            (tar::EntryType::Regular, "d/f", "content"),
            (tar::EntryType::Regular, long.as_str(), "long"),
            (tar::EntryType::Symlink, "s", "d/f"),
            (tar::EntryType::Link, "h", "d/f"),
            (tar::EntryType::Regular, ".wh.gone", ""),
            (tar::EntryType::Regular, "o/.wh..wh..opq", ""),
        ];
        for (kind, path, arg) in entries {
            let data: &[u8] = if kind == tar::EntryType::Regular { arg.as_bytes() } else { b"" };
            let mut h = tar::Header::new_gnu();
            h.set_entry_type(kind);
            h.set_size(data.len() as u64);
            h.set_mode(0o644);
            if matches!(kind, tar::EntryType::Link | tar::EntryType::Symlink) {
                h.set_link_name_literal(arg).unwrap();
            }
            b.append_data(&mut h, path, data).unwrap();
        }
        let tar = std::io::Cursor::new(b.into_inner().unwrap());
        let image = convert_layer_to_ext4(tar, std::io::Cursor::new(Vec::new()), &layer_options("pinned", 64 * 1024 * 1024)).unwrap();
        assert_eq!(
            (LAYER_CONVERSION, blake3::hash(&image.into_inner()).to_hex().to_string()),
            (3, "48d8a5878d545ba7c59489099198df096279271f5df1c442dd750370c4e6c00f".to_string()),
        );
    }

    /// A layer an older converter stored (at the digest alone, names over 100 bytes truncated) is not reused: it is converted again.
    #[tokio::test]
    async fn a_layer_an_older_conversion_stored_is_converted_again() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let digest = "sha256:3333333333333333333333333333333333333333333333333333333333333333";
        let old = ObjectPath::from(format!("{}/manifests/{LAYER_MANIFEST_NAME}", layer_base_path("db", digest)));
        store.put(&old, PutPayload::from_static(b"truncated names")).await.unwrap();
        let tar = tar_with(&[("a", b"x")]);
        let r = ensure_layer_stored(&store, "db", digest, std::io::Cursor::new(tar), crate::block::content_store::test_cond_delete(&store))
            .await
            .unwrap();
        assert!(!r.already_present, "the old conversion's layer was reused");
    }

    #[tokio::test]
    async fn identical_layers_share_storage() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db = "db";
        // Same content → same digest → same base path → stored once.
        let digest = "sha256:2222222222222222222222222222222222222222222222222222222222222222";
        let tar = tar_with(&[("bin/sh", &[7u8; 200_000])]);

        ensure_layer_stored(&store, db, digest, std::io::Cursor::new(tar.clone()), crate::block::content_store::test_cond_delete(&store))
            .await
            .unwrap();
        let after_first = count_objects(&store, &format!("{db}/layers/")).await;

        // A second image references the same layer digest: skipped, no growth.
        let r = ensure_layer_stored(&store, db, digest, std::io::Cursor::new(tar), crate::block::content_store::test_cond_delete(&store))
            .await
            .unwrap();
        assert!(r.already_present);
        let after_second = count_objects(&store, &format!("{db}/layers/")).await;
        assert_eq!(after_first, after_second, "shared layer stored exactly once");
    }

    #[tokio::test]
    async fn image_descriptor_roundtrip() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db = "db";
        let d = ImageDescriptor {
            image_ref: "img:latest".into(),
            config_digest: "sha256:cfg".into(),
            layers: vec!["sha256:a".into(), "sha256:b".into()],
            layer_sizes: vec![10, 20],
        };
        put_image_descriptor(&store, db, "img", &d).await.unwrap();
        let got = get_image_descriptor(&store, db, "img")
            .await
            .unwrap()
            .expect("descriptor present");
        assert_eq!(got, d);
        assert_eq!(list_image_descriptors(&store, db).await.unwrap(), vec!["img".to_string()]);
        assert!(get_image_descriptor(&store, db, "missing").await.unwrap().is_none());
    }

    /// A bless of the same name that lands between this one's read and its PUT is not replaced unread: the PUT fails and the winner stays.
    #[tokio::test]
    async fn a_racing_bless_of_one_name_is_not_overwritten() {
        use crate::failloud::test_store::DeleteFailing;
        let fail = Arc::new(DeleteFailing::new("none"));
        let store: Arc<dyn ObjectStore> = Arc::clone(&fail) as Arc<dyn ObjectStore>;
        let d = ImageDescriptor { image_ref: "ours".into(), config_digest: "sha256:c".into(), layers: vec![], layer_sizes: vec![] };
        let key = ObjectPath::from(image_key("db", "img"));
        *fail.racer.lock().unwrap() = Some((key.clone(), b"{\"theirs\":1}"));
        let r = put_image_descriptor(&store, "db", "img", &d).await;
        assert!(r.is_err(), "the racing write won: ours must fail loud, not replace it");
        let bytes = store.get(&key).await.unwrap().bytes().await.unwrap();
        assert_eq!(&bytes[..], b"{\"theirs\":1}", "the winner's descriptor is untouched");
        // A rerun reads the winner's version and replaces it.
        put_image_descriptor(&store, "db", "img", &d).await.unwrap();
        assert_eq!(get_image_descriptor(&store, "db", "img").await.unwrap().unwrap(), d);
    }

    /// A claim stands, so the marker must go; one that cannot be removed fails the hold (counted) and `release_layers` counts one it could not remove.
    #[tokio::test]
    async fn a_layer_marker_that_cannot_be_removed_is_counted_and_fails_the_hold() {
        use crate::failloud::{Leak, count, test_store::DeleteFailing};
        let fail = Arc::new(DeleteFailing::new("layer-pending"));
        let store: Arc<dyn ObjectStore> = Arc::clone(&fail) as Arc<dyn ObjectStore>;
        let digest = "sha256:deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef";
        store.put(&ObjectPath::from(layer_claim_key("db", &layer_id(digest), 9)), PutPayload::from_static(b"")).await.unwrap();
        let before = count(Leak::OciMarker);
        let owner = crate::oci::blob_pool::fresh_owner();
        let r = hold_layer_for_publish(&store, "db", digest, "img", owner).await;
        assert!(r.is_err());
        let after_hold = count(Leak::OciMarker);
        assert!(after_hold > before, "a stranded marker under a claim is counted");
        // The claim goes (a delete of the claim is not under `layer-pending`), the hold now proceeds over the stranded marker, and its release cannot remove it.
        store.delete(&ObjectPath::from(layer_claim_key("db", &layer_id(digest), 9))).await.unwrap();
        let release = hold_layer_for_publish(&store, "db", digest, "img", owner).await.unwrap();
        release_layers(&store, "db", &[(digest.to_string(), release)], "img").await;
        assert!(count(Leak::OciMarker) > after_hold, "a release that cannot remove a marker is counted");
    }

    /// A bless that fails after holding a layer still removes the marker: it must not pin the layer.
    #[tokio::test]
    async fn test_a_failed_bless_releases_its_layer_markers() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let digest = "sha256:aa";
        let owner = crate::oci::blob_pool::fresh_owner();
        let release = hold_layer_for_publish(&store, "db", digest, "img", owner).await.unwrap();
        let marker = ObjectPath::from(layer_marker_key("db", &layer_id(digest), "img", owner));
        store.head(&marker).await.expect("marker stands while the bless runs");
        let r: Result<()> = settle_layers(&store, "db", &[(digest.to_string(), release)], "img", Err(anyhow::anyhow!("pull failed"))).await;
        assert!(r.is_err(), "the failure passes through");
        assert!(matches!(store.head(&marker).await, Err(object_store::Error::NotFound { .. })), "a failed bless left its marker standing");
    }

    /// Two blesses of one image name hold one layer; one fails and settles; the survivor's marker still stands, so the collector keeps the layer
    /// its descriptor is about to name. red under `mut_oci_marker_by_name_today` (main's key `{image}.mk`: the failed bless removes the survivor's marker).
    #[tokio::test]
    async fn test_a_failed_bless_does_not_release_another_blesss_marker_of_the_same_name() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let digest = "sha256:bb";
        let (a, b) = (crate::oci::blob_pool::fresh_owner(), crate::oci::blob_pool::fresh_owner());
        let ra = hold_layer_for_publish(&store, "db", digest, "img", a).await.unwrap();
        let rb = hold_layer_for_publish(&store, "db", digest, "img", b).await.unwrap();
        let r: Result<()> = settle_layers(&store, "db", &[(digest.to_string(), ra)], "img", Err(anyhow::anyhow!("a failed"))).await;
        assert!(r.is_err());
        store.head(&ObjectPath::from(layer_marker_key("db", &layer_id(digest), "img", b))).await.expect("the surviving bless's marker stands: the collector keeps its layer");
        let prefix = ObjectPath::from(format!("db/layer-pending/{}", digest_hex(&layer_id(digest))));
        assert!(futures::StreamExt::next(&mut store.list(Some(&prefix))).await.is_some(), "a marker under the layer blocks the collector's delete");
        settle_layers(&store, "db", &[(digest.to_string(), rb)], "img", Ok(())).await.unwrap();
        assert!(futures::StreamExt::next(&mut store.list(Some(&prefix))).await.is_none(), "both released: nothing pins the layer");
    }
}
