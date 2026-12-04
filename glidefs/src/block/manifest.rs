//! Manifest utility functions.
//!
//! The legacy binary Manifest format (v2) has been replaced by VolumeManifest.
//! This module retains the S3 key helpers.

/// Whether a key under `manifests/` (relative to it) is a sidecar of a base, not a manifest: the boot-set block list, its metadata, the run
/// spec and the legacy hot-set. Sidecars are hints and provenance, never read as manifests, and every lister of manifests (the collector, the
/// manifest listing) skips them through this one function.
pub fn is_manifest_sidecar(relative: &str) -> bool {
    [".hot-set", ".boot-set", ".boot-set.meta", ".runspec"].iter().any(|suffix| relative.ends_with(suffix))
}

/// Generate S3 key for a manifest: "manifests/{name}"
pub fn manifest_s3_key(name: &str) -> String {
    format!("manifests/{name}")
}

/// Generate S3 key for a versioned snapshot: "snapshots/{name}/{sequence:020}"
///
/// Zero-padded to 20 digits so S3 LIST returns lexicographic = numeric order.
pub fn snapshot_s3_key(name: &str, sequence: u64) -> String {
    format!("snapshots/{name}/{sequence:020}")
}

/// Generate S3 key for a snapshot's owner marker: "snapshot-owners/{name}/{owner}/{sequence:020}"
///
/// A cut that carries an owner tag writes this empty object before its manifest, so the sequence is listed under
/// the tag from the first instant it can exist. Several owners can hold the same sequence (the sequence is the
/// write counter, so two cuts with no write between share it).
pub fn snapshot_owner_s3_key(name: &str, owner: &str, sequence: u64) -> String {
    format!("snapshot-owners/{name}/{owner}/{sequence:020}")
}

/// The fence of an owner tag: once it exists, a cut under that tag that cut nothing is refused (`snapshot_owner::owned_cut_decision`).
/// Its name is not a sequence, so the owner's listing never reads it.
pub fn snapshot_owner_closed_s3_key(name: &str, owner: &str) -> String {
    format!("snapshot-owners/{name}/{owner}/closed")
}

/// Magic for the boot block-list codec (a base's precise boot working set).
const BLOCK_LIST_MAGIC: &[u8; 4] = b"GLHS";

/// Serialize a bounded list of device block indices (the boot working set) for
/// storage as base metadata. Consumed by the device-open precise warm on
/// non-EROFS images, which cannot reorder their layout and so must fetch the
/// exact scattered blocks. See [`deserialize_block_list`].
pub fn serialize_block_list(blocks: &[u64]) -> Vec<u8> {
    let mut data = Vec::with_capacity(8 + blocks.len() * 8);
    data.extend_from_slice(BLOCK_LIST_MAGIC);
    data.extend_from_slice(&(blocks.len() as u32).to_le_bytes());
    for &b in blocks {
        data.extend_from_slice(&b.to_le_bytes());
    }
    data
}

/// Parse a boot block list produced by [`serialize_block_list`]. Rejects a bad
/// magic or a truncated body rather than returning a partial list.
pub fn deserialize_block_list(data: &[u8]) -> anyhow::Result<Vec<u64>> {
    if data.len() < 8 {
        anyhow::bail!("block list too small");
    }
    if &data[..4] != BLOCK_LIST_MAGIC {
        anyhow::bail!("invalid block list magic");
    }
    let count = u32::from_le_bytes([data[4], data[5], data[6], data[7]]) as usize;
    let expected_len = 8 + count * 8;
    if data.len() < expected_len {
        anyhow::bail!("block list truncated: expected {} bytes, got {}", expected_len, data.len());
    }
    let mut blocks = Vec::with_capacity(count);
    for i in 0..count {
        let offset = 8 + i * 8;
        blocks.push(u64::from_le_bytes(data[offset..offset + 8].try_into().unwrap()));
    }
    Ok(blocks)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_manifest_s3_key() {
        assert_eq!(manifest_s3_key("my-vm"), "manifests/my-vm");
    }

    #[test]
    fn block_list_round_trips() {
        let blocks = vec![9u64, 2, 3, 1000, u64::MAX];
        let enc = serialize_block_list(&blocks);
        assert_eq!(deserialize_block_list(&enc).unwrap(), blocks);
    }

    #[test]
    fn block_list_rejects_bad_magic_and_truncation() {
        assert!(deserialize_block_list(b"XXXX\0\0\0\0").is_err());
        let mut enc = serialize_block_list(&[1, 2, 3]);
        enc.truncate(enc.len() - 1);
        assert!(deserialize_block_list(&enc).is_err());
    }

    /// Every sidecar a bless writes is skipped by every lister of manifests, and the collector uses the one filter (NEW-5: its own list missed
    /// `.boot-set.meta` and `.runspec`, parsed them as manifests, and skipped the prefix every run).
    #[test]
    fn every_sidecar_is_skipped_by_every_manifest_lister() {
        for sidecar in ["bases/x.boot-set", "bases/x.boot-set.meta", "bases/x.runspec", "bases/x.hot-set"] {
            assert!(is_manifest_sidecar(sidecar), "{sidecar}");
        }
        assert!(!is_manifest_sidecar("bases/x") && !is_manifest_sidecar("vm1"));
        let gc = include_str!("../cli/gc.rs");
        assert!(gc.contains("!crate::block::manifest::is_manifest_sidecar(r)"), "the collector lists manifests through the shared filter");
        assert!(!gc.contains("r.ends_with(\".boot-set\")"), "no second, shorter filter in the collector");
    }

    /// Every PUT to a key under `manifests/` or the manifest-shaped keys goes through `publish_mode`: in `content_store.rs`, only
    /// `publish_manifest` and `put_json_guarded` (and the test-only `seed_manifest`) call `put_opts`/`put` on a manifest key, and the
    /// sidecars (hints, not manifests) are the only other writers under `manifests/`.
    #[test]
    fn every_manifest_write_goes_through_publish_mode() {
        let src = include_str!("content_store.rs");
        let body = |head: &str| -> String {
            let start = src.find(head).unwrap_or_else(|| panic!("no {head}"));
            let rest = &src[start..];
            rest[..rest.find("\n    }\n").unwrap_or(rest.len())].to_string()
        };
        assert!(body("pub async fn publish_manifest(").contains("publish_mode("));
        assert!(body("pub async fn put_json_guarded(").contains("publish_mode("));
        // No other function builds a manifest key and PUTs it.
        let prod = &src[..src.find("#[cfg(test)]\nmod tests").unwrap()];
        let writers = prod.matches("manifest_s3_key(name)").count();
        let reads_or_head = ["get_manifest(", "head_manifest(", "head_manifest_seen(", "head_manifest_etag(", "delete_manifest(", "publish_manifest(", "seed_manifest("];
        let accounted: usize = reads_or_head.iter().map(|f| usize::from(body(&format!("pub async fn {f}")).contains("manifest_s3_key(name)"))).sum();
        assert_eq!(writers, accounted, "a function builds a manifest key outside the accounted readers and the publish path");
        let seed = body("pub async fn seed_manifest(");
        assert!(src[..src.find("pub async fn seed_manifest(").unwrap()].trim_end().ends_with("#[cfg(any(test, feature = \"test-utils\"))]"), "seed_manifest is test-only: {seed}");
    }
}
