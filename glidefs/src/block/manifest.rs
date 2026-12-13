//! Manifest utility functions.
//!
//! The legacy binary Manifest format (v2) has been replaced by VolumeManifest.
//! This module retains the S3 key helpers.

/// Generate S3 key for a manifest: "manifests/{name}"
pub fn manifest_s3_key(name: &str) -> String {
    use glidefs_kernels::key_grammar::{Fam, KeyArgs};
    super::pack_ref::rel_key(&KeyArgs {
        fam: Fam::Manifest,
        h: 0,
        vol: b"",
        inc: 0,
        tok: 0,
        seq: 0,
        cid: 0,
        x: name.as_bytes(),
    })
}

/// The snapshot's key below the pool (T3.2): `s/{h}/{vol}/{inc}/{seq:020}`, built by `key_grammar` like every key. The incarnation is in the
/// key, so a re-created name's first cut never meets the old incarnation's object (a snapshot PUT is create-only) and a purge deletes none.
///
/// Zero-padded to 20 digits so S3 LIST returns lexicographic = numeric order.
pub fn snapshot_s3_key(name: &str, inc: u128, sequence: u64) -> String {
    use glidefs_kernels::key_grammar::{Fam, KeyArgs};
    super::pack_ref::rel_key(&KeyArgs {
        fam: Fam::Snap,
        h: super::pack_ref::vol_h(name),
        vol: name.as_bytes(),
        inc,
        tok: 0,
        seq: sequence,
        cid: 0,
        x: b"",
    })
}

/// The tomb of a snapshot: `s/{h}/{vol}/{inc}/{seq}.tomb` (`key_grammar::Fam::Tomb`).
pub fn snapshot_tomb_s3_key(name: &str, inc: u128, sequence: u64) -> String {
    use glidefs_kernels::key_grammar::{Fam, KeyArgs};
    super::pack_ref::rel_key(&KeyArgs {
        fam: Fam::Tomb,
        h: super::pack_ref::vol_h(name),
        vol: name.as_bytes(),
        inc,
        tok: 0,
        seq: sequence,
        cid: 0,
        x: b"",
    })
}

/// The prefix every snapshot of one incarnation lists under: `s/{h}/{vol}/{inc}/`.
pub fn snapshot_prefix(name: &str, inc: u128) -> String {
    let k = snapshot_s3_key(name, inc, 1);
    k[..k.rfind('/').expect("a snapshot key has a directory") + 1].to_string()
}

/// A snapshot's owner marker: `so/{h}/{vol}/{inc}/{owner}/{seq:020}`.
///
/// A cut that carries an owner tag writes this empty object before its manifest, so the sequence is listed under
/// the tag from the first instant it can exist. Several owners can hold the same sequence (the sequence is the
/// write counter, so two cuts with no write between share it).
pub fn snapshot_owner_s3_key(name: &str, inc: u128, owner: &str, sequence: u64) -> String {
    use glidefs_kernels::key_grammar::{Fam, KeyArgs};
    super::pack_ref::rel_key(&KeyArgs {
        fam: Fam::Owner,
        h: super::pack_ref::vol_h(name),
        vol: name.as_bytes(),
        inc,
        tok: 0,
        seq: sequence,
        cid: 0,
        x: owner.as_bytes(),
    })
}

/// The prefix of one incarnation's owner markers: `so/{h}/{vol}/{inc}/`.
pub fn snapshot_owners_prefix(name: &str, inc: u128) -> String {
    let k = snapshot_owner_s3_key(name, inc, "o", 1);
    let up = k[..k.rfind('/').expect("an owner key has a directory")].to_string();
    up[..up.rfind('/').expect("an owner key has an owner directory") + 1].to_string()
}

/// The fence of an owner tag: once it exists, a cut under that tag that cut nothing is refused (`snapshot_owner::owned_cut_decision`).
/// Its name is not a sequence, so the owner's listing never reads it.
pub fn snapshot_owner_closed_s3_key(name: &str, inc: u128, owner: &str) -> String {
    use glidefs_kernels::key_grammar::{Fam, KeyArgs};
    super::pack_ref::rel_key(&KeyArgs {
        fam: Fam::OwnerClosed,
        h: super::pack_ref::vol_h(name),
        vol: name.as_bytes(),
        inc,
        tok: 0,
        seq: 0,
        cid: 0,
        x: owner.as_bytes(),
    })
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
        anyhow::bail!(
            "block list truncated: expected {} bytes, got {}",
            expected_len,
            data.len()
        );
    }
    let mut blocks = Vec::with_capacity(count);
    for i in 0..count {
        let offset = 8 + i * 8;
        blocks.push(u64::from_le_bytes(
            data[offset..offset + 8].try_into().unwrap(),
        ));
    }
    Ok(blocks)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_manifest_s3_key() {
        assert_eq!(manifest_s3_key("my-vm"), "manifests/my-vm");
        assert_eq!(
            manifest_s3_key("bases/b1.boot-set"),
            "manifests/bases/b1.boot-set"
        );
    }

    /// A manifest key is the key `key_grammar` parses back to its family and name.
    #[test]
    fn a_manifest_key_parses_back_through_the_grammar() {
        use glidefs_kernels::key_grammar::{Fam, parse};
        let k = format!("db/{}", manifest_s3_key("my-vm"));
        let p = parse(b"db", b"db", k.as_bytes());
        assert!(matches!(p.fam, Fam::Manifest), "{k}");
        assert_eq!(p.x_of(k.as_bytes()), b"my-vm");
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
        let reads_or_head = [
            "get_manifest(",
            "get_base_object(",
            "create_base(",
            "delete_base_if(",
            "head_manifest(",
            "head_manifest_seen(",
            "head_fork_source(",
            "get_bless_slot(",
            "delete_manifest(",
            "publish_manifest(",
            "seed_manifest(",
        ];
        let accounted: usize = reads_or_head
            .iter()
            .map(|f| {
                usize::from(body(&format!("pub async fn {f}")).contains("manifest_s3_key(name)"))
            })
            .sum();
        assert_eq!(
            writers, accounted,
            "a function builds a manifest key outside the accounted readers and the publish path"
        );
        let seed = body("pub async fn seed_manifest(");
        assert!(
            src[..src.find("pub async fn seed_manifest(").unwrap()]
                .trim_end()
                .ends_with("#[cfg(any(test, feature = \"test-utils\"))]"),
            "seed_manifest is test-only: {seed}"
        );
    }
}
