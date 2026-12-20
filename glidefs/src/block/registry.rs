//! Logical → physical resolution: GlideFS owns the volume / image / snapshot
//! name → location mapping, so callers address everything by stable logical
//! names and never supply an `s3_prefix` or `manifest_name`.
//!
//! These durable, name-keyed index objects
//! live under `{db_path}/index/` (a sibling of `{db_path}/exports/`, where
//! the volume's head, which holds its definition, already lives), and are read on every
//! resolve so any node can locate a volume/image/snapshot from its name alone.

use serde::{Deserialize, Serialize};

/// A logical source reference for creating or forking a volume. Parsed from the
/// `from` field of a create request. Its canonical string form is persisted as
/// the resulting volume's lineage (`ExportConfig::source`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FromRef {
    /// Fresh blank volume — no backing manifest.
    Blank,
    /// Fork from a blessed image by logical name.
    Image(String),
    /// Fork from another volume's current committed state.
    Volume(String),
    /// Fork from a specific snapshot by its stable id.
    Snapshot(String),
}

/// Error parsing a `from` ref.
#[derive(Debug, thiserror::Error)]
pub enum FromRefError {
    #[error(
        "invalid `from` ref '{0}': expected 'image:<name>', 'volume:<name>', or 'snapshot:<id>'"
    )]
    Invalid(String),
    #[error("`from` ref '{0}' has an empty target name")]
    EmptyTarget(String),
}

impl FromRef {
    /// Parse a `from` field. `None` or empty/whitespace → [`FromRef::Blank`].
    pub fn parse(s: Option<&str>) -> Result<FromRef, FromRefError> {
        let Some(s) = s.map(str::trim).filter(|s| !s.is_empty()) else {
            return Ok(FromRef::Blank);
        };
        let (kind, target) = s
            .split_once(':')
            .ok_or_else(|| FromRefError::Invalid(s.to_string()))?;
        if target.is_empty() {
            return Err(FromRefError::EmptyTarget(s.to_string()));
        }
        match kind {
            "image" => Ok(FromRef::Image(target.to_string())),
            "volume" => Ok(FromRef::Volume(target.to_string())),
            "snapshot" => Ok(FromRef::Snapshot(target.to_string())),
            _ => Err(FromRefError::Invalid(s.to_string())),
        }
    }

    /// Canonical string form, persisted as a volume's lineage. `Blank` → `None`.
    pub fn as_source(&self) -> Option<String> {
        match self {
            FromRef::Blank => None,
            FromRef::Image(n) => Some(format!("image:{n}")),
            FromRef::Volume(n) => Some(format!("volume:{n}")),
            FromRef::Snapshot(id) => Some(format!("snapshot:{id}")),
        }
    }

    /// The target name/id this ref points at (`None` for `Blank`).
    pub fn target(&self) -> Option<&str> {
        match self {
            FromRef::Blank => None,
            FromRef::Image(n) | FromRef::Volume(n) | FromRef::Snapshot(n) => Some(n),
        }
    }
}

/// Physical coordinates a [`FromRef`] resolves to, fed into the existing fork
/// machinery (`create_export`'s `s3_prefix` / `manifest_name` /
/// `snapshot_sequence`).
#[derive(Debug, Clone)]
pub struct ResolvedSource {
    /// Pool (`s3_prefix`) the new volume must live in so CoW pack sharing works.
    /// `None` for a blank volume (it gets its own pool = its name).
    pub pool: Option<String>,
    /// Manifest name within the pool to fork from. `None` for a blank volume.
    pub manifest_name: Option<String>,
    /// `(inc, sequence)` of the snapshot, when forking from one.
    pub snapshot_sequence: Option<(u128, u64)>,
    /// The base's manifest, read with its index entry (`image:` only): the fork reads nothing else of the base.
    pub base: Option<crate::block::content_store::StoreObject<std::sync::Arc<crate::block::volume_manifest::VolumeManifest>>>,
}

impl ResolvedSource {
    /// A blank volume: its own pool, no backing manifest.
    pub fn blank() -> Self {
        ResolvedSource {
            pool: None,
            manifest_name: None,
            snapshot_sequence: None,
            base: None,
        }
    }
}

/// Durable image-index entry: where a blessed image's manifest physically lives.
/// Written when an image is blessed/promoted; read when a volume forks from
/// `image:<name>`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImageEntry {
    /// Logical image name.
    pub name: String,
    /// Pool holding the image's packs + manifest.
    pub pool: String,
    /// Manifest name within the pool (e.g. `"bases/<name>"`).
    pub manifest: String,
    /// What the entry is (CT 3.12): stored, never inferred by a reader. An entry whose kind disagrees with its manifest is refused
    /// ([`ImageEntry::check`]).
    pub kind: ImageKind,
    /// A Base entry carries its base's manifest (T1.9, L11): a create reads the entry and the boot-set and never `manifests/bases/`. The bytes are the
    /// manifest's own, without the trailer. A Tag entry carries none.
    #[serde(default, with = "inline_serde", skip_serializing_if = "Option::is_none")]
    pub base_manifest: Option<Vec<u8>>,
}

/// The inline manifest in an entry's JSON: standard base64.
mod inline_serde {
    use base64::Engine as _;
    pub fn serialize<S: serde::Serializer>(v: &Option<Vec<u8>>, s: S) -> Result<S::Ok, S::Error> {
        match v {
            Some(b) => s.serialize_str(&base64::engine::general_purpose::STANDARD.encode(b)),
            None => s.serialize_none(),
        }
    }
    pub fn deserialize<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<Vec<u8>>, D::Error> {
        let t = <Option<String> as serde::Deserialize>::deserialize(d)?;
        t.map(|t| base64::engine::general_purpose::STANDARD.decode(t).map_err(serde::de::Error::custom)).transpose()
    }
}

/// The kind of an image-index entry: a blessed or promoted base (`manifests/bases/...`, immortal) or a tag (a pointer a retag moves).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ImageKind {
    Base,
    Tag,
}

impl ImageKind {
    /// The kind a manifest name has: bases live under `bases/`.
    pub fn of_manifest(manifest: &str) -> Self {
        if manifest.starts_with("bases/") { Self::Base } else { Self::Tag }
    }
}

impl ImageEntry {
    /// A new entry: its kind is the manifest's.
    pub fn new(name: &str, pool: &str, manifest: &str) -> Self {
        Self { name: name.to_string(), pool: pool.to_string(), manifest: manifest.to_string(), kind: ImageKind::of_manifest(manifest), base_manifest: None }
    }

    /// A Base entry: it carries the base's manifest bytes (no trailer).
    pub fn with_base(name: &str, pool: &str, manifest: &str, manifest_bytes: Vec<u8>) -> Self {
        Self { base_manifest: Some(manifest_bytes), ..Self::new(name, pool, manifest) }
    }

    /// Refuse (loud) an entry whose stored kind is not the kind its manifest has: neither a read nor a write acts on it.
    pub fn check(&self) -> Result<(), String> {
        let want = ImageKind::of_manifest(&self.manifest);
        if self.kind != want && !cfg!(feature = "mut_image_kind_unchecked") {
            return Err(format!("image index entry '{}' is kind {:?} but its manifest '{}' is a {:?}", self.name, self.kind, self.manifest, want));
        }
        // A base's manifest is inside its entry (clean break: an entry from before it is refused, loud; the release wipe re-blesses the bases).
        if (self.kind == ImageKind::Base) != self.base_manifest.is_some() && !cfg!(feature = "mut_image_kind_unchecked") {
            return Err(format!("image index entry '{}' is kind {:?} {} an inline manifest", self.name, self.kind, if self.base_manifest.is_some() { "but carries" } else { "and has no" }));
        }
        Ok(())
    }
}

/// Durable snapshot-index entry: resolves a stable snapshot id to its physical
/// `(pool, owning volume, sequence)` and parent lineage. Written by
/// `snapshot_export`; read when a volume forks from `snapshot:<id>`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapshotEntry {
    /// Stable snapshot id (`"{volume}@{sequence}"`).
    pub id: String,
    /// Pool holding the snapshot manifest + the volume's packs.
    pub pool: String,
    /// Volume the snapshot was taken from (`snapshot_s3_key` uses this name).
    pub volume: String,
    /// The incarnation of the volume that cut it (32 lowercase hex): the snapshot's keys carry it (T3.2).
    #[serde(with = "inc_hex_serde")]
    pub inc: u128,
    /// Monotonic sequence assigned by `snapshot_export`.
    pub sequence: u64,
    /// Optional human label supplied at snapshot time.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub label: Option<String>,
    /// Lineage: the source the owning volume was forked from, if any.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub parent: Option<String>,
}

mod inc_hex_serde {
    pub fn serialize<S: serde::Serializer>(inc: &u128, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&format!("{inc:032x}"))
    }
    pub fn deserialize<'de, D: serde::Deserializer<'de>>(d: D) -> Result<u128, D::Error> {
        let t = <String as serde::Deserialize>::deserialize(d)?;
        if t.len() != 32 || !t.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)) {
            return Err(serde::de::Error::custom("inc is 32 lowercase hex digits"));
        }
        u128::from_str_radix(&t, 16).map_err(serde::de::Error::custom)
    }
}

/// Stable snapshot id from `(volume, inc, sequence)`: `{volume}@{inc:032x}@{sequence}`. Unique by construction (a sequence is never reused
/// within an incarnation, and a re-created name has a new one).
pub fn snapshot_id(volume: &str, inc: u128, sequence: u64) -> String {
    format!("{volume}@{inc:032x}@{sequence}")
}

/// `(volume, inc, sequence)` of a snapshot id; `None` for any other text.
pub fn parse_snapshot_id(id: &str) -> Option<(&str, u128, u64)> {
    let (rest, seq) = id.rsplit_once('@')?;
    let (vol, inc) = rest.rsplit_once('@')?;
    if vol.is_empty() || inc.len() != 32 || !inc.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)) {
        return None;
    }
    Some((vol, u128::from_str_radix(inc, 16).ok()?, seq.parse().ok()?))
}

/// S3 path for an image-index entry, derived from `db_path` + name alone.
pub fn image_index_path(db_path: &str, name: &str) -> object_store::path::Path {
    object_store::path::Path::from(format!("{db_path}/index/images/{name}.json"))
}

/// S3 path for a snapshot-index entry, derived from `db_path` + id alone: `D/ix/{vol}/{inc}/{seq}` (key_grammar's `Ix`). `None` for an id that is
/// not `{volume}@{inc}@{sequence}`.
pub fn snapshot_index_path(db_path: &str, id: &str) -> Option<object_store::path::Path> {
    use glidefs_kernels::key_grammar::{Fam, KeyArgs, build};
    let (vol, inc, seq) = parse_snapshot_id(id)?;
    if vol.is_empty() || inc == 0 || seq == 0 || vol.contains('/') {
        return None;
    }
    let key = build(b"", db_path.as_bytes(), &KeyArgs { fam: Fam::Ix, h: 0, vol: vol.as_bytes(), inc, tok: 0, seq, cid: 0, x: b"" });
    Some(object_store::path::Path::from(String::from_utf8(key).ok()?))
}

/// The prefix of one incarnation's index entries: `D/ix/{vol}/{inc}/`.
pub fn snapshot_index_prefix(db_path: &str, vol: &str, inc: u128) -> object_store::path::Path {
    let p = snapshot_index_path(db_path, &snapshot_id(vol, inc, 1)).expect("a valid volume and incarnation");
    let s = p.to_string();
    object_store::path::Path::from(s[..s.rfind('/').expect("an ix key has a directory")].to_string())
}

/// Why [`index_image_entry`] wrote nothing.
#[derive(Debug, thiserror::Error)]
pub enum IndexError {
    /// `promote_plan::index_plan` refused: the name holds an entry of another kind or another base (a base entry is never replaced).
    #[error("image index entry '{0}' is held by another image: bless under a new name")]
    Refused(String),
    #[error(transparent)]
    Store(#[from] crate::block::content_store::ContentStoreError),
    #[error("image index entry: {0}")]
    Codec(#[from] serde_json::Error),
}

/// Register an image-index entry through `promote_plan::index_plan`, the one rule for every writer of `index/images/` (the daemon's promote and
/// tag, and the `glidefs bless` CLI): the entry never changes kind, a base entry is never replaced (bless into another pool or manifest is
/// refused), the same entry is already there, and only a tag's entry is replaced by a tag.
pub async fn index_image_entry(
    object_store: &std::sync::Arc<dyn object_store::ObjectStore>,
    db_path: &str,
    entry: &ImageEntry,
) -> Result<(), IndexError> {
    use crate::block::content_store::{get_json_object, put_json_create, put_json_guarded};
    use glidefs_kernels::promote_plan::{IxPlan, Kind, index_plan};
    entry.check().map_err(|e| IndexError::Store(object_store::Error::Generic { store: "image-index", source: e.into() }.into()))?;
    let path = image_index_path(db_path, &entry.name);
    // The existing entry's kind is the one it stores (CT 3.12), not one read off its manifest name.
    let kind_of = |k: ImageKind| match k {
        ImageKind::Base => Kind::Base,
        ImageKind::Tag => Kind::Tag,
    };
    let existing = get_json_object::<ImageEntry>(object_store.as_ref(), &path).await?;
    let (ek, same) = match existing.as_ref().map(|o| o.get()) {
        None => (None, false),
        Some(e) => (Some(kind_of(e.kind)), e.pool == entry.pool && e.manifest == entry.manifest),
    };
    match index_plan(kind_of(entry.kind), same, ek) {
        IxPlan::Same => Ok(()),
        IxPlan::Refuse if cfg!(feature = "mut_cli_bless_repoints") => Ok(put_json_guarded(object_store.as_ref(), &path, serde_json::to_vec(entry)?).await?),
        IxPlan::Refuse => Err(IndexError::Refused(entry.name.clone())),
        IxPlan::Create => Ok(put_json_create(object_store.as_ref(), &path, serde_json::to_vec(entry)?).await?),
        IxPlan::Replace => Ok(put_json_guarded(object_store.as_ref(), &path, serde_json::to_vec(entry)?).await?),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(pool: &str, manifest: &str) -> ImageEntry {
        ImageEntry::with_base("ubuntu", pool, manifest, vec![1, 2, 3])
    }

    /// T1.1: the bless CLI registers through `index_plan`: a bless of a name into another pool, or another manifest, is refused and the entry still
    /// names the first. The same entry again is already there. Red under `mut_cli_bless_repoints`.
    #[tokio::test]
    async fn a_bless_into_another_pool_is_refused() {
        let store: std::sync::Arc<dyn object_store::ObjectStore> = std::sync::Arc::new(object_store::memory::InMemory::new());
        index_image_entry(&store, "db", &entry("poolA", "bases/ubuntu")).await.unwrap();
        index_image_entry(&store, "db", &entry("poolA", "bases/ubuntu")).await.expect("the same entry is already there");
        let refused = index_image_entry(&store, "db", &entry("poolB", "bases/ubuntu")).await;
        assert!(matches!(refused, Err(IndexError::Refused(_))), "{refused:?}");
        let held = crate::block::content_store::get_json_object::<ImageEntry>(store.as_ref(), &image_index_path("db", "ubuntu")).await.unwrap().unwrap();
        assert_eq!(held.get().pool, "poolA", "image:ubuntu was repointed");
        // Liveness partner of the refusal: a bless under a new name is registered.
        let other = ImageEntry::with_base("debian", "poolB", "bases/debian", vec![4]);
        index_image_entry(&store, "db", &other).await.expect("a free name is created");
    }

    /// CT 3.12 refusal: an entry whose kind is not its manifest's is refused. Red under `mut_image_kind_unchecked`.
    #[test]
    fn an_image_entry_of_the_wrong_kind_is_refused() {
        let mut e = ImageEntry::with_base("ubuntu", "pool", "bases/ubuntu", vec![1]);
        e.kind = ImageKind::Tag;
        assert!(e.check().is_err(), "a Tag entry naming a bases/ manifest is refused");
        let mut t = ImageEntry::new("vol", "pool", "vol");
        t.kind = ImageKind::Base;
        assert!(t.check().is_err(), "a Base entry naming a tag manifest is refused");
    }

    /// T1.9: a Base entry without its inline manifest is refused (an entry from before the manifest moved in), and a Tag entry that carries one is too.
    /// unswept (no registered leg yet) `mut_image_kind_unchecked`.
    #[test]
    fn a_base_entry_without_its_manifest_is_refused() {
        assert!(ImageEntry::new("ubuntu", "pool", "bases/ubuntu").check().is_err(), "a Base entry with no inline manifest is refused");
        let mut t = ImageEntry::new("vol", "pool", "vol");
        t.base_manifest = Some(vec![1]);
        assert!(t.check().is_err(), "a Tag entry carrying a manifest is refused");
    }

    /// Liveness partner of the refusal: an entry made by `new` is never refused, for either kind, and its kind survives the stored JSON.
    #[test]
    fn a_well_formed_image_entry_of_either_kind_is_accepted_and_round_trips() {
        for m in ["bases/ubuntu", "ubuntu", "snap/a@3"] {
            let e = if m.starts_with("bases/") { ImageEntry::with_base("n", "pool", m, vec![9, 8, 7]) } else { ImageEntry::new("n", "pool", m) };
            e.check().expect("a well-formed entry passes");
            let back: ImageEntry = serde_json::from_slice(&serde_json::to_vec(&e).unwrap()).unwrap();
            assert_eq!(back.kind, ImageKind::of_manifest(m));
            assert_eq!(back.base_manifest, e.base_manifest, "the inline manifest survives the stored JSON");
            assert!(serde_json::to_string(&e).unwrap().contains(if m.starts_with("bases/") { "\"base\"" } else { "\"tag\"" }));
        }
        assert!(serde_json::from_str::<ImageEntry>(r#"{"name":"n","pool":"p","manifest":"bases/n"}"#).is_err(), "an entry with no kind field is not read");
    }

    #[test]
    fn parse_blank() {
        assert_eq!(FromRef::parse(None).unwrap(), FromRef::Blank);
        assert_eq!(FromRef::parse(Some("")).unwrap(), FromRef::Blank);
        assert_eq!(FromRef::parse(Some("   ")).unwrap(), FromRef::Blank);
    }

    #[test]
    fn parse_kinds() {
        assert_eq!(
            FromRef::parse(Some("image:ubuntu")).unwrap(),
            FromRef::Image("ubuntu".into())
        );
        assert_eq!(
            FromRef::parse(Some("volume:inst1/vol0")).unwrap(),
            FromRef::Volume("inst1/vol0".into())
        );
        assert_eq!(
            FromRef::parse(Some("snapshot:vol0@7")).unwrap(),
            FromRef::Snapshot("vol0@7".into())
        );
    }

    #[test]
    fn parse_rejects_unknown_and_empty_target() {
        assert!(FromRef::parse(Some("bogus:x")).is_err());
        assert!(FromRef::parse(Some("noscheme")).is_err());
        assert!(FromRef::parse(Some("image:")).is_err());
    }

    #[test]
    fn roundtrip_as_source() {
        for s in ["image:ubuntu", "volume:v1", "snapshot:v1@3"] {
            let r = FromRef::parse(Some(s)).unwrap();
            assert_eq!(r.as_source().as_deref(), Some(s));
        }
        assert_eq!(FromRef::Blank.as_source(), None);
    }

    #[test]
    fn snapshot_id_format() {
        assert_eq!(snapshot_id("vol0", 0x7e57u128, 7), format!("vol0@{:032x}@7", 0x7e57u128));
    }
}
