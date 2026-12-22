//! What a key is, from the layout alone. Every key has a kind; one the layout does not know is [`Kind::Unknown`], never skipped.

use glidefs_kernels::key_grammar::{Fam, parse_d, parse_p};

/// A snapshot's identity within a pool.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Snap {
    pub pool: String,
    pub vol: String,
    pub inc: u128,
    pub seq: u64,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Kind {
    /// Bookkeeping that stands as long as the database does (leases, the metadata store's own objects).
    Infra,
    /// An object something may need: reported [`Unreachable`](super::Severity::Unreachable) under this family when nothing does.
    Data(&'static str),
    /// A snapshot object.
    Snapshot(Snap),
    /// `{snapshot}.tomb`.
    Tomb(Snap),
    /// The tomb of a whole incarnation (`seq` is 0).
    IncTomb(Snap),
    /// An owner marker: bookkeeping of the volume's incarnation (`seq` is 0).
    Owner(Snap),
    /// `manifests/{name}`: a base, a tag, or a base's sidecar.
    Manifest { pool: String, name: String },
    /// `ix/{vol}/{inc}/{seq}`; the entry says the pool.
    Index,
    /// `index/images/{name}.json`.
    ImageEntry,
    /// `images/{name}`: a layered image.
    Descriptor { name: String },
    /// `exports/{pool}/oci/manifests/{rest}`.
    OciManifest { pool: String, rest: String },
    Unknown,
}

/// The suffixes of a base's sidecars (`ARCHITECTURE.md`, "S3 Object Layout").
const SIDECARS: [&str; 4] = [".boot-set", ".boot-set.meta", ".runspec", ".hot-set"];

/// The base a `manifests/` name is a sidecar of.
pub fn sidecar_of(name: &str) -> Option<&str> {
    SIDECARS.iter().find_map(|s| name.strip_suffix(s))
}

/// `rel` is the key below the database prefix.
pub fn kind(rel: &str) -> Kind {
    let (first, rest) = rel.split_once('/').unwrap_or((rel, ""));
    match first {
        "exports" => match rest.split_once('/') {
            Some((pool, key)) => in_pool(pool, key),
            None => Kind::Unknown,
        },
        "ix" if matches!(parse_d(rel.as_bytes()).fam, Fam::Ix) => Kind::Index,
        "index" if matches!(parse_d(rel.as_bytes()).fam, Fam::Image) => Kind::ImageEntry,
        "images" if !rest.is_empty() => Kind::Descriptor { name: rest.to_string() },
        "layers" => match rest.split_once('/') {
            Some((_, "manifests/layer")) => Kind::Data("layer"),
            Some((_, key)) if key.starts_with("chunks/") => chunk_kind(key),
            _ => Kind::Unknown,
        },
        "layer-pending" | "layer-claims" => Kind::Data("layer-marker"),
        "bless-lease" | "metastore" | "gc.layers.lease" | "gc.state" => Kind::Infra,
        _ if first.starts_with(".glidefs_compatibility_test_") => Kind::Data("probe"),
        _ => Kind::Unknown,
    }
}

fn chunk_kind(key: &str) -> Kind {
    let file = key.rsplit('/').next().unwrap_or(key);
    Kind::Data(match file.split_once(".pack") {
        Some((_, "")) => "chunk-pack",
        Some((_, r)) if r.ends_with(".mk") => "pack-marker",
        Some((_, r)) if r.starts_with(".claim.") => "pack-claim",
        _ => return Kind::Unknown,
    })
}

fn in_pool(pool: &str, key: &str) -> Kind {
    if let Some(oci) = key.strip_prefix("oci/") {
        return match oci.split_once('/') {
            Some(("manifests", rest)) => Kind::OciManifest { pool: pool.to_string(), rest: rest.to_string() },
            Some(("blobs", _)) => Kind::Data("oci-blob"),
            Some(("pending" | "claims", _)) => Kind::Data("oci-marker"),
            _ => Kind::Unknown,
        };
    }
    if key == "gc.oci.lease" {
        return Kind::Infra;
    }
    let p = parse_p(key.as_bytes());
    let text = |b: &[u8]| String::from_utf8_lossy(b).into_owned();
    let snap = || Snap { pool: pool.to_string(), vol: text(p.vol_of(key.as_bytes())), inc: p.inc, seq: p.seq };
    match p.fam {
        Fam::Spill => Kind::Data("spill"),
        Fam::Pack => Kind::Data("pack"),
        Fam::Snap => Kind::Snapshot(snap()),
        Fam::Tomb => Kind::Tomb(snap()),
        Fam::IncTomb => Kind::IncTomb(snap()),
        Fam::Owner | Fam::OwnerClosed => Kind::Owner(Snap { seq: 0, ..snap() }),
        Fam::Manifest => Kind::Manifest { pool: pool.to_string(), name: text(p.x_of(key.as_bytes())) },
        Fam::Chunk => chunk_kind(key),
        Fam::GcPass => Kind::Data("gc-pass"),
        Fam::GcLease | Fam::StorePair => Kind::Infra,
        Fam::Head | Fam::Ix | Fam::Image | Fam::Foreign => Kind::Unknown,
    }
}
