//! From every root to every object it needs. Heads go first (they say which incarnations live), then everything the listing names.

use super::keys::{self, Kind, Snap};
use super::{Depth, Finding, Findings, Severity};
use crate::block::base_trailer;
use crate::block::block_map::{blake3_128, decompress_block};
use crate::block::content_store::fresh_pack_id;
use crate::block::manifest::{snapshot_s3_key, snapshot_tomb_s3_key};
use crate::block::pack::{PACK_HEADER_SIZE, PACK_INDEX_ENTRY_SIZE, PACK_MAGIC, PackId, TRAILER_SIZE, content_pack_id, parse_pack_index};
use crate::block::pack_ref::PackRef;
use crate::block::registry::{ImageEntry, ImageKind, SnapshotEntry, snapshot_id};
use crate::block::volume_manifest::VolumeManifest;
use crate::head::{self, HeadLife};
use crate::metastore::MetaStore;
use crate::oci::layer_store::ImageDescriptor;
use bytes::Bytes;
use futures::StreamExt;
use glidefs_kernels::key_grammar::parse_p;
use glidefs_kernels::attempts::{Site, bound};
use glidefs_kernels::head_kernel::Manifest;
use object_store::{ObjectStore, path::Path as ObjectPath};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// How often a root that keeps changing under a `Missing` is walked again before it is reported unreadable.
const ROOT_TRIES: u32 = 3;

/// Where a root's bytes are read.
#[derive(Clone)]
enum Src {
    Object(String),
    Meta(String),
}

impl Src {
    fn key(&self) -> &str {
        match self {
            Src::Object(k) | Src::Meta(k) => k,
        }
    }
}

enum Root {
    Head { pool: String, vol: String },
    Snapshot,
    Manifest { pool: String },
    Index,
    ImageEntry,
    Descriptor,
    OciManifest { pool: String },
}

/// One thing wrong with an object, before it is pinned to a root.
type Fault = (Severity, String);

/// What walking one root found: the objects it needs, and what is wrong with them.
#[derive(Default)]
struct Walked {
    needs: Vec<String>,
    findings: Vec<Finding>,
}

pub(super) struct Walk<'a> {
    objects: &'a Arc<dyn ObjectStore>,
    meta: &'a Arc<dyn MetaStore>,
    /// The database prefix with its `/`, empty for none.
    db: String,
    depth: Depth,
    /// Every object's key below the prefix.
    keys: BTreeMap<String, Kind>,
    reached: BTreeSet<String>,
    /// `(pool, vol, inc)` of every purged incarnation.
    purged: BTreeSet<(String, String, u128)>,
    /// `(pool, vol, inc)` of every head that is not being purged.
    live: BTreeSet<(String, String, u128)>,
    /// `(pool, vol, inc)` of every head.
    heads: BTreeMap<(String, String, u128), (u128, u64)>,
    /// Each pack is read once.
    packs: BTreeMap<String, Option<Fault>>,
    out: Findings,
}

impl<'a> Walk<'a> {
    pub(super) fn new(objects: &'a Arc<dyn ObjectStore>, meta: &'a Arc<dyn MetaStore>, db_path: &str, depth: Depth) -> Self {
        let db = db_path.trim_matches('/');
        let db = if db.is_empty() { String::new() } else { format!("{db}/") };
        Self { objects, meta, db, depth, keys: BTreeMap::new(), reached: BTreeSet::new(), purged: BTreeSet::new(), live: BTreeSet::new(), heads: BTreeMap::new(), packs: BTreeMap::new(), out: Findings::default() }
    }

    pub(super) async fn run(mut self) -> anyhow::Result<Findings> {
        let prefix = (!self.db.is_empty()).then(|| ObjectPath::from(self.db.as_str()));
        let mut listing = self.objects.list(prefix.as_ref());
        while let Some(m) = listing.next().await {
            let key = m?.location.to_string();
            if let Some(rel) = key.strip_prefix(&self.db) {
                self.keys.insert(rel.to_string(), keys::kind(rel));
            }
        }
        drop(listing);
        self.out.objects = self.keys.len();
        let purged = self.keys.values().filter_map(|k| match k {
            Kind::IncTomb(t) => Some((t.pool.clone(), t.vol.clone(), t.inc)),
            _ => None,
        });
        self.purged = purged.collect();

        for key in self.meta.list("").await? {
            self.head_key(key).await;
        }

        let roots: Vec<(String, Root, String)> = self.keys.iter().filter_map(|(rel, kind)| self.root_of(rel, kind)).collect();
        for (rel, root, name) in roots {
            let key = format!("{}{rel}", self.db);
            self.root(Src::Object(key), root, name).await;
        }

        self.unreachable();
        self.out.findings.sort();
        self.out.findings.dedup();
        Ok(self.out)
    }

    fn root_of(&self, rel: &str, kind: &Kind) -> Option<(String, Root, String)> {
        let file = |prefix: &str| rel.strip_prefix(prefix).map(|r| r.trim_end_matches(".json").to_string()).unwrap_or_default();
        let (root, name) = match kind {
            Kind::Snapshot(s) if !self.tombed(s) => (Root::Snapshot, format!("snapshot:{}/{}", s.pool, snapshot_id(&s.vol, s.inc, s.seq))),
            Kind::Manifest { pool, name } if keys::sidecar_of(name).is_none() => {
                let what = if name.starts_with("bases/") { "base" } else { "tag" };
                (Root::Manifest { pool: pool.clone() }, format!("{what}:{pool}/{}", name.trim_start_matches("bases/")))
            }
            Kind::Index => (Root::Index, format!("snapshot-index:{}", file("ix/"))),
            Kind::ImageEntry => (Root::ImageEntry, format!("image:{}", file("index/images/"))),
            Kind::Descriptor { name } => (Root::Descriptor, format!("image:{name}")),
            Kind::OciManifest { pool, rest } => (Root::OciManifest { pool: pool.clone() }, format!("oci:{pool}/{rest}")),
            _ => return None,
        };
        Some((rel.to_string(), root, name))
    }

    fn tombed(&self, s: &Snap) -> bool {
        let tomb = format!("exports/{}/{}", s.pool, snapshot_tomb_s3_key(&s.vol, s.inc, s.seq));
        self.keys.contains_key(&tomb) || self.purged.contains(&(s.pool.clone(), s.vol.clone(), s.inc))
    }

    /// A key of the metadata store.
    async fn head_key(&mut self, key: String) {
        let parts: Vec<&str> = key.split('/').collect();
        match parts[..] {
            ["exports", pool, "h", _, vol] => {
                let (pool, vol) = (pool.to_string(), vol.to_string());
                let name = format!("volume:{pool}/{vol}");
                self.root(Src::Meta(key), Root::Head { pool, vol }, name).await;
            }
            ["store.pair" | "__pair__"] | [".glidefs_probe", ..] => {}
            _ => self.find(Severity::Unreachable, "unknown", &key, "", "a key of the metadata store the layout does not know"),
        }
    }

    fn find(&mut self, severity: Severity, family: &str, key: &str, name: &str, via: &str) {
        self.out.findings.push(Finding { severity, family: family.into(), key: key.into(), name: name.into(), via: via.into() });
    }

    async fn read(&self, src: &Src) -> Result<Option<Bytes>, String> {
        match src {
            Src::Meta(k) => self.meta.get(k).await.map(|v| v.map(|v| v.value)).map_err(|e| e.to_string()),
            Src::Object(k) => match self.get(k).await {
                Ok(b) => Ok(Some(b)),
                Err((Severity::Missing, _)) => Ok(None),
                Err((_, why)) => Err(why),
            },
        }
    }

    async fn get(&self, key: &str) -> Result<Bytes, Fault> {
        let r = match self.objects.get(&ObjectPath::from(key)).await {
            Ok(r) => r.bytes().await,
            Err(e) => Err(e),
        };
        r.map_err(store_fault)
    }

    /// Walk one root, again if it changed while something of it was missing.
    async fn root(&mut self, src: Src, root: Root, name: String) {
        let mut read = self.read(&src).await;
        for _ in 0..ROOT_TRIES {
            let bytes = match read {
                Ok(Some(b)) => b,
                // Gone since it was listed: it names nothing now.
                Ok(None) => return,
                Err(why) => return self.find(Severity::Unreadable, "root", src.key(), &name, &why),
            };
            let mut walked = Walked::default();
            self.walk(&root, src.key(), &name, &bytes, &mut walked).await;
            read = if walked.findings.iter().any(|f| f.severity == Severity::Missing) { self.read(&src).await } else { Ok(Some(bytes.clone())) };
            if read.as_ref().is_ok_and(|r| r.as_ref() == Some(&bytes)) {
                self.out.roots += 1;
                self.reached.extend(walked.needs);
                self.reached.insert(src.key().to_string());
                self.out.findings.extend(walked.findings);
                return;
            }
        }
        self.find(Severity::Unreadable, "root", src.key(), &name, "the root changed under every read");
    }

    async fn walk(&mut self, root: &Root, key: &str, name: &str, bytes: &Bytes, w: &mut Walked) {
        let own = |family: &str, severity: Severity, why: String| Finding { severity, family: family.into(), key: key.into(), name: name.into(), via: why };
        match root {
            Root::Head { pool, vol } => self.walk_head(pool, vol, key, name, bytes, w).await,
            Root::Snapshot => {
                let base = self.pool_base_of(key);
                self.walk_manifest(bytes, &base, "snapshot", key, name, w).await;
            }
            Root::Manifest { pool } => {
                if base_trailer::claim_token(bytes).is_some() {
                    // A bless holds the name and has published nothing: the claim needs nothing and nothing needs it.
                    w.findings.push(own("base-claim", Severity::Unreachable, "a bless's claim".into()));
                } else {
                    let base = format!("{}exports/{pool}", self.db);
                    self.walk_manifest(bytes, &base, "manifest", key, name, w).await;
                }
            }
            Root::Index => self.walk_index(key, name, bytes, w).await,
            Root::ImageEntry => self.walk_image_entry(key, name, bytes, w).await,
            Root::Descriptor => match ImageDescriptor::from_json(bytes) {
                Err(e) => w.findings.push(own("descriptor", Severity::Corrupt, e.to_string())),
                Ok(d) => {
                    for digest in &d.layers {
                        let base = format!("{}layers/{}", self.db, digest.trim_start_matches("sha256:"));
                        let manifest = format!("{base}/manifests/layer");
                        let via = format!("{name} -> layer {digest}");
                        if let Some(m) = self.need(&manifest, "layer", name, &via, w).await {
                            self.walk_manifest(&m, &base, "layer", &manifest, &via, w).await;
                        }
                    }
                }
            },
            Root::OciManifest { pool } => match oci_digests(bytes) {
                None => w.findings.push(own("oci-manifest", Severity::Corrupt, "not an image manifest".into())),
                Some(digests) => {
                    for digest in digests {
                        let blob = format!("{}exports/{pool}/oci/blobs/sha256/{digest}", self.db);
                        let via = format!("{name} -> blob {digest}");
                        w.needs.push(blob.clone());
                        if let Some((severity, why)) = self.blob(&blob, &digest).await {
                            w.findings.push(Finding { severity, family: "oci-blob".into(), key: blob, name: name.into(), via: format!("{via}: {why}") });
                        }
                    }
                }
            },
        }
    }

    /// `{db}exports/{pool}` of an object key under it.
    fn pool_base_of(&self, key: &str) -> String {
        let pool = key[self.db.len()..].split('/').nth(1).unwrap_or_default();
        format!("{}exports/{pool}", self.db)
    }

    /// An object the root needs, whole.
    async fn need(&self, key: &str, family: &str, name: &str, via: &str, w: &mut Walked) -> Option<Bytes> {
        w.needs.push(key.to_string());
        match self.get(key).await {
            Ok(b) => Some(b),
            Err((severity, why)) => {
                w.findings.push(Finding { severity, family: family.into(), key: key.into(), name: name.into(), via: format!("{via}: {why}") });
                None
            }
        }
    }

    async fn walk_head(&mut self, pool: &str, vol: &str, key: &str, name: &str, bytes: &Bytes, w: &mut Walked) {
        let fault = |severity, why: String| Finding { severity, family: "head".into(), key: key.into(), name: name.into(), via: why };
        let (fresh, body) = match head::decode(key, bytes) {
            Ok(x) => x,
            Err(e @ head::Error::LegacyHead { .. }) => return w.findings.push(fault(Severity::Unreadable, e.to_string())),
            Err(e) => return w.findings.push(fault(Severity::Corrupt, e.to_string())),
        };
        let h = fresh.head();
        self.heads.insert((pool.into(), vol.into(), h.inc), (h.tok, h.published));
        // Still a root below, for what it names; but once no create is running, a head in this state is one its create left behind.
        if h.life == HeadLife::Creating {
            let via = "its create has not finished".into();
            w.findings.push(Finding { severity: Severity::Unreachable, family: "creating-head".into(), key: key.into(), name: name.into(), via });
        }
        if h.life != HeadLife::Purging {
            self.live.insert((pool.into(), vol.into(), h.inc));
        }
        let base = format!("{}exports/{pool}", self.db);
        let manifest = match h.manifest {
            Manifest::Inline(_) => body.manifest,
            Manifest::Spill(id) => {
                let spill = String::from_utf8_lossy(&body.spill).trim_start_matches('/').to_string();
                let via = format!("{name} -> spilled manifest");
                let Some(m) = self.need(&spill, "spill", name, &via, w).await else { return };
                if head::content_id(&m) != id {
                    return w.findings.push(Finding { severity: Severity::Corrupt, family: "spill".into(), key: spill, name: name.into(), via: format!("{via}: not the manifest the head names") });
                }
                m
            }
        };
        self.walk_manifest(&manifest, &base, "head", key, name, w).await;
    }

    /// Every pack a manifest names, under the pool (or layer) at `base`. `holder` is the object the manifest is in.
    async fn walk_manifest(&mut self, bytes: &[u8], base: &str, family: &str, holder: &str, name: &str, w: &mut Walked) {
        let vm = match VolumeManifest::deserialize(base_trailer::split(bytes).0) {
            Ok(vm) => vm,
            Err(e) => return w.findings.push(Finding { severity: Severity::Corrupt, family: family.into(), key: holder.into(), name: name.into(), via: format!("{name}: {e}") }),
        };
        for (chunk, pack) in vm.all_pack_ids() {
            let key = pack.key(base, chunk).trim_start_matches('/').to_string();
            w.needs.push(key.clone());
            if let Some((severity, why)) = self.pack(&key, pack.cid()).await {
                let family = if matches!(pack, PackRef::Chunk(_)) { "chunk-pack" } else { "pack" };
                w.findings.push(Finding { severity, family: family.into(), key, name: name.into(), via: format!("{name} -> chunk {chunk}: {why}") });
            }
        }
    }

    async fn pack(&mut self, key: &str, cid: PackId) -> Option<Fault> {
        if let Some(v) = self.packs.get(key) {
            return v.clone();
        }
        let v = match self.depth {
            Depth::References => self.pack_index(key).await,
            Depth::Contents => self.pack_blocks(key, cid).await,
        }
        .err();
        // A missing pack is read again when its root is.
        if !matches!(v, Some((Severity::Missing, _))) {
            self.packs.insert(key.to_string(), v.clone());
        }
        v
    }

    /// The header and the index, by ranged reads.
    async fn pack_index(&self, key: &str) -> Result<(), Fault> {
        let path = ObjectPath::from(key);
        let size = self.objects.head(&path).await.map_err(store_fault)?.size;
        let tail = (PACK_HEADER_SIZE + TRAILER_SIZE) as u64;
        if size < tail {
            return Err((Severity::Corrupt, format!("{size} bytes is no pack")));
        }
        let header = self.objects.get_range(&path, 0..PACK_HEADER_SIZE as u64).await.map_err(store_fault)?;
        let trailer = self.objects.get_range(&path, size - TRAILER_SIZE as u64..size).await.map_err(store_fault)?;
        let count = u16::from_le_bytes([trailer[0], trailer[1]]);
        let footer = (usize::from(count) * PACK_INDEX_ENTRY_SIZE + TRAILER_SIZE) as u64;
        if footer > size - PACK_HEADER_SIZE as u64 {
            return Err((Severity::Corrupt, format!("an index of {count} blocks does not fit in {size} bytes")));
        }
        let index = self.objects.get_range(&path, size - footer..size).await.map_err(store_fault)?;
        check_index(&header, &index, size).map(|_| ())
    }

    /// The whole pack: every block hashes to its index entry, and the pack's name to its blocks.
    async fn pack_blocks(&self, key: &str, cid: PackId) -> Result<(), Fault> {
        let data = self.get(key).await?;
        if data.len() < PACK_HEADER_SIZE + TRAILER_SIZE {
            return Err((Severity::Corrupt, format!("{} bytes is no pack", data.len())));
        }
        let entries = check_index(&data[..PACK_HEADER_SIZE], &data, data.len() as u64)?;
        let mut blocks = Vec::with_capacity(entries.len());
        for e in entries {
            let compressed = if e.comp_length == 0 { Bytes::new() } else { data.slice(e.offset as usize..(e.offset + e.comp_length) as usize) };
            if e.comp_length != 0 && !decompress_block(&compressed).is_ok_and(|b| blake3_128(&b) == e.hash) {
                return Err((Severity::Corrupt, format!("block {} is not what its index says", e.chunk_offset)));
            }
            blocks.push((e.hash, e.chunk_offset, compressed));
        }
        let content = content_pack_id(&blocks);
        if !(0..bound(Site::PackId)).any(|attempt| fresh_pack_id(content, attempt) == cid) {
            return Err((Severity::Corrupt, "the pack's name is not its content".into()));
        }
        Ok(())
    }

    async fn blob(&self, key: &str, digest: &str) -> Option<Fault> {
        match self.depth {
            Depth::References => self.objects.head(&ObjectPath::from(key)).await.err().map(store_fault),
            Depth::Contents => {
                let got = match self.objects.get(&ObjectPath::from(key)).await {
                    Ok(r) => r,
                    Err(e) => return Some(store_fault(e)),
                };
                let mut hash = Sha256::new();
                let mut chunks = got.into_stream();
                while let Some(c) = chunks.next().await {
                    match c {
                        Ok(c) => hash.update(&c),
                        Err(e) => return Some(store_fault(e)),
                    }
                }
                (hex(&hash.finalize()) != digest).then(|| (Severity::Corrupt, "the blob is not its digest".into()))
            }
        }
    }

    async fn walk_index(&self, key: &str, name: &str, bytes: &Bytes, w: &mut Walked) {
        let rel = &key[self.db.len()..];
        let own_key = |e: &SnapshotEntry| format!("ix/{}/{:032x}/{:020}", e.volume, e.inc, e.sequence) == rel && e.id == snapshot_id(&e.volume, e.inc, e.sequence);
        let entry = serde_json::from_slice::<SnapshotEntry>(bytes).ok().filter(own_key);
        let Some(e) = entry else {
            return w.findings.push(Finding { severity: Severity::Corrupt, family: "snapshot-index".into(), key: key.into(), name: name.into(), via: "not the entry its key names".into() });
        };
        let snap = Snap { pool: e.pool.clone(), vol: e.volume.clone(), inc: e.inc, seq: e.sequence };
        let target = format!("{}exports/{}/{}", self.db, e.pool, snapshot_s3_key(&e.volume, e.inc, e.sequence));
        let there = self.objects.head(&ObjectPath::from(target.as_str())).await.map(|_| ()).map_err(store_fault);
        // A deleted or purged snapshot leaves its entry until the delete or the collector's sweep takes it.
        let dead = self.tombed(&snap) || !self.live.contains(&(snap.pool.clone(), snap.vol.clone(), snap.inc));
        match there {
            _ if dead => {
                w.findings.push(Finding { severity: Severity::Unreachable, family: "snapshot-index".into(), key: key.into(), name: name.into(), via: "its snapshot is deleted or purged".into() });
            }
            Ok(()) => w.needs.push(target),
            Err((severity, why)) => w.findings.push(Finding { severity, family: "snapshot".into(), key: target, name: format!("snapshot:{}/{}", e.pool, e.id), via: format!("{name}: {why}") }),
        }
    }

    async fn walk_image_entry(&mut self, key: &str, name: &str, bytes: &Bytes, w: &mut Walked) {
        let fault = |why: String| Finding { severity: Severity::Corrupt, family: "image-entry".into(), key: key.into(), name: name.into(), via: why };
        let entry = match serde_json::from_slice::<ImageEntry>(bytes).map_err(|e| e.to_string()).and_then(|e| e.check().map(|()| e)) {
            Ok(e) => e,
            Err(why) => return w.findings.push(fault(why)),
        };
        // A tag is a pointer: one whose snapshot was deleted dangles until it is retagged.
        if entry.kind == ImageKind::Base {
            let base = format!("{}exports/{}", self.db, entry.pool);
            let manifest = format!("{base}/manifests/{}", entry.manifest);
            self.need(&manifest, "manifest", name, &format!("{name} -> {}", entry.manifest), w).await;
            // A create reads the manifest inside the entry, never the object.
            let inline = entry.base_manifest.unwrap_or_default();
            self.walk_manifest(&inline, &base, "image-entry", key, name, w).await;
        }
    }

    /// Whether the volume's writer may still name the pack or spill at `rel`: the head is of the key's incarnation, and the key's token is above
    /// the head's, or is the head's with a slot at or above `published` (`ARCHITECTURE.md`, the slot rule). No collector may take such a key, so a
    /// volume that stops writing keeps the pack of a flush that did not commit until it is attached again, commits twice or is purged.
    fn held(&self, rel: &str) -> bool {
        let Some((pool, key)) = rel.strip_prefix("exports/").and_then(|r| r.split_once('/')) else { return false };
        let k = parse_p(key.as_bytes());
        let vol = String::from_utf8_lossy(k.vol_of(key.as_bytes())).into_owned();
        let head = self.heads.get(&(pool.to_string(), vol, k.inc));
        head.is_some_and(|&(tok, published)| k.tok > tok || (k.tok == tok && k.seq >= published))
    }

    /// Everything listed that no root needed. Heads say which incarnations' bookkeeping is still in use.
    fn unreachable(&mut self) {
        let mut found = Vec::new();
        for (rel, kind) in &self.keys {
            let key = format!("{}{rel}", self.db);
            if self.reached.contains(&key) || self.out.findings.iter().any(|f| f.key == key) {
                continue;
            }
            let family = match kind {
                Kind::Infra => continue,
                Kind::Data("pack") if self.held(rel) => "pending-pack",
                Kind::Data("spill") if self.held(rel) => "pending-spill",
                Kind::Data(f) => f,
                Kind::Snapshot(_) => "snapshot",
                Kind::Tomb(_) => "snapshot-tomb",
                Kind::IncTomb(_) => "incarnation-tomb",
                Kind::Owner(s) if self.heads.contains_key(&(s.pool.clone(), s.vol.clone(), s.inc)) => continue,
                Kind::Owner(_) => "owner-marker",
                Kind::Manifest { pool, name } => match keys::sidecar_of(name) {
                    Some(base) if self.keys.contains_key(&format!("exports/{pool}/manifests/{base}")) => continue,
                    Some(_) => "sidecar",
                    None => "manifest",
                },
                Kind::Index => "snapshot-index",
                Kind::ImageEntry => "image-entry",
                Kind::Descriptor { .. } => "descriptor",
                Kind::OciManifest { .. } => "oci-manifest",
                Kind::Unknown => "unknown",
            };
            found.push(Finding { severity: Severity::Unreachable, family: family.to_string(), key, name: String::new(), via: String::new() });
        }
        self.out.findings.extend(found);
    }
}

/// The header and the footer of a pack of `size` bytes: `footer` ends the object, and every block lies between the header and the index.
fn check_index(header: &[u8], footer: &[u8], size: u64) -> Result<Vec<crate::block::pack::PackIndexEntry>, Fault> {
    let bad = |why: String| (Severity::Corrupt, why);
    if &header[..4] != PACK_MAGIC {
        return Err(bad("not a pack".into()));
    }
    let index = parse_pack_index(footer).map_err(|e| bad(e.to_string()))?;
    let count = u16::from_le_bytes([header[6], header[7]]);
    if usize::from(count) != index.entries.len() {
        return Err(bad(format!("the header says {count} blocks, the index {}", index.entries.len())));
    }
    let start = size - (index.entries.len() * PACK_INDEX_ENTRY_SIZE + TRAILER_SIZE) as u64;
    for e in &index.entries {
        let end = u64::from(e.offset) + u64::from(e.comp_length);
        if e.comp_length != 0 && (u64::from(e.offset) < PACK_HEADER_SIZE as u64 || end > start) {
            return Err(bad(format!("block {} lies outside the pack", e.chunk_offset)));
        }
    }
    Ok(index.entries)
}

fn store_fault(e: object_store::Error) -> Fault {
    match e {
        object_store::Error::NotFound { .. } => (Severity::Missing, "not there".into()),
        e => (Severity::Unreadable, e.to_string()),
    }
}

/// The blobs an OCI image manifest names: its config, then its layers.
fn oci_digests(bytes: &[u8]) -> Option<Vec<String>> {
    let v: serde_json::Value = serde_json::from_slice(bytes).ok()?;
    let digest = |v: &serde_json::Value| v.get("digest")?.as_str()?.strip_prefix("sha256:").map(str::to_string);
    std::iter::once(v.get("config")).chain(v.get("layers")?.as_array()?.iter().map(Some)).map(|d| digest(d?)).collect()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
