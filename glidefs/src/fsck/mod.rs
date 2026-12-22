//! Read a pool, change nothing: is every live name's data there and intact, and what does nothing need?
//!
//! **Independent of GC.** The collector decides what is live in `gc_liveness`, `pack_liveness` and `cli/gc.rs`; this module uses none of them, nor any
//! "is it live" helper of theirs. It starts from the on-store layout (`ARCHITECTURE.md`: S3 Object Layout, Wire Formats, Snapshot keys, Metadata store),
//! so a mistake there cannot hide itself here. What it shares are decoders and builders of formats, where a second copy would find parser bugs, not lost
//! data: `head::decode` (heads), `VolumeManifest::deserialize` and `base_trailer::{split, claim_token}` (manifests), `pack::{parse_pack_index,
//! content_pack_id}`, `block_map::{blake3_128, decompress_block}`, `content_store::fresh_pack_id` (packs), `key_grammar::{parse_p, parse_d}` and
//! `PackRef::key` (key texts), and the serde types `ImageEntry`, `SnapshotEntry` and `ImageDescriptor`.
//!
//! **Roots** are what a user can still name: heads (and a spilled head's `m/`), snapshots that are neither tombed nor purged, snapshot-index entries,
//! base and tag manifests, image-index entries (a base's inline manifest too), image descriptors (and their layers) and OCI manifests. An object a root
//! needs and cannot find, or finds damaged, is a finding. An object no root needs is [`Severity::Unreachable`]: garbage is legal until the collector's
//! grace passes, so it is information, not damage.
//!
//! **A store in motion.** Before a root's `Missing` is reported the root is read again: an object that went together with its root (a purge, a delete)
//! is not damage.
//!
//! **Who removes what.** For each object GlideFS writes, who removes it, also when its writer dies. "collector" is `glidefs gc`, which only looks
//! into a pool that has an object under `exports/{pool}/`.
//!
//! | Object | Writer | Removed by | How long |
//! |---|---|---|---|
//! | head | create, fork | purge; the collector if still `Creating`; `glidefs orphan` if never written | 20 min after the first run that saw it |
//! | `p/` pack, `m/` spill | flush, publish | collector, once nothing names it and the slot rule releases it | two passes of one run; no grace |
//! | the same, at or above its head's `published` | a flush that did not commit | nobody, until a seize, the second commit after it or a purge | unbounded |
//! | `s/` snapshot, its tomb, an incarnation's tomb | cut, delete, purge | collector, after every pass record open when first seen dead has gone | one run |
//! | `so/` owner marker | owned cut | purge | with the volume |
//! | `ix/` entry | cut | snapshot delete, purge; else the collector's sweep | grace |
//! | tag manifest, its sidecars | publish | purge | with the volume |
//! | base, its sidecars, image-index entry | bless, promote | nobody: bases are never deleted | |
//! | a bless's claim on a base name | bless | the bless; else the collector | 24 h 5 min |
//! | a bless's scratch manifest, layer markers | bless | the bless; else an operator (`--abandon-bless`) | |
//! | `chunks/` pack | bless, OCI import | collector, once nothing names it and no marker holds it | grace |
//! | chunk pack `.mk` marker | pack writer | writer; else the collector once the writer is superseded | next run; a bless's: 24 h 5 min |
//! | chunk pack `.claim.` | collector | that collector; else any, once the pack is gone | 20 min |
//! | layer, OCI blob | bless, publish | collector, once no descriptor or manifest names it | grace |
//! | `gc.pass/` record | collector | the pass; else the next run of the same collector id | never, if that id never runs again |
//! | `gc.state/` | collector | collector: a pool's once it is empty or the pool is gone; the layers' once empty | next run |
//! | `gc.lease` | collector | collector, once it is all the prefix holds | 20 min |
//! | `gc.layers.lease`, `gc.oci.lease`, `bless-lease/`, pairing and probe objects | | nobody | |
//! | `.glidefs_compatibility_test_*` | daemon start | the same start; nobody if it dies between | |
//! | unfinished multipart upload (no listing shows it) | upload | writer; nobody in GlideFS if it dies | the bucket's lifecycle rule, if any |
//!
//! **One state the store cannot tell from damage.** A snapshot delete that died between its tomb and its index delete, after the collector removed the
//! tombed object and then the tomb, leaves an index entry of a live volume whose snapshot is gone. It is reported `Missing`: the entry still resolves
//! `snapshot:<id>`, and the retried delete removes it.
//!
//! Memory: one manifest and one pack at a time, plus the set of keys and the verdict per pack.

mod keys;
mod walk;

use crate::metastore::MetaStore;
use object_store::ObjectStore;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Depth {
    /// Every object a root needs exists, and every pack's index points inside the pack.
    References,
    /// As `References`, and every block and blob hashes to what names it.
    Contents,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Severity {
    Missing,
    Corrupt,
    /// No root needs it.
    Unreachable,
    /// The store did not give it, or it is of a format this release does not read.
    Unreadable,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Finding {
    pub severity: Severity,
    /// The key family of the object: `pack`, `head`, `snapshot-index`, `oci-blob`, `unknown`, ...
    pub family: String,
    pub key: String,
    /// The name that needs it (`volume:p/v`, `base:p/b`, ...), empty for an object nothing needs.
    pub name: String,
    /// How it is reached from that name.
    pub via: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Findings {
    pub findings: Vec<Finding>,
    pub roots: usize,
    /// Objects listed under the database prefix.
    pub objects: usize,
}

impl Findings {
    /// Whether some name has lost data.
    pub fn damaged(&self) -> bool {
        self.findings.iter().any(|f| matches!(f.severity, Severity::Missing | Severity::Corrupt))
    }
}

/// Check the database at `db_path` (the storage URL's path). Only reads.
pub async fn check(objects: &Arc<dyn ObjectStore>, metastore: &Arc<dyn MetaStore>, db_path: &str, depth: Depth) -> anyhow::Result<Findings> {
    walk::Walk::new(objects, metastore, db_path, depth).run().await
}
