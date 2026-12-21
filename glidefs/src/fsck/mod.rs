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
