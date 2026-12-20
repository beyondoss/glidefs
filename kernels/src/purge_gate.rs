//! The objects a disk's purge may delete, as a capability only the gate mints. A pack is a store object a collector alone deletes
//! (`pack_liveness`, and `gc_pass` after the layout change); `ExportRouter::purge_s3_state` deletes a disk's manifest, its owner markers,
//! its snapshot index entries, its own image index entry and its definition, and each object it deletes (each concrete key, including every
//! object a listing under a prefix returns) first passes [`purge_gate`], which refuses every key but the ones those deleters name (an allowlist: a key the grammar does not know is never deleted); the deleters take
//! the [`PurgeTarget`] it mints.
//!
//! * The decision is `key_grammar::purge_allowed`: the one key grammar reads the key, so the gate and every writer agree on what a pack is
//!   (`key_grammar::thm_the_keys_a_purge_deletes_today_are_allowed`, `thm_a_key_the_grammar_does_not_know_is_refused`,
//!   `thm_the_keys_a_purge_deletes_are_not_packs_or_snapshots`). The v5.1 narrowing (head, `ix/`, name-keyed image entry) comes with the layout wiring.
//! * [`image_entry_goes`]: the image-index entry `index/images/{name}.json` goes with the disk's purge exactly when it resolves to the
//!   manifest the purge deletes (the disk's own detach tag: pool = the disk's pool, manifest = the disk's name). An entry naming any other
//!   manifest (a base `bases/{name}` a promote registered) stays: its manifest stays too.
//!
//! Mutations (`scripts/verify-kernels.sh --features <m>` must go red): `mut_purge_gate_admits_packs` and `mut_purge_deletes_snapshot_object`
//! (in `key_grammar`: the gate admits every key, or a snapshot object); `mut_purge_admits_foreign` (the gate admits a key the grammar does not know); `mut_purge_gate_unnormalized_key` (the gate judges the key without the bucket-root normalization `grammar_key` derives inside the proof: `PurgeTarget::admit` takes no second argument to carry it); `mut_purge_gate_skips_image_index` (a purge leaves the disk's own
//! image-index entry, which then resolves `image:{name}` to a deleted manifest and keeps the disk's name in the store).

use vstd::prelude::*;
#[allow(unused_imports)]
use vstd::string::*;

verus! {

/// The bytes the grammar reads `key` as under the database prefix `db`: a bucket-root store's (empty `db`) unslashed key gains the leading `/` the
/// grammar's `{db}/exports/` carries; any other key is read as it is.
pub open spec fn grammar_key_spec(db: Seq<u8>, key: Seq<u8>) -> Seq<u8> {
    if db.len() == 0 && !(key.len() > 0 && key[0] == 47u8) {
        seq![47u8] + key
    } else {
        key
    }
}

/// The one normalization of a key to the bytes the grammar reads ([`grammar_key_spec`]); [`PurgeTarget::admit`] and [`purge_refusal`] both go through it.
#[allow(clippy::len_zero)] // verus! exec code: the form Verus verifies
pub fn grammar_key(db: &[u8], key: &[u8]) -> (r: Vec<u8>)
    ensures
        r@ == grammar_key_spec(db@, key@),
{
    if cfg!(feature = "mut_purge_gate_unnormalized_key") {
        // The gate judges the key as the store names it, not as the grammar reads it: a bucket-root store's keys all read as no shape.
        return vstd::slice::slice_to_vec(key);
    }
    if db.len() == 0 && !(key.len() > 0 && key[0] == 47u8) {
        let mut v: Vec<u8> = Vec::new();
        v.push(47u8);
        v.extend_from_slice(key);
        proof {
            assert(v@ =~= seq![47u8] + key@);
        }
        v
    } else {
        vstd::slice::slice_to_vec(key)
    }
}

/// An image-index entry `(pool, manifest)` is the disk's own when it resolves to the manifest the disk's purge deletes:
/// `{db}/exports/{pool}/manifests/{name}` (`manifest_key`).
pub open spec fn own_image_entry(entry_pool: Seq<u8>, entry_manifest: Seq<u8>, pool: Seq<u8>, name: Seq<u8>) -> bool {
    entry_pool == pool && entry_manifest == name
}

pub(crate) fn slices_eq(a: &[u8], b: &[u8]) -> (r: bool)
    ensures
        r == (a@ == b@),
{
    if a.len() != b.len() {
        return false;
    }
    let mut i: usize = 0;
    while i < a.len()
        invariant
            a.len() == b.len(),
            0 <= i <= a.len(),
            forall|k: int| 0 <= k < i ==> a@[k] == b@[k],
        decreases a.len() - i,
    {
        if a[i] != b[i] {
            return false;
        }
        i += 1;
    }
    proof {
        assert(a@ =~= b@);
    }
    true
}

/// Whether the purge of the disk `name` in `pool` deletes the image-index entry `{db}/index/images/{name}.json` that reads `(entry_pool,
/// entry_manifest)`: exactly when it is the disk's own ([`own_image_entry`]).
///
/// Mutation: `mut_purge_gate_skips_image_index` keeps every entry.
pub fn image_entry_goes(entry_pool: &[u8], entry_manifest: &[u8], pool: &[u8], name: &[u8]) -> (r: bool)
    ensures
        r == own_image_entry(entry_pool@, entry_manifest@, pool@, name@),
{
    if cfg!(feature = "mut_purge_gate_skips_image_index") {
        return false;
    }
    slices_eq(entry_pool, pool) && slices_eq(entry_manifest, name)
}

/// A store object a purge may delete: minted only by [`PurgeTarget::admit`] and [`PurgeTarget::admit_in`], each of which asks the grammar and whose
/// `ensures` ties the target to the grammar's spec (`Some` exactly when `key_grammar` allows the key): no mint takes a verdict. The purge's deleters take
/// it, so none can delete an object the gate did not pass (glidefs's `purge_gate_structure` pins every `delete` in them). A private field, no derive.
pub struct PurgeTarget {
    key: String,
}

impl PurgeTarget {
    /// The key this target names, as the store names it.
    pub closed spec fn key_spec(&self) -> String {
        self.key
    }

    /// The target for `key` when the grammar allows it under the database prefix `db`. The bytes the grammar judges are DERIVED from `key` here
    /// ([`grammar_key`]), not passed in: a caller cannot name an allowed key and be licensed for another.
    #[allow(clippy::redundant_as_str)] // verus! exec code: Verus knows `String::as_str`, not the deref
    pub fn admit(db: &str, key: String) -> (r: Option<PurgeTarget>)
        ensures
            r.is_some() == crate::key_grammar::purge_allowed_spec(db.spec_bytes(), grammar_key_spec(db.spec_bytes(), vstd::utf8::encode_utf8(key@))),
            r.is_some() ==> r.unwrap().key_spec() == key,
    {
        let gk = grammar_key(db.as_bytes(), key.as_str().as_bytes());
        if crate::key_grammar::purge_allowed(db.as_bytes(), &gk) { Some(PurgeTarget { key }) } else { None }
    }

    /// The target for `key` when the grammar reads it as an owner marker or an index entry of one incarnation (`p`: the pool prefix, `d`: the database
    /// prefix). The grammar reads `key`'s own bytes: there is no second argument to disagree with it.
    #[allow(clippy::redundant_as_str)] // verus! exec code: Verus knows `String::as_str`, not the deref
    pub fn admit_in(p: &str, d: &str, key: String) -> (r: Option<PurgeTarget>)
        ensures
            r.is_some() == crate::key_grammar::purge_inc_scope(crate::key_grammar::key_of(p.spec_bytes(), d.spec_bytes(), vstd::utf8::encode_utf8(key@)).fam),
            r.is_some() ==> r.unwrap().key_spec() == key,
    {
        if crate::key_grammar::purge_allowed_inc(p.as_bytes(), d.as_bytes(), key.as_str().as_bytes()) { Some(PurgeTarget { key }) } else { None }
    }
}

} // verus!

/// The one mint: `Some` only for the keys today's deleters name (a manifest, snapshots and owner markers, a definition, an image-index and a snapshot-index entry; `db` is the store's `db_path`); every other key, an unknown one included, is refused.
///
/// A store rooted at a bucket (an empty `db`) names its keys `exports/...`: an object-store path drops the leading `/` that the grammar's
/// `{db}/exports/` carries. The grammar reads such a key as `/exports/...`, so a refused family's key is refused there too and a purge key
/// is admitted; the target keeps the key as the store names it.
pub fn purge_gate(db: &str, key: &str) -> Option<PurgeTarget> {
    PurgeTarget::admit(db, key.to_string())
}

/// [`purge_gate`] for the objects of one incarnation a purge lists (`ExportRouter::purge_s3_state`, `purge_plan::Next::DeleteIx`/`DeleteSo`): the
/// owner markers `{base}/so/{h}/{vol}/{inc}/...` (`base` is the store's `{db}/exports/{pool}`) and the index entries `{db}/ix/{vol}/{inc}/{seq}`,
/// as `key_grammar::purge_allowed_inc` reads them. A snapshot object, a pack or a head is refused here as in [`purge_gate`].
pub fn purge_gate_in(db: &str, base: &str, key: &str) -> Option<PurgeTarget> {
    PurgeTarget::admit_in(base, db, key.to_string())
}

/// Why [`purge_gate`] refused `key`: a refused family's key names its family first (a pack, spill, chunk or snapshot object), else the key is
/// outside every shape a purge deletes.
pub fn purge_refusal(db: &str, key: &str) -> &'static str {
    if crate::key_grammar::purge_family_refused(db.as_bytes(), &grammar_key(db.as_bytes(), key.as_bytes())) {
        "it is a key of a refused family (a pack, spill, chunk or snapshot object)"
    } else {
        "not a shape a purge deletes"
    }
}

impl PurgeTarget {
    /// The object's key.
    pub fn key(&self) -> &str {
        &self.key
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_pack_key_is_refused_and_a_purge_key_is_not() {
        assert!(purge_gate("db", "db/exports/vol/chunks/0001/00000000000000ab.pack").is_none());
        assert!(purge_gate("db", "db/exports/other-pool/chunks/0000/0000000000000001.pack").is_none());
        assert!(purge_gate("db", "db/exports/vol/manifests/vol").is_some());
        assert!(purge_gate("db", "db/exports/vol/snapshots/vol/00000000000000000007").is_some());
        assert!(purge_gate("db", "db/exports/vol/snapshot-owners/vol/cap-a/00000000000000000007").is_some());
        assert!(purge_gate("db", "db/exports/vol/export.json").is_some());
        assert!(purge_gate("db", "db/index/snapshots/vol@1").is_some());
        assert!(purge_gate("db", "db/index/images/vol.json").is_some());
        // A promote's base (`manifests/bases/{name}`) is the one two-segment manifest a purge deletes; no deeper or shallower key is.
        assert!(purge_gate("db", "db/exports/vol/manifests/bases/x").is_some());
        // (`manifests/bases` is a manifest NAMED `bases`: the one-segment shape, admitted as on main.)
        assert!(purge_gate("db", "db/exports/vol/manifests/bases").is_some());
        for refused in ["db/exports/vol/manifests/bases/", "db/exports/vol/manifests/bases/x/y", "db/exports/vol/manifests/other/x"] {
            assert!(purge_gate("db", refused).is_none(), "{refused}");
        }
        assert_eq!(purge_refusal("db", "db/exports/vol/manifests/bases/x/y"), "not a shape a purge deletes");
        assert_ne!(purge_refusal("db", "db/exports/vol/chunks/0001/00000000000000ab.pack"), "not a shape a purge deletes", "a pack names its family");
        assert_ne!(purge_refusal("db", "db/exports/pool/s/00ab/vol/0123456789abcdef0123456789abcdef/00000000000000000007"), "not a shape a purge deletes");
        // A volume named `chunks` has its definition at `{db}/exports/chunks/export.json`, which is no pack's key.
        assert!(purge_gate("db", "db/exports/chunks/export.json").is_some());
        // A store at a bucket's root has an empty `db`: its keys carry no leading slash, and the gate reads them the same way.
        assert!(purge_gate("", "exports/vol/export.json").is_some());
        assert!(purge_gate("", "exports/vol/manifests/vol").is_some());
        assert!(purge_gate("", "index/images/vol.json").is_some());
        assert!(purge_gate("", "exports/vol/chunks/0001/00000000000000ab.pack").is_none());
        // A bucket-root store's refused pack key names its family, as a `db`-rooted one does.
        assert_ne!(purge_refusal("", "exports/vol/chunks/0001/00000000000000ab.pack"), "not a shape a purge deletes");
        assert_eq!(purge_refusal("", "exports/vol/manifests/bases/x/y"), "not a shape a purge deletes");
        // The new layout's keys (`key_grammar`): a pack, a spill and the snapshot objects (the object, its tomb, the incarnation tomb) are refused.
        let (h, inc, tok, seq) = ("00ab", "0123456789abcdef0123456789abcdef", "00000000000000000000000000000005", "00000000000000000007");
        for refused in [
            format!("db/exports/pool/p/{h}/vol/{inc}/{tok}/{seq}.00000000000000ab"),
            format!("db/exports/pool/m/{h}/vol/{inc}/{tok}/{seq}.00000000000000ab"),
            format!("db/exports/pool/s/{h}/vol/{inc}/{seq}"),
            format!("db/exports/pool/s/{h}/vol/{inc}/{seq}.tomb"),
            format!("db/exports/pool/s/{h}/vol/{inc}.purged"),
        ] {
            assert!(purge_gate("db", &refused).is_none(), "{refused}");
        }
        let allowed = "db/index/images/vol.json".to_string();
        assert!(purge_gate("db", &allowed).is_some(), "{allowed}");
        // A head, an owner marker and an index entry of the new layout are not deleted by today's purge, and a key nothing names is refused.
        for refused in [
            format!("db/exports/pool/h/{h}/vol"),
            format!("db/exports/pool/so/{h}/vol/{inc}/owner/{seq}"),
            format!("db/exports/pool/so/{h}/vol/{inc}/owner/closed"),
            format!("db/ix/vol/{inc}/{seq}"),
            "db/zzz/unknown".to_string(),
        ] {
            assert!(purge_gate("db", &refused).is_none(), "{refused}");
        }
    }

    /// The disk's own image-index entry goes with it; a base's entry (another manifest) and another pool's do not.
    #[test]
    fn only_the_disks_own_image_entry_goes() {
        assert!(image_entry_goes(b"pg-base", b"vol", b"pg-base", b"vol"), "the detach tag of `vol` in its pool goes");
        assert!(!image_entry_goes(b"pg-base", b"bases/vol", b"pg-base", b"vol"), "a base registered under the name stays");
        assert!(!image_entry_goes(b"other", b"vol", b"pg-base", b"vol"), "an entry in another pool stays");
    }
}
