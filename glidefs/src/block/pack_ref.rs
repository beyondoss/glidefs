//! A manifest's name for a pack (storage layout v5.1, s1 and s2).
//!
//! A volume's flush and compaction write `p/{h}/{vol}/{inc}/{tok}/{seq}.{cid}` (a [`PackRef::Vol`]); a base or layer pack written by bless
//! or the OCI importer stays at `chunks/{idx:04}/{id:016x}.pack` (a [`PackRef::Chunk`]) and is named by every fork of that base. A `Vol` ref
//! carries its own volume, incarnation and token because a fork copies refs from another volume's manifest. The `(vol, inc, tok)` triple
//! is interned (one leaked allocation per distinct triple for the life of the process: a token rises only at a seize), so a ref is `Copy`
//! and the manifest's source table (`volume_manifest`) is a serialization detail.
//!
//! The key text is built by `glidefs_kernels::key_grammar::build`, the one builder every key family goes through.

use std::collections::HashSet;
use std::fmt;
use std::sync::{LazyLock, Mutex};

use glidefs_kernels::key_grammar::{Fam, KeyArgs, build};

/// The content id of a pack (`pack::content_pack_id`): the `{cid}` of a `p/` key and the id of a `chunks/` pack.
pub use super::pack::PackId;

/// `(vol, inc, tok)`: who wrote a volume pack, as the head named the writer at the time.
#[derive(Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PackSource {
    pub vol: Box<str>,
    pub inc: u128,
    pub tok: u128,
}

static SOURCES: LazyLock<Mutex<HashSet<&'static PackSource>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));

impl PackSource {
    /// The one allocation of this triple.
    pub fn intern(vol: &str, inc: u128, tok: u128) -> &'static PackSource {
        let probe = PackSource {
            vol: vol.into(),
            inc,
            tok,
        };
        let mut set = SOURCES
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(s) = set.get(&probe) {
            return s;
        }
        let s: &'static PackSource = Box::leak(Box::new(probe));
        set.insert(s);
        s
    }
}

/// `{h}` of a key: the first two bytes of `blake3(vol)`, big-endian (s1: "4 hex of blake3(vol)").
#[must_use]
pub fn vol_h(vol: &str) -> u16 {
    let b = blake3::hash(vol.as_bytes());
    u16::from_be_bytes([b.as_bytes()[0], b.as_bytes()[1]])
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum PackRef {
    /// `chunks/{idx:04}/{id:016x}.pack`: a base or layer pack, pool-global and content addressed.
    Chunk(PackId),
    /// `p/{h}/{vol}/{inc}/{tok}/{seq}.{cid}`.
    Vol {
        src: &'static PackSource,
        seq: u64,
        cid: PackId,
    },
}

impl PackRef {
    #[must_use]
    pub fn vol(vol: &str, inc: u128, tok: u128, seq: u64, cid: PackId) -> Self {
        Self::Vol {
            src: PackSource::intern(vol, inc, tok),
            seq,
            cid,
        }
    }

    /// The content id: what a pack's bytes are named by.
    #[must_use]
    pub fn cid(&self) -> PackId {
        match *self {
            Self::Chunk(id) | Self::Vol { cid: id, .. } => id,
        }
    }

    /// The object key below the pool prefix `pool` (`ContentStore::base_path`). `chunk_idx` is the chunk the pack serves; only a `Chunk`
    /// ref's key has it.
    #[must_use]
    pub fn key(&self, pool: &str, chunk_idx: u32) -> String {
        let args = match *self {
            Self::Chunk(id) => {
                let x = format!("{chunk_idx:04}/{id:016x}.pack");
                return key_text(
                    pool,
                    &KeyArgs {
                        fam: Fam::Chunk,
                        h: 0,
                        vol: b"",
                        inc: 0,
                        tok: 0,
                        seq: 0,
                        cid: 0,
                        x: x.as_bytes(),
                    },
                );
            }
            Self::Vol { src, seq, cid } => (src, seq, cid),
        };
        let (src, seq, cid) = args;
        key_text(
            pool,
            &KeyArgs {
                fam: Fam::Pack,
                h: vol_h(&src.vol),
                vol: src.vol.as_bytes(),
                inc: src.inc,
                tok: src.tok,
                seq,
                cid,
                x: b"",
            },
        )
    }

    /// A 128-bit name of the pack for caches keyed by pack: the hash of its key text without the pool, so a `Chunk` id read for two chunks of one
    /// pool (the same bytes, `pack_index_cache` shares the entry) and a `Vol` ref never collide short of a 128-bit BLAKE3 collision.
    #[must_use]
    pub fn cache_key(&self) -> u128 {
        let k = self.key("", 0);
        let h = blake3::hash(k.as_bytes());
        u128::from_le_bytes(h.as_bytes()[..16].try_into().expect("16 of 32 bytes"))
    }
}

/// Where the next commit's new packs go: V_own's incarnation and the slot of the last commit (s2.3, s3.1). Whoever owns V_own (the head
/// handle after attach, create and every commit) hands it to the writer; the writer never reads a head to learn it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PackSlot {
    pub inc: u128,
    /// V_own's `published`: the slot a new pack is named at is `published + 1` (`pack_window::may_name`).
    pub published: u64,
    /// The token the head holds, as the head register read or wrote it (V_own's `tok`): the `pred.tok` of `may_name`. A writer whose held
    /// token is not this one (fenced off the head, or ahead of a seize that has not landed) names nothing.
    pub tok: u128,
}

impl PackSlot {
    /// The ref of a pack of `vol` holding `cid`, named under the writer's token `held`, for the commit that follows this slot. `None` when the
    /// kernel refuses the name (`pack_window::may_name_exec`): a flush then uploads nothing.
    #[must_use]
    pub fn name(&self, vol: &str, held: u128, cid: PackId) -> Option<PackRef> {
        use glidefs_kernels::pack_window::{HeadX, PackX, may_name_exec};
        let seq = self.published.checked_add(1)?;
        // A mutant that reads the held token as the head's: the check `held == pred.tok` is then a tautology (tracker gfs-w2-pack-tok-tautology).
        #[cfg(not(feature = "mut_pack_name_passes_held"))]
        let head_tok = self.tok;
        #[cfg(feature = "mut_pack_name_passes_held")]
        let head_tok = held;
        let pred = HeadX {
            vol: vol.as_bytes(),
            inc: self.inc,
            tok: head_tok,
            published: self.published,
        };
        let k = PackX {
            fam: Fam::Pack,
            vol: vol.as_bytes(),
            inc: self.inc,
            tok: held,
            seq,
        };
        may_name_exec(pred, held, k).then(|| PackRef::vol(vol, self.inc, held, seq, cid))
    }
}

/// Dense `u64` names for the refs of one decision: the compaction kernels (`swap_packs`, `released`) decide over `u64` lists, and two refs are the
/// same id exactly when they are equal. Plumbing only: the kernel decides.
#[derive(Default)]
pub struct Ids {
    refs: Vec<PackRef>,
}

impl Ids {
    pub fn id(&mut self, r: PackRef) -> u64 {
        if let Some(i) = self.refs.iter().position(|x| *x == r) {
            return i as u64;
        }
        self.refs.push(r);
        (self.refs.len() - 1) as u64
    }

    pub fn ids(&mut self, rs: &[PackRef]) -> Vec<u64> {
        rs.iter().map(|r| self.id(*r)).collect()
    }

    /// The ref `id` names. `id` came from this table, or the kernel invented one: that is a bug, never a silent default.
    pub fn refs(&self, ids: &[u64]) -> Vec<PackRef> {
        ids.iter()
            .map(|i| self.refs[usize::try_from(*i).expect("an id this table gave")])
            .collect()
    }
}

fn key_text(pool: &str, args: &KeyArgs) -> String {
    String::from_utf8(build(pool.as_bytes(), b"", args)).expect("key_grammar::build writes ASCII")
}

/// The key below the pool prefix (`h/{h}/{vol}`, `manifests/{name}`): what a store that is already rooted at the pool takes. Built by
/// `key_grammar::build` like every key; the pool prefix `build` is given is empty, so the text is `/` and the key.
pub(crate) fn rel_key(args: &KeyArgs) -> String {
    let full = key_text("", args);
    full.strip_prefix('/').map_or(full.clone(), str::to_string)
}

impl fmt::Display for PackRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::Chunk(id) => write!(f, "chunks/{id:016x}"),
            Self::Vol { src, seq, cid } => write!(
                f,
                "p/{}/{:032x}/{:032x}/{seq:020}.{cid:016x}",
                src.vol, src.inc, src.tok
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use glidefs_kernels::key_grammar::parse;

    #[test]
    fn a_vol_ref_key_parses_back_to_its_fields() {
        let r = PackRef::vol("vm-1", 7, 9, 3, 0xabc);
        let k = r.key("db/exports/p", 5);
        let p = parse(b"db/exports/p", b"db", k.as_bytes());
        assert!(matches!(p.fam, Fam::Pack), "{k}");
        assert_eq!(
            (p.inc, p.tok, p.seq, p.cid, p.h),
            (7, 9, 3, 0xabc, vol_h("vm-1"))
        );
        assert_eq!(r, PackRef::vol("vm-1", 7, 9, 3, 0xabc));
        assert_ne!(r, PackRef::vol("vm-1", 7, 10, 3, 0xabc));
    }

    /// The token the writer holds must be the one the head holds: a writer fenced off the head (lower) or ahead of its seize (higher) names
    /// nothing. `mut_pack_name_passes_held` passes the held token as the head's and goes red here.
    #[test]
    fn a_writer_whose_token_is_not_the_heads_names_nothing() {
        let slot = PackSlot {
            inc: 7,
            published: 4,
            tok: 9,
        };
        assert_eq!(slot.name("v", 9, 1), Some(PackRef::vol("v", 7, 9, 5, 1)));
        assert_eq!(
            slot.name("v", 8, 1),
            None,
            "held below the head's token: fenced"
        );
        assert_eq!(
            slot.name("v", 10, 1),
            None,
            "held above the head's token: the seize has not landed"
        );
    }

    #[test]
    fn a_chunk_ref_keeps_todays_key() {
        assert_eq!(
            PackRef::Chunk(0xabc).key("db/exports/p", 3),
            "db/exports/p/chunks/0003/0000000000000abc.pack"
        );
    }

    #[test]
    fn cache_keys_differ_by_every_field() {
        let a = PackRef::vol("v", 1, 1, 1, 1);
        for b in [
            PackRef::vol("w", 1, 1, 1, 1),
            PackRef::vol("v", 2, 1, 1, 1),
            PackRef::vol("v", 1, 2, 1, 1),
            PackRef::vol("v", 1, 1, 2, 1),
            PackRef::vol("v", 1, 1, 1, 2),
            PackRef::Chunk(1),
        ] {
            assert_ne!(a.cache_key(), b.cache_key());
        }
    }
}
