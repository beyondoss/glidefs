//! The trailer of a promoted base (DESIGN-v5.1 s6.6, CT 3.11): the snapshot's manifest bytes, then the snapshot it was promoted from (volume, incarnation,
//! sequence: `{vol}@{inc}@{seq}`), the attempt nonce and an 8-byte magic. The nonce says which attempt wrote the base, so only that attempt indexes or deletes
//! it while it is Creating (`promote_plan`); the source names the snapshot the base is a copy of, so a reader of a base knows its origin without the
//! caller's say-so (never `inc` 0, never inferred from a head). The manifest decoder refuses trailing bytes (`manifest_decode::exact_end`), so [`split`]
//! takes the trailer off before any decoder sees the object: `ContentStore::get_manifest` does, and every reader of a base goes through it. A manifest
//! ends in its CRC32; the 8-byte magic makes a manifest that ends in it a 2^-64 event.
//!
//! Layout, from the end: `magic(8) | nonce(16) | seq(8) | inc(16) | vol_len(2) | vol`, before which the manifest.

/// The magic that ends a trailered base (version 2: the trailer names its source).
pub const MAGIC: &[u8; 8] = b"GLBASE\x00\x02";
/// Nonce bytes: the kernel's nonce is a `u128` (`promote_plan::pick_nonce`, `owner_of`).
pub const NONCE_LEN: usize = 16;
/// The fixed part of the trailer: magic, nonce, seq, inc and the volume's length.
const FIXED_LEN: usize = MAGIC.len() + NONCE_LEN + 8 + 16 + 2;

pub type Nonce = u128;

/// The snapshot a base was promoted from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Source {
    pub vol: String,
    pub inc: u128,
    pub seq: u64,
}

/// What a base's trailer says: which attempt wrote it, and from which snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Trailer {
    pub nonce: Nonce,
    pub source: Source,
}

/// The nonce a request id derives: `blake3("promote" || pool || n || request_id)` (first 128 bits), each part length-prefixed so no two requests
/// share bytes. `promote_plan::pick_nonce` chooses between it and a fresh one: a caller that retries after a crash with the same request id finds
/// its own base.
pub fn derived_nonce(pool: &str, base_name: &str, request_id: &str) -> Nonce {
    let mut h = blake3::Hasher::new();
    h.update(b"promote");
    for part in [pool, base_name, request_id] {
        h.update(&(part.len() as u64).to_be_bytes());
        h.update(part.as_bytes());
    }
    let mut n = [0u8; NONCE_LEN];
    n.copy_from_slice(&h.finalize().as_bytes()[..NONCE_LEN]);
    u128::from_be_bytes(n)
}

/// `manifest` + source + nonce + magic. A volume name longer than a `u16` is cut by the caller's own name validation long before this.
pub fn attach(manifest: &[u8], nonce: &Nonce, source: &Source) -> Vec<u8> {
    let mut out = Vec::with_capacity(manifest.len() + FIXED_LEN + source.vol.len());
    out.extend_from_slice(manifest);
    out.extend_from_slice(source.vol.as_bytes());
    out.extend_from_slice(&(source.vol.len() as u16).to_be_bytes());
    out.extend_from_slice(&source.inc.to_be_bytes());
    out.extend_from_slice(&source.seq.to_be_bytes());
    out.extend_from_slice(&nonce.to_be_bytes());
    out.extend_from_slice(MAGIC);
    out
}

/// The manifest bytes and the trailer, if the object ends in one (a base blessed or written before it has none).
pub fn split(bytes: &[u8]) -> (&[u8], Option<Trailer>) {
    if bytes.len() < FIXED_LEN || !bytes.ends_with(MAGIC) {
        return (bytes, None);
    }
    let tail = bytes.len() - MAGIC.len();
    let n = tail - NONCE_LEN;
    let s = n - 8;
    let i = s - 16;
    let l = i - 2;
    let vol_len = u16::from_be_bytes([bytes[l], bytes[l + 1]]) as usize;
    if l < vol_len {
        return (bytes, None);
    }
    let Ok(vol) = std::str::from_utf8(&bytes[l - vol_len..l]) else { return (bytes, None) };
    let nonce = u128::from_be_bytes(bytes[n..tail].try_into().expect("16 bytes"));
    let seq = u64::from_be_bytes(bytes[s..n].try_into().expect("8 bytes"));
    let inc = u128::from_be_bytes(bytes[i..s].try_into().expect("16 bytes"));
    (&bytes[..l - vol_len], Some(Trailer { nonce, source: Source { vol: vol.to_string(), inc, seq } }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_trailer_round_trips_and_a_plain_manifest_has_none() {
        let n = derived_nonce("pool", "img", "r1");
        let src = Source { vol: "vm/1".to_string(), inc: 0x7e57, seq: 9 };
        let with = attach(b"manifest-bytes", &n, &src);
        assert_eq!(split(&with), (&b"manifest-bytes"[..], Some(Trailer { nonce: n, source: src })));
        assert_eq!(split(b"manifest-bytes"), (&b"manifest-bytes"[..], None));
        assert_eq!(split(b""), (&b""[..], None));
    }

    /// The source is the snapshot's own (vol, inc, seq), never defaulted: two sources give two trailers, and the empty name and the zero inc survive.
    #[test]
    fn the_trailer_names_the_snapshot_it_was_promoted_from() {
        let n = 5u128;
        for src in [Source { vol: String::new(), inc: 0, seq: 0 }, Source { vol: "a".into(), inc: u128::MAX, seq: u64::MAX }, Source { vol: "é".into(), inc: 1, seq: 2 }] {
            let bytes = attach(b"m", &n, &src);
            let (m, t) = split(&bytes);
            assert_eq!(m, b"m");
            assert_eq!(t.expect("a trailer").source, src);
        }
        assert_ne!(attach(b"m", &n, &Source { vol: "a".into(), inc: 1, seq: 1 }), attach(b"m", &n, &Source { vol: "a".into(), inc: 2, seq: 1 }));
    }

    #[test]
    fn the_nonce_is_a_function_of_the_request_and_nothing_else() {
        assert_eq!(derived_nonce("p", "n", "r"), derived_nonce("p", "n", "r"));
        assert_ne!(derived_nonce("p", "n", "r"), derived_nonce("p", "n", "s"));
        assert_ne!(derived_nonce("p", "n", "r"), derived_nonce("p", "m", "r"));
        assert_ne!(derived_nonce("ab", "c", "r"), derived_nonce("a", "bc", "r"), "parts are length-prefixed");
    }
}
