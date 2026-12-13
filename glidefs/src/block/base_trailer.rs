//! The trailer of a promoted base (DESIGN-v5.1 s6.6): the snapshot's manifest bytes, then the attempt nonce and an 8-byte magic. The nonce says which
//! attempt wrote the base, so only that attempt indexes or deletes it while it is Creating (`promote_plan`); the manifest decoder refuses trailing
//! bytes (`manifest_decode::exact_end`), so [`split`] takes the trailer off before any decoder sees the object: `ContentStore::get_manifest` does,
//! and every reader of a base goes through it. A manifest ends in its CRC32; the 8-byte magic makes a manifest that ends in it a 2^-64 event.

/// The magic that ends a trailered base.
pub const MAGIC: &[u8; 8] = b"GLBASE\x00\x01";
/// Nonce bytes: the kernel's nonce is a `u128` (`promote_plan::pick_nonce`, `owner_of`).
pub const NONCE_LEN: usize = 16;
pub const TRAILER_LEN: usize = NONCE_LEN + MAGIC.len();

pub type Nonce = u128;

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

/// The magic that opens a bless's claim on a base name (`promote_base::Slot::Claimed`).
pub const CLAIM_MAGIC: &[u8; 8] = b"GLCLAIM\x01";
/// A claim is the magic and the scratch token: no manifest is this short, so a HEAD's size tells a claim from a base (`is_claim_size`).
pub const CLAIM_LEN: usize = CLAIM_MAGIC.len() + 8;

/// The placeholder a bless PUTs at `bases/{name}` before it uploads anything: its scratch token, so the version a bless publishes over, and the one
/// the collector deletes, name the bless that holds the name. Not a manifest: every reader of a base goes through `ContentStore::get_manifest`, which
/// answers "no base" for it.
pub fn claim_bytes(token: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(CLAIM_LEN);
    out.extend_from_slice(CLAIM_MAGIC);
    out.extend_from_slice(&token.to_be_bytes());
    out
}

/// The scratch token of a claim, `None` for anything else (a manifest, a trailered base).
pub fn claim_token(bytes: &[u8]) -> Option<u64> {
    if bytes.len() != CLAIM_LEN || !bytes.starts_with(CLAIM_MAGIC) {
        return None;
    }
    Some(u64::from_be_bytes(bytes[CLAIM_MAGIC.len()..].try_into().ok()?))
}

/// An object this size may be a claim: a HEAD that finds another size need not read the object.
pub fn is_claim_size(size: usize) -> bool {
    size == CLAIM_LEN
}

/// `manifest` + nonce + magic.
pub fn attach(manifest: &[u8], nonce: &Nonce) -> Vec<u8> {
    let mut out = Vec::with_capacity(manifest.len() + TRAILER_LEN);
    out.extend_from_slice(manifest);
    out.extend_from_slice(&nonce.to_be_bytes());
    out.extend_from_slice(MAGIC);
    out
}

/// The manifest bytes and the nonce, if the object ends in the trailer (a base blessed or written before it has none).
pub fn split(bytes: &[u8]) -> (&[u8], Option<Nonce>) {
    if bytes.len() < TRAILER_LEN || !bytes.ends_with(MAGIC) {
        return (bytes, None);
    }
    let at = bytes.len() - TRAILER_LEN;
    let mut nonce = [0u8; NONCE_LEN];
    nonce.copy_from_slice(&bytes[at..at + NONCE_LEN]);
    (&bytes[..at], Some(u128::from_be_bytes(nonce)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_trailer_round_trips_and_a_plain_manifest_has_none() {
        let n = derived_nonce("pool", "img", "r1");
        let with = attach(b"manifest-bytes", &n);
        assert_eq!(split(&with), (&b"manifest-bytes"[..], Some(n)));
        assert_eq!(split(b"manifest-bytes"), (&b"manifest-bytes"[..], None));
        assert_eq!(split(b""), (&b""[..], None));
    }

    #[test]
    fn a_claim_round_trips_and_nothing_else_is_one() {
        assert_eq!(claim_token(&claim_bytes(0xAB_CDEF_0123)), Some(0xAB_CDEF_0123));
        assert_eq!(claim_token(b"GLCLAIM\x01"), None);
        assert_eq!(claim_token(&attach(b"manifest-bytes", &7)), None);
        assert_eq!(claim_token(&[0u8; CLAIM_LEN]), None);
        assert!(is_claim_size(claim_bytes(1).len()));
    }

    #[test]
    fn the_nonce_is_a_function_of_the_request_and_nothing_else() {
        assert_eq!(derived_nonce("p", "n", "r"), derived_nonce("p", "n", "r"));
        assert_ne!(derived_nonce("p", "n", "r"), derived_nonce("p", "n", "s"));
        assert_ne!(derived_nonce("p", "n", "r"), derived_nonce("p", "m", "r"));
        assert_ne!(derived_nonce("ab", "c", "r"), derived_nonce("a", "bc", "r"), "parts are length-prefixed");
    }
}
