//! Whether the bytes read for an OCI layer blob are the layer its manifest names, as a pure function proven with Verus. A registry (and the
//! network below it) is untrusted, and a decoder may stop before the blob ends (the first member of a gzip blob of several ends with its own
//! trailer), so nothing made from a blob may be published or stored until [`blob_verdict`] answers [`Blob::Accept`]. `oci::pull` is the caller:
//! it hashes and counts every compressed byte it reads, reads to the blob's end and asks here.
//!
//! `Accept` exactly when the end of the blob was reached, the count is the manifest's size and the computed digest is the manifest's. The
//! "exactly" is both halves: nothing else is accepted, and (liveness, the validator's completeness) the blob the manifest names, read to its end,
//! is never refused.
//!
//! Mutation (`scripts/verify-kernels.sh --features mut_oci12_today` must go red): `mut_oci12_today` accepts whatever was read, as before this
//! kernel, when the digest was checked only if the decoder happened to read the stream to its end (`kernels/tests/layer_blob.rs`).

use vstd::prelude::*;

use crate::oci_blobs::digest_equal;

verus! {

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Blob {
    Accept,
    /// The blob was not read to its end.
    Unread,
    /// Not the number of bytes the manifest states.
    WrongSize,
    /// The bytes read do not hash to the manifest's digest.
    WrongDigest,
}

/// The bytes read are the blob the manifest names.
pub open spec fn is_the_named_blob(at_end: bool, read: u64, declared: i64, computed: Seq<u8>, named: Seq<u8>) -> bool {
    at_end && read as int == declared as int && computed == named
}

/// `at_end`: the source answered end-of-stream. `read`: compressed bytes read. `declared`: the manifest descriptor's size. `computed` and
/// `named`: the digest of the bytes read and the descriptor's, both as `sha256:{hex}`.
pub fn blob_verdict(at_end: bool, read: u64, declared: i64, computed: &[u8], named: &[u8]) -> (v: Blob)
    ensures
        v == Blob::Accept <==> is_the_named_blob(at_end, read, declared, computed@, named@),
        v == Blob::Unread ==> !at_end,
        v == Blob::WrongSize ==> read as int != declared as int,
        v == Blob::WrongDigest ==> computed@ != named@,
{
    if cfg!(feature = "mut_oci12_today") {
        return Blob::Accept;
    }
    if !at_end {
        Blob::Unread
    } else if declared < 0 || read != declared as u64 {
        Blob::WrongSize
    } else if !digest_equal(computed, named) {
        Blob::WrongDigest
    } else {
        Blob::Accept
    }
}

} // verus!
