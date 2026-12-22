//! Which manifest bytes a node accepts and which manifests it writes, as validators proven with Verus, called verbatim by `glidefs`'s
//! `VolumeManifest::{serialize, deserialize}` (a manifest comes from the store: any writer, or a damaged object whose CRC still matches).
//!
//! * [`chunk_size_fits`]: a manifest is written only when its chunk size fits the `u32` the format stores (the writer used to truncate it).
//!   [`thm_a_written_chunk_size_reads_back`]: a size that fits reads back as itself.
//! * [`chunk_admit`]: the decoder accepts a chunk entry only when its index is strictly greater than the previous entry's (the writer emits
//!   them in index order from a `BTreeMap`). [`thm_admitted_chunk_entries_are_distinct_and_ordered`]: entries all admitted are strictly
//!   ascending, so none overwrites another (a duplicate used to replace an earlier pack list silently). Completeness:
//!   [`lemma_a_written_chunk_list_is_admitted`].
//! * [`crc_admits`]: the decoder reads a manifest only when its bytes have the checksum its writer appended. A copy of a stored manifest goes
//!   through that decoder (`glidefs`'s `VerifiedManifest`), so a damaged object is never written under another name
//!   ([`thm_a_damaged_manifest_is_refused`]). Completeness: [`lemma_a_written_manifest_passes_its_checksum`].
//! * [`exact_end`]: the decoder accepts the body only when its trailers end exactly where the CRC begins: bytes between are refused, not
//!   ignored. Completeness: a written manifest ends exactly there ([`lemma_a_written_manifest_ends_at_the_crc`]).
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red): `mut_new7_today` (any chunk size is written), `mut_new8_today`
//! (every chunk index is admitted and trailing bytes are ignored), `mut_manifest_crc_unchecked` (any checksum is admitted).

use vstd::prelude::*;

verus! {

pub open spec fn fits_spec(chunk_size: u64) -> bool {
    cfg!(feature = "mut_new7_today") || (chunk_size != 0 && chunk_size <= 0xFFFF_FFFFu64)
}

pub fn chunk_size_fits(chunk_size: u64) -> (b: bool)
    ensures
        b == fits_spec(chunk_size),
{
    cfg!(feature = "mut_new7_today") || (chunk_size != 0 && chunk_size <= 0xFFFF_FFFFu64)
}

/// NEW-7: a chunk size the writer accepts reads back as itself, and is never the zero the reader refuses.
pub proof fn thm_a_written_chunk_size_reads_back(chunk_size: u64)
    requires
        fits_spec(chunk_size),
    ensures
        (chunk_size as u32) as u64 == chunk_size,
        chunk_size != 0,
{
}

/// Completeness partner of [`chunk_size_fits`]: every chunk size the format holds (non-zero, within a `u32`, the default 128 MiB included) is
/// written; the writer refuses only what it would have truncated.
pub proof fn lemma_every_size_the_format_holds_is_written(chunk_size: u64)
    requires
        chunk_size != 0,
        chunk_size <= 0xFFFF_FFFFu64,
    ensures
        fits_spec(chunk_size),
{
}

pub open spec fn admit_spec(prev: Option<u32>, idx: u32) -> bool {
    cfg!(feature = "mut_new8_today") || prev is None || idx > prev->0
}

pub fn chunk_admit(prev: Option<u32>, idx: u32) -> (b: bool)
    ensures
        b == admit_spec(prev, idx),
{
    if cfg!(feature = "mut_new8_today") {
        return true;
    }
    match prev {
        None => true,
        Some(p) => idx > p,
    }
}

/// Every entry admitted, in order, starting from `prev`.
pub open spec fn all_admitted(prev: Option<u32>, s: Seq<u32>) -> bool
    decreases s.len(),
{
    if s.len() == 0 {
        true
    } else {
        admit_spec(prev, s[0]) && all_admitted(Some(s[0]), s.skip(1))
    }
}

proof fn lemma_admitted_ascends(prev: Option<u32>, s: Seq<u32>)
    requires
        all_admitted(prev, s),
        !cfg!(feature = "mut_new8_today"),
    ensures
        forall|i: int| 0 <= i < s.len() && prev is Some ==> (#[trigger] s[i]) > prev->0,
        forall|i: int, j: int| 0 <= i < j < s.len() ==> (#[trigger] s[i]) < (#[trigger] s[j]),
    decreases s.len(),
{
    if s.len() > 0 {
        let t = s.skip(1);
        lemma_admitted_ascends(Some(s[0]), t);
        assert forall|i: int| 0 <= i < s.len() && prev is Some implies (#[trigger] s[i]) > prev->0 by {
            if i > 0 {
                assert(s[i] == t[i - 1]);
                assert(t[i - 1] > s[0]);
            }
        }
        assert forall|i: int, j: int| 0 <= i < j < s.len() implies (#[trigger] s[i]) < (#[trigger] s[j]) by {
            if i == 0 {
                assert(s[j] == t[j - 1]);
            } else {
                assert(s[i] == t[i - 1]);
                assert(s[j] == t[j - 1]);
            }
        }
    }
}

/// NEW-8: the chunk entries a decoder admitted are strictly ascending, so no entry overwrote another.
pub proof fn thm_admitted_chunk_entries_are_distinct_and_ordered(s: Seq<u32>)
    requires
        all_admitted(None, s),
    ensures
        forall|i: int, j: int| 0 <= i < j < s.len() ==> (#[trigger] s[i]) != (#[trigger] s[j]),
{
    lemma_admitted_ascends(None, s);
}

proof fn lemma_ascending_is_admitted(prev: Option<u32>, s: Seq<u32>)
    requires
        forall|i: int| 0 <= i < s.len() && prev is Some ==> (#[trigger] s[i]) > prev->0,
        forall|i: int, j: int| 0 <= i < j < s.len() ==> (#[trigger] s[i]) < (#[trigger] s[j]),
    ensures
        all_admitted(prev, s),
    decreases s.len(),
{
    if s.len() > 0 {
        let t = s.skip(1);
        assert forall|i: int| 0 <= i < t.len() implies (#[trigger] t[i]) > s[0] by {
            assert(t[i] == s[i + 1]);
        }
        assert forall|i: int, j: int| 0 <= i < j < t.len() implies (#[trigger] t[i]) < (#[trigger] t[j]) by {
            assert(t[i] == s[i + 1]);
            assert(t[j] == s[j + 1]);
        }
        lemma_ascending_is_admitted(Some(s[0]), t);
    }
}

/// Completeness: the entries a writer emits (strictly ascending, from a `BTreeMap`) are all admitted: the validator refuses only what no writer
/// produces.
pub proof fn lemma_a_written_chunk_list_is_admitted(s: Seq<u32>)
    requires
        forall|i: int, j: int| 0 <= i < j < s.len() ==> (#[trigger] s[i]) < (#[trigger] s[j]),
    ensures
        all_admitted(None, s),
{
    lemma_ascending_is_admitted(None, s);
}

pub open spec fn crc_admits_spec(stored: u32, computed: u32) -> bool {
    cfg!(feature = "mut_manifest_crc_unchecked") || stored == computed
}

pub fn crc_admits(stored: u32, computed: u32) -> (b: bool)
    ensures
        b == crc_admits_spec(stored, computed),
{
    cfg!(feature = "mut_manifest_crc_unchecked") || stored == computed
}

/// Bytes whose checksum is not the one stored with them are refused.
pub proof fn thm_a_damaged_manifest_is_refused(stored: u32, computed: u32)
    requires
        stored != computed,
    ensures
        !crc_admits_spec(stored, computed),
{
}

/// Completeness partner of [`crc_admits`]: the bytes the writer checksummed, unchanged, are admitted.
pub proof fn lemma_a_written_manifest_passes_its_checksum(crc: u32)
    ensures
        crc_admits_spec(crc, crc),
{
}

pub open spec fn exact_end_spec(pos: usize, crc_offset: usize) -> bool {
    cfg!(feature = "mut_new8_today") || pos == crc_offset
}

pub fn exact_end(pos: usize, crc_offset: usize) -> (b: bool)
    ensures
        b == exact_end_spec(pos, crc_offset),
{
    cfg!(feature = "mut_new8_today") || pos == crc_offset
}

/// Completeness partner of [`exact_end`]: a manifest the writer produced has its trailers end exactly at the CRC, and is accepted.
pub proof fn lemma_a_written_manifest_ends_at_the_crc(end: usize)
    ensures
        exact_end_spec(end, end),
{
}

/// NEW-8: bytes between the last trailer and the CRC refuse the manifest.
pub proof fn thm_trailing_bytes_are_refused(pos: usize, crc_offset: usize)
    requires
        pos < crc_offset,
    ensures
        !exact_end_spec(pos, crc_offset),
{
}

} // verus!

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_chunk_size_the_format_cannot_hold_is_refused() {
        assert!(chunk_size_fits(128 * 1024 * 1024));
        assert!(chunk_size_fits(u64::from(u32::MAX)));
        assert!(!chunk_size_fits(u64::from(u32::MAX) + 1));
        assert!(!chunk_size_fits(0));
    }

    #[test]
    fn a_duplicate_or_unordered_chunk_entry_is_refused_and_trailing_bytes_too() {
        assert!(chunk_admit(None, 0));
        assert!(chunk_admit(Some(3), 4));
        assert!(!chunk_admit(Some(3), 3));
        assert!(!chunk_admit(Some(3), 2));
        assert!(exact_end(100, 100));
        assert!(!exact_end(96, 100));
        assert!(crc_admits(7, 7));
        assert!(!crc_admits(7, 6));
    }
}
