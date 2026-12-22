//! Which pack indexes a node accepts, as a validator proven with Verus and called verbatim by `glidefs`'s `block::pack::parse_pack_index` for
//! every entry it decodes (a pack's index comes from the store: a suffix read of an object any writer or a damaged store could have produced).
//!
//! A pack writer (`assemble_pack`, `stream_pack_to_writer`) sorts its blocks by chunk offset and lays their data end to end after the 16-byte
//! header: entry `i`'s data starts where entry `i-1`'s ends. A reader finds a block by binary search on the chunk offset
//! (`lookup_block_in_index`) and then reads `[offset, offset + comp_length)`. An index that is out of order, or whose ranges overlap, start
//! inside the header or wrap a `u32`, is not one a writer made: a binary search over it misses a block it names (read as zeros) or serves
//! another block's bytes.
//!
//! * [`admit`]: the step over one entry. It accepts the entry only when its chunk offset is strictly greater than the previous entry's, its data
//!   starts exactly where the previous one ended (the first at [`HEADER_SIZE`]) and its end fits a `u32`.
//! * [`thm_an_admitted_index_is_ordered_and_tiles_the_data`]: an index every entry of which was admitted has strictly ascending chunk offsets
//!   and pairwise disjoint data ranges, in order, none before the header.
//! * [`lemma_a_written_index_is_admitted`] (the completeness partner: the validator refuses only what no writer produces): an index with
//!   strictly ascending chunk offsets, data laid end to end from the header and ending within a `u32` is admitted whole.
//!
//! Before any entry is read the footer as a whole is believed or not ([`footer_verdict`]): the pack's writer stores a BLAKE3-128 of the index and
//! trailer in front of the index, and a footer whose bytes do not hash to it is damaged, however well its entries pass [`admit`] (one flipped bit
//! of a chunk offset leaves an ordered, tiling index that no longer names a flushed block, which then reads as zeros).
//! * [`thm_a_believed_footer_is_the_one_its_writer_summed`]; completeness: [`lemma_a_written_footer_is_believed`].
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red): `mut_p1_today`, every entry is admitted, as `parse_pack_index` did;
//! `mut_index_unchecked`, every footer is believed, as before the checksum
//! (`block::pack::tests::every_flipped_bit_of_a_pack_footer_is_refused`).

use vstd::prelude::*;

verus! {

/// What a reader does with a pack's footer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Footer {
    Believe,
    /// Written by another format (there is no second reader).
    OtherFormat,
    /// The bytes are not the ones the writer summed.
    Damaged,
}

pub open spec fn footer_spec(version: u16, stored: u128, computed: u128) -> Footer {
    if version != crate::pack_layout::VERSION {
        Footer::OtherFormat
    } else if stored == computed || cfg!(feature = "mut_index_unchecked") {
        Footer::Believe
    } else {
        Footer::Damaged
    }
}

/// `version` is the trailer's, `stored` the sum in front of the index, `computed` the sum of the index and trailer as read.
pub fn footer_verdict(version: u16, stored: u128, computed: u128) -> (v: Footer)
    ensures
        v == footer_spec(version, stored, computed),
{
    if version != crate::pack_layout::VERSION {
        Footer::OtherFormat
    } else if stored == computed || cfg!(feature = "mut_index_unchecked") {
        Footer::Believe
    } else {
        Footer::Damaged
    }
}

pub proof fn thm_a_believed_footer_is_the_one_its_writer_summed(version: u16, stored: u128, computed: u128)
    requires
        footer_spec(version, stored, computed) == Footer::Believe,
    ensures
        version == crate::pack_layout::VERSION,
        stored == computed,
{
}

/// Completeness partner: a footer read back as written is believed.
pub proof fn lemma_a_written_footer_is_believed(sum: u128)
    ensures
        footer_spec(crate::pack_layout::VERSION, sum, sum) == Footer::Believe,
{
}

/// The pack header's size: where the first block's data starts.
pub const HEADER_SIZE: u64 = 16;

/// What the walk over an index has seen: where the next entry's data must start and the last chunk offset.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Walk {
    pub next: u64,
    pub prev: Option<u32>,
}

pub open spec fn start_spec() -> Walk {
    Walk { next: 16, prev: None }
}

pub fn start() -> (w: Walk)
    ensures
        w == start_spec(),
{
    Walk { next: HEADER_SIZE, prev: None }
}

pub open spec fn admit_spec(w: Walk, chunk_offset: u32, offset: u32, comp_length: u32) -> Option<Walk> {
    if cfg!(feature = "mut_p1_today") {
        Some(Walk { next: (offset as int + comp_length as int) as u64, prev: Some(chunk_offset) })
    } else if w.prev is Some && chunk_offset <= w.prev->0 {
        None
    } else if offset as u64 != w.next {
        None
    } else if offset as u64 + comp_length as u64 > 0xFFFF_FFFFu64 {
        None
    } else {
        Some(Walk { next: (offset as int + comp_length as int) as u64, prev: Some(chunk_offset) })
    }
}

#[allow(clippy::collapsible_if)] // verus! exec code: Verus has no let chains
pub fn admit(w: Walk, chunk_offset: u32, offset: u32, comp_length: u32) -> (r: Option<Walk>)
    ensures
        r == admit_spec(w, chunk_offset, offset, comp_length),
{
    let end = offset as u64 + comp_length as u64;
    if cfg!(feature = "mut_p1_today") {
        return Some(Walk { next: end, prev: Some(chunk_offset) });
    }
    if let Some(p) = w.prev {
        if chunk_offset <= p {
            return None;
        }
    }
    if offset as u64 != w.next {
        return None;
    }
    if end > 0xFFFF_FFFFu64 {
        return None;
    }
    Some(Walk { next: end, prev: Some(chunk_offset) })
}

/// An entry as `(chunk_offset, offset, comp_length)`.
pub type Entry = (u32, u32, u32);

/// The walk over a whole index: `None` as soon as one entry is refused.
pub open spec fn walk_all(w: Walk, s: Seq<Entry>) -> Option<Walk>
    decreases s.len(),
{
    if s.len() == 0 {
        Some(w)
    } else {
        match admit_spec(w, s[0].0, s[0].1, s[0].2) {
            None => None,
            Some(w2) => walk_all(w2, s.skip(1)),
        }
    }
}

/// The entries of `s` are ordered and tile the data from `w.next`.
pub open spec fn ordered_and_tiled(w: Walk, s: Seq<Entry>) -> bool {
    &&& forall|i: int| 0 <= i < s.len() ==> (#[trigger] s[i]).1 as u64 >= w.next
    &&& forall|i: int| 0 <= i < s.len() && w.prev is Some ==> (#[trigger] s[i]).0 > w.prev->0
    &&& forall|i: int, j: int| 0 <= i < j < s.len() ==> (#[trigger] s[i]).0 < (#[trigger] s[j]).0 && s[i].1 as u64 + s[i].2 as u64 <= s[j].1 as u64
    &&& forall|i: int| 0 <= i < s.len() ==> (#[trigger] s[i]).1 as u64 + s[i].2 as u64 <= 0xFFFF_FFFFu64
}

proof fn lemma_walk_ordered(w: Walk, s: Seq<Entry>)
    requires
        walk_all(w, s) is Some,
    ensures
        ordered_and_tiled(w, s),
    decreases s.len(),
{
    if s.len() > 0 {
        let w2 = admit_spec(w, s[0].0, s[0].1, s[0].2)->0;
        lemma_walk_ordered(w2, s.skip(1));
        let t = s.skip(1);
        assert forall|i: int| 0 <= i < s.len() implies (#[trigger] s[i]).1 as u64 >= w.next by {
            if i > 0 {
                assert(s[i] == t[i - 1]);
            }
        }
        assert forall|i: int| 0 <= i < s.len() && w.prev is Some implies (#[trigger] s[i]).0 > w.prev->0 by {
            if i > 0 {
                assert(s[i] == t[i - 1]);
            }
        }
        assert forall|i: int, j: int| 0 <= i < j < s.len() implies (#[trigger] s[i]).0 < (#[trigger] s[j]).0 && s[i].1 as u64 + s[i].2 as u64 <= s[j].1 as u64 by {
            if i == 0 {
                assert(s[j] == t[j - 1]);
            } else {
                assert(s[i] == t[i - 1]);
                assert(s[j] == t[j - 1]);
            }
        }
        assert forall|i: int| 0 <= i < s.len() implies (#[trigger] s[i]).1 as u64 + s[i].2 as u64 <= 0xFFFF_FFFFu64 by {
            if i > 0 {
                assert(s[i] == t[i - 1]);
            }
        }
    }
}

/// P-1: an index every entry of which `admit` accepted has strictly ascending chunk offsets and pairwise disjoint data ranges in order,
/// none starting before the header and none past a `u32`.
pub proof fn thm_an_admitted_index_is_ordered_and_tiles_the_data(s: Seq<Entry>)
    requires
        walk_all(start_spec(), s) is Some,
    ensures
        forall|i: int| 0 <= i < s.len() ==> (#[trigger] s[i]).1 as u64 >= HEADER_SIZE,
        forall|i: int, j: int| 0 <= i < j < s.len() ==> (#[trigger] s[i]).0 < (#[trigger] s[j]).0 && s[i].1 as u64 + s[i].2 as u64 <= s[j].1 as u64,
        forall|i: int| 0 <= i < s.len() ==> (#[trigger] s[i]).1 as u64 + s[i].2 as u64 <= 0xFFFF_FFFFu64,
{
    lemma_walk_ordered(start_spec(), s);
}

/// What a writer produces: ascending chunk offsets, data end to end from `w.next`, ending within a `u32`.
pub open spec fn written(w: Walk, s: Seq<Entry>) -> bool {
    &&& s.len() > 0 ==> s[0].1 as u64 == w.next
    &&& forall|i: int| 0 <= i < s.len() && w.prev is Some ==> (#[trigger] s[i]).0 > w.prev->0
    &&& forall|i: int, j: int| 0 <= i < j < s.len() ==> (#[trigger] s[i]).0 < (#[trigger] s[j]).0
    &&& forall|i: int| 0 <= i && i + 1 < s.len() ==> (#[trigger] s[i + 1]).1 as u64 == s[i].1 as u64 + s[i].2 as u64
    &&& forall|i: int| 0 <= i < s.len() ==> (#[trigger] s[i]).1 as u64 + s[i].2 as u64 <= 0xFFFF_FFFFu64
}

proof fn lemma_written_walks(w: Walk, s: Seq<Entry>)
    requires
        written(w, s),
    ensures
        walk_all(w, s) is Some,
    decreases s.len(),
{
    if s.len() > 0 {
        let w2 = admit_spec(w, s[0].0, s[0].1, s[0].2)->0;
        assert(admit_spec(w, s[0].0, s[0].1, s[0].2) is Some);
        let t = s.skip(1);
        assert forall|i: int| 0 <= i < t.len() && w2.prev is Some implies (#[trigger] t[i]).0 > w2.prev->0 by {
            assert(t[i] == s[i + 1]);
            assert(s[0].0 < s[i + 1].0);
        }
        assert forall|i: int, j: int| 0 <= i < j < t.len() implies (#[trigger] t[i]).0 < (#[trigger] t[j]).0 by {
            assert(t[i] == s[i + 1]);
            assert(t[j] == s[j + 1]);
        }
        assert forall|i: int| 0 <= i && i + 1 < t.len() implies (#[trigger] t[i + 1]).1 as u64 == t[i].1 as u64 + t[i].2 as u64 by {
            assert(t[i] == s[i + 1]);
            assert(t[i + 1] == s[i + 2]);
        }
        assert forall|i: int| 0 <= i < t.len() implies (#[trigger] t[i]).1 as u64 + t[i].2 as u64 <= 0xFFFF_FFFFu64 by {
            assert(t[i] == s[i + 1]);
        }
        if t.len() > 0 {
            assert(t[0] == s[1]);
        }
        lemma_written_walks(w2, t);
    }
}

/// Completeness partner of [`admit`]: an index a writer produced (ascending chunk offsets, data end to end from the header, within a `u32`)
/// is admitted whole: the validator refuses only what no writer makes.
pub proof fn lemma_a_written_index_is_admitted(s: Seq<Entry>)
    requires
        written(start_spec(), s),
    ensures
        walk_all(start_spec(), s) is Some,
{
    lemma_written_walks(start_spec(), s);
}

} // verus!

#[cfg(test)]
mod tests {
    use super::*;

    fn walk(entries: &[(u32, u32, u32)]) -> Option<Walk> {
        let mut w = start();
        for &(co, off, len) in entries {
            w = admit(w, co, off, len)?;
        }
        Some(w)
    }

    #[test]
    fn a_written_index_is_admitted() {
        assert!(walk(&[]).is_some());
        assert!(walk(&[(0, 16, 100), (4096, 116, 0), (8192, 116, 50)]).is_some());
    }

    #[test]
    fn an_index_no_writer_produces_is_refused() {
        // Out of order, equal chunk offsets.
        assert!(walk(&[(4096, 16, 10), (0, 26, 10)]).is_none());
        assert!(walk(&[(0, 16, 10), (0, 26, 10)]).is_none());
        // Data starting inside the header, a gap, an overlap.
        assert!(walk(&[(0, 8, 10)]).is_none());
        assert!(walk(&[(0, 16, 10), (4096, 30, 10)]).is_none());
        assert!(walk(&[(0, 16, 10), (4096, 20, 10)]).is_none());
        // An end past a u32.
        assert!(walk(&[(0, 16, u32::MAX)]).is_none());
    }
}
