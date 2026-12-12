//! The bytes of a GLPK pack and of its content id, as one definition proven with Verus. `glidefs`'s `block::pack` calls it from both upload
//! paths (`assemble_pack`, the small one, and `stream_pack_to_writer`, the multipart one) and from `content_pack_id`.
//!
//! * Domain separation (s3.3): a pack's content id is the BLAKE3 of [`cid_domain`] (the magic and the format version) followed by the blocks.
//!   [`thm_cids_of_different_format_versions_never_collide`]: for two different versions the byte strings that are hashed differ, whatever the
//!   blocks, so a layout change can never name a key an older layout already wrote. (The id is a truncated hash of those bytes: the theorem is
//!   that the inputs never coincide, not a statement about the hash.)
//! * One layout (s3.3): [`header`], [`entry`] and [`trailer`] are the only code that writes a pack's non-block bytes, and each `ensures` its
//!   bytes equal the spec. A pack is the pieces `[header, block data in index order.., entry bytes in index order.., trailer]` ([`plan`]).
//!   [`thm_the_small_and_multipart_images_are_one_image`]: the small path appends the plan's pieces into one buffer; the multipart path writes
//!   them in order to an upload whose parts cut that stream anywhere (a part is a run of consecutive pieces' bytes, [`cat`]); every cut gives
//!   the same bytes as the one buffer. What stays outside the proof is the loop that hands the pieces to the kernel in index order (production code,
//!   pinned byte for byte by `block::pack::tests::the_small_and_the_multipart_path_write_the_same_object`).
//!
//! Mutations (each must go red in Verus and in the named production test):
//! * `mut_cid_no_domain`: the domain ignores the version; Verus red on `thm_cids_of_different_format_versions_never_collide`;
//!   `block::pack::tests::a_content_id_is_domain_separated_by_the_pack_format_version`.
//! * `mut_pack_trailer_diverges`: the trailer's reserved bytes are not zero; Verus red on `trailer`'s `ensures`;
//!   `block::pack::tests::the_small_and_the_multipart_path_write_the_same_object`.

use vstd::prelude::*;

verus! {

/// The pack magic.
pub const MAGIC: [u8; 4] = [0x47, 0x4C, 0x50, 0x4B];
/// The trailer magic (`GLIX`).
pub const TRAILER_MAGIC: [u8; 4] = [0x47, 0x4C, 0x49, 0x58];
/// The format version this build writes.
pub const VERSION: u16 = 3;

pub open spec fn le16(x: u16) -> Seq<u8> {
    seq![(x % 256) as u8, (x / 256) as u8]
}

pub open spec fn le32(x: u32) -> Seq<u8> {
    seq![(x % 256) as u8, ((x / 256) % 256) as u8, ((x / 65536) % 256) as u8, (x / 16777216) as u8]
}

pub open spec fn magic_spec() -> Seq<u8> {
    seq![0x47u8, 0x4Cu8, 0x50u8, 0x4Bu8]
}

pub open spec fn trailer_magic_spec() -> Seq<u8> {
    seq![0x47u8, 0x4Cu8, 0x49u8, 0x58u8]
}

/// The bytes hashed before a pack's blocks: the magic and the format version.
pub open spec fn domain_spec(version: u16) -> Seq<u8> {
    if cfg!(feature = "mut_cid_no_domain") {
        seq![0u8, 0u8, 0u8, 0u8, 0u8, 0u8]
    } else {
        magic_spec() + le16(version)
    }
}

pub fn cid_domain(version: u16) -> (d: [u8; 6])
    ensures
        d@ == domain_spec(version),
{
    if cfg!(feature = "mut_cid_no_domain") {
        return [0, 0, 0, 0, 0, 0];
    }
    [0x47, 0x4C, 0x50, 0x4B, (version % 256) as u8, (version / 256) as u8]
}

proof fn lemma_le16_injective(x: u16, y: u16)
    requires
        le16(x) == le16(y),
    ensures
        x == y,
{
    assert(le16(x)[0] == le16(y)[0]);
    assert(le16(x)[1] == le16(y)[1]);
    assert(x == 256 * (x / 256) + x % 256) by (nonlinear_arith);
    assert(y == 256 * (y / 256) + y % 256) by (nonlinear_arith);
}

/// Domain separation: two format versions never hash the same bytes, whatever follows the domain.
pub proof fn thm_cids_of_different_format_versions_never_collide(v1: u16, v2: u16, body1: Seq<u8>, body2: Seq<u8>)
    requires
        v1 != v2,
    ensures
        domain_spec(v1) + body1 != domain_spec(v2) + body2,
{
    let a = domain_spec(v1) + body1;
    let b = domain_spec(v2) + body2;
    if a == b {
        assert(a[4] == b[4] && a[5] == b[5]);
        assert(le16(v1) == le16(v2)) by {
            assert(le16(v1)[0] == a[4]);
            assert(le16(v2)[0] == b[4]);
            assert(le16(v1)[1] == a[5]);
            assert(le16(v2)[1] == b[5]);
            assert(le16(v1) =~= le16(v2));
        }
        lemma_le16_injective(v1, v2);
    }
}

/// The 16-byte header: magic, version, block count, chunk size, 4 reserved zero bytes.
pub open spec fn header_spec(block_count: u16, chunk_size: u32) -> Seq<u8> {
    magic_spec() + le16(VERSION) + le16(block_count) + le32(chunk_size) + seq![0u8, 0u8, 0u8, 0u8]
}

pub fn header(block_count: u16, chunk_size: u32) -> (h: [u8; 16])
    ensures
        h@ == header_spec(block_count, chunk_size),
{
    [
        0x47, 0x4C, 0x50, 0x4B,
        (VERSION % 256) as u8, (VERSION / 256) as u8,
        (block_count % 256) as u8, (block_count / 256) as u8,
        (chunk_size % 256) as u8, ((chunk_size / 256) % 256) as u8, ((chunk_size / 65536) % 256) as u8, (chunk_size / 16777216) as u8,
        0, 0, 0, 0,
    ]
}

/// One 28-byte index entry: the block's hash, its chunk offset, its data offset and its compressed length.
pub open spec fn entry_spec(hash: Seq<u8>, chunk_offset: u32, offset: u32, comp_length: u32) -> Seq<u8> {
    hash + le32(chunk_offset) + le32(offset) + le32(comp_length)
}

pub fn entry(hash: &[u8; 16], chunk_offset: u32, offset: u32, comp_length: u32) -> (e: [u8; 28])
    ensures
        e@ == entry_spec(hash@, chunk_offset, offset, comp_length),
{
    [
        hash[0], hash[1], hash[2], hash[3], hash[4], hash[5], hash[6], hash[7],
        hash[8], hash[9], hash[10], hash[11], hash[12], hash[13], hash[14], hash[15],
        (chunk_offset % 256) as u8, ((chunk_offset / 256) % 256) as u8, ((chunk_offset / 65536) % 256) as u8, (chunk_offset / 16777216) as u8,
        (offset % 256) as u8, ((offset / 256) % 256) as u8, ((offset / 65536) % 256) as u8, (offset / 16777216) as u8,
        (comp_length % 256) as u8, ((comp_length / 256) % 256) as u8, ((comp_length / 65536) % 256) as u8, (comp_length / 16777216) as u8,
    ]
}

/// The 8-byte trailer: block count, 2 reserved zero bytes, the trailer magic.
pub open spec fn trailer_spec(block_count: u16) -> Seq<u8> {
    le16(block_count) + seq![0u8, 0u8] + trailer_magic_spec()
}

pub fn trailer(block_count: u16) -> (t: [u8; 8])
    ensures
        t@ == trailer_spec(block_count),
{
    let reserved: u8 = if cfg!(feature = "mut_pack_trailer_diverges") { 1 } else { 0 };
    [(block_count % 256) as u8, (block_count / 256) as u8, reserved, reserved, 0x47, 0x4C, 0x49, 0x58]
}

/// The pieces of a pack, in the order every path writes them: the header, each block's data, each index entry, the trailer.
pub open spec fn plan(block_count: u16, chunk_size: u32, data: Seq<Seq<u8>>, entries: Seq<Seq<u8>>) -> Seq<Seq<u8>> {
    seq![header_spec(block_count, chunk_size)] + data + entries + seq![trailer_spec(block_count)]
}

/// The bytes of a run of consecutive pieces.
pub open spec fn cat(parts: Seq<Seq<u8>>) -> Seq<u8>
    decreases parts.len(),
{
    if parts.len() == 0 {
        Seq::empty()
    } else {
        cat(parts.drop_last()) + parts.last()
    }
}

pub proof fn lemma_cat_append(a: Seq<Seq<u8>>, b: Seq<Seq<u8>>)
    ensures
        cat(a + b) == cat(a) + cat(b),
    decreases b.len(),
{
    if b.len() == 0 {
        assert(a + b =~= a);
        assert(cat(a) + cat(b) =~= cat(a));
    } else {
        let init = b.drop_last();
        assert((a + b).drop_last() =~= a + init);
        assert((a + b).last() == b.last());
        lemma_cat_append(a, init);
        assert(cat(a + b) =~= cat(a + init) + b.last());
        assert(cat(b) == cat(init) + b.last());
        assert(cat(a) + cat(b) =~= cat(a) + cat(init) + b.last());
    }
}

/// The small path's image is one buffer holding the plan's pieces in order. The multipart path's object is the plan's stream cut into
/// parts anywhere: whatever the cut between its first `k` pieces and the rest, the parts rejoin to the one buffer's bytes.
pub proof fn thm_the_small_and_multipart_images_are_one_image(plan: Seq<Seq<u8>>, k: int)
    requires
        0 <= k <= plan.len(),
    ensures
        cat(plan) == cat(plan.take(k)) + cat(plan.skip(k)),
{
    assert(plan =~= plan.take(k) + plan.skip(k));
    lemma_cat_append(plan.take(k), plan.skip(k));
}

} // verus!
