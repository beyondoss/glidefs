//! The key grammar (storage layout v5.1, s1): every object family GC and purge decide on, with one parser and one builder, proven with Verus.
//!
//! A key below the pool prefix `P` (`{db}/exports/{pool}`) is one of: a head `h/{h}/{vol}`, a spill `m/...` or a pack `p/{h}/{vol}/{inc}/{tok}/{seq}.{cid}`,
//! a snapshot `s/{h}/{vol}/{inc}/{seq}` with its tomb `.../{seq}.tomb`, the incarnation tomb `s/{h}/{vol}/{inc}.purged`, an owner marker
//! `so/{h}/{vol}/{inc}/{owner}/{seq}` (or `/closed`), `manifests/{rest}`, `chunks/{rest}`, a pass record `gc.pass/{collector}/{boot}/{pass}`,
//! `gc.lease` or `store.pair`. Below the database prefix `D`: an index entry `ix/{vol}/{inc}/{seq}` or an image `index/images/{name}.json`.
//! Anything else is `Foreign`: no kernel deletes or names it. Numbers are fixed-width and canonical (lowercase hex, zero-padded decimal), so a
//! key has exactly one text.
//!
//! * [`parse`] / [`build`]: `parse(p, d, build(p, d, k)) == k` for every valid key, and every key `parse` accepts is the text `build` builds
//!   ([`lemma_every_built_key_is_parsed`], [`thm_parse_is_canonical`]). So no two keys share a text ([`thm_key_grammar_disjoint`]): families,
//!   incarnations, tokens and slots never collide.
//! * [`purge_allowed`]: a purge deletes no pack, spill, chunk or snapshot object ([`thm_the_keys_a_purge_deletes_are_not_packs_or_snapshots`]),
//!   and still deletes every key it deleted before the new layout ([`thm_the_legacy_purge_keys_are_not_refused`]); it replaces
//!   `purge_gate::not_a_pack`.
//! * [`thm_no_volume_name_collides_with_a_family`]: a volume name that is no family's first segment is never read as a family. (The name rule
//!   is not applied to production names yet: it changes which names are admitted, so it comes with the layout.)
//!
//! Mutations (`scripts/verify-kernels.sh --features <m>` must go red; each is also red in `kernels/tests/key_grammar.rs`):
//! `mut_purge_gate_admits_packs`, `mut_purge_deletes_snapshot_object` (the gate), `mut_classify_ignores_suffix` (`.tomb` reads as a snapshot),
//! `mut_nonce_dropped_from_key` (two incarnations' keys read alike), `mut_inc_tomb_parses_as_snapshot`, `mut_purge_refuses_manifest` (the gate refuses a
//! manifest, which today's purge deletes).

use vstd::prelude::*;

verus! {

/// `r^e`.
pub open spec fn pw(r: int, e: nat) -> int
    decreases e,
{
    if e == 0 { 1 } else { r * pw(r, (e - 1) as nat) }
}

pub proof fn lemma_pw_pos(r: int, e: nat)
    requires r >= 1,
    ensures pw(r, e) >= 1,
    decreases e,
{
    if e > 0 {
        lemma_pw_pos(r, (e - 1) as nat);
        assert(pw(r, e) == r * pw(r, (e - 1) as nat));
        assert(r * pw(r, (e - 1) as nat) >= 1) by (nonlinear_arith)
            requires r >= 1, pw(r, (e - 1) as nat) >= 1;
    }
}

pub proof fn lemma_pw_mono(r: int, i: nat, j: nat)
    requires r >= 1, i <= j,
    ensures pw(r, i) <= pw(r, j),
    decreases j,
{
    if i < j {
        lemma_pw_mono(r, i, (j - 1) as nat);
        lemma_pw_pos(r, (j - 1) as nat);
        assert(pw(r, j) == r * pw(r, (j - 1) as nat));
        assert(r * pw(r, (j - 1) as nat) >= pw(r, (j - 1) as nat)) by (nonlinear_arith)
            requires r >= 1, pw(r, (j - 1) as nat) >= 1;
    }
}

/// The value of a lowercase hex digit (`0-9a-f`), or -1.
pub open spec fn dig_val(c: u8) -> int {
    if 48 <= c <= 57 { c - 48 } else if 97 <= c <= 102 { c - 87 } else { -1 }
}

/// The lowercase digit of `d` (0..16).
pub open spec fn dig_char(d: int) -> u8 {
    if d < 10 { (48 + d) as u8 } else { (87 + d) as u8 }
}

pub open spec fn is_dig(c: u8, r: int) -> bool {
    0 <= dig_val(c) < r
}

pub open spec fn all_dig(s: Seq<u8>, r: int) -> bool {
    forall|i: int| 0 <= i < s.len() ==> #[trigger] is_dig(s[i], r)
}

/// The number a digit string reads as in radix `r`.
pub open spec fn dec(s: Seq<u8>, r: int) -> int
    decreases s.len(),
{
    if s.len() == 0 { 0 } else { dec(s.drop_last(), r) * r + dig_val(s.last()) }
}

/// `n` as exactly `w` digits of radix `r`, zero padded, most significant first.
pub open spec fn enc(n: int, w: nat, r: int) -> Seq<u8> {
    Seq::new(w, |i: int| dig_char((n / pw(r, (w - 1 - i) as nat)) % r))
}

pub proof fn lemma_dec_bound(s: Seq<u8>, r: int)
    requires 2 <= r <= 16, all_dig(s, r),
    ensures 0 <= dec(s, r) < pw(r, s.len()),
    decreases s.len(),
{
    if s.len() > 0 {
        let t = s.drop_last();
        assert(all_dig(t, r)) by {
            assert forall|i: int| 0 <= i < t.len() implies is_dig(t[i], r) by { assert(t[i] == s[i]); }
        }
        lemma_dec_bound(t, r);
        assert(is_dig(s.last(), r));
        let v = dig_val(s.last());
        let a = dec(t, r);
        let p = pw(r, t.len());
        assert(pw(r, s.len()) == r * p);
        assert(a * r + v < r * p) by (nonlinear_arith)
            requires 0 <= a < p, 0 <= v < r, r >= 2;
        assert(a * r + v >= 0) by (nonlinear_arith) requires a >= 0, v >= 0, r >= 2;
    }
}

/// `enc` is `enc` of the quotient with the last digit appended.
pub proof fn lemma_enc_step(n: int, w: nat, r: int)
    requires 2 <= r <= 16, n >= 0, w >= 1,
    ensures enc(n, w, r) =~= enc(n / r, (w - 1) as nat, r).push(dig_char(n % r)),
{
    let lhs = enc(n, w, r);
    let rhs = enc(n / r, (w - 1) as nat, r).push(dig_char(n % r));
    assert(lhs.len() == rhs.len());
    assert forall|i: int| 0 <= i < w implies lhs[i] == rhs[i] by {
        if i < w - 1 {
            let e = (w - 2 - i) as nat;
            assert(pw(r, (w - 1 - i) as nat) == r * pw(r, e));
            lemma_pw_pos(r, e);
            vstd::arithmetic::div_mod::lemma_div_denominator(n, r, pw(r, e));
            assert(rhs[i] == enc(n / r, (w - 1) as nat, r)[i]);
        } else {
            assert(pw(r, 0) == 1);
            assert(n / 1 == n) by (nonlinear_arith);
        }
    }
}

pub proof fn lemma_dec_enc(n: int, w: nat, r: int)
    requires 2 <= r <= 16, 0 <= n < pw(r, w),
    ensures all_dig(enc(n, w, r), r), dec(enc(n, w, r), r) == n,
    decreases w,
{
    if w == 0 {
        assert(n == 0);
        assert(enc(n, w, r) =~= Seq::<u8>::empty());
        assert(dec(Seq::<u8>::empty(), r) == 0);
    } else {
        lemma_enc_step(n, w, r);
        let q = n / r;
        let m = n % r;
        assert(pw(r, w) == r * pw(r, (w - 1) as nat));
        vstd::arithmetic::div_mod::lemma_fundamental_div_mod(n, r);
        assert(0 <= q < pw(r, (w - 1) as nat)) by (nonlinear_arith)
            requires 0 <= n < r * pw(r, (w - 1) as nat), r >= 2, q == n / r, n == r * q + m, 0 <= m < r;
        lemma_dec_enc(q, (w - 1) as nat, r);
        let t = enc(q, (w - 1) as nat, r);
        let e = t.push(dig_char(m));
        assert(enc(n, w, r) =~= e);
        assert(is_dig(dig_char(m), r));
        assert(e.drop_last() =~= t);
        assert(e.last() == dig_char(m));
        assert(dig_val(dig_char(m)) == m);
        assert(dec(e, r) == dec(t, r) * r + dig_val(e.last()));
        assert(dec(e, r) == n) by (nonlinear_arith)
            requires dec(e, r) == dec(t, r) * r + dig_val(e.last()), dec(t, r) == q, dig_val(e.last()) == m, n == r * q + m;
        assert(all_dig(e, r)) by {
            assert forall|i: int| 0 <= i < e.len() implies is_dig(e[i], r) by {
                if i < t.len() { assert(e[i] == t[i]); } else { assert(e[i] == dig_char(m)); }
            }
        }
    }
}

pub proof fn lemma_enc_dec(s: Seq<u8>, r: int)
    requires 2 <= r <= 16, all_dig(s, r),
    ensures enc(dec(s, r), s.len(), r) =~= s,
    decreases s.len(),
{
    if s.len() > 0 {
        let t = s.drop_last();
        assert(all_dig(t, r)) by {
            assert forall|i: int| 0 <= i < t.len() implies is_dig(t[i], r) by { assert(t[i] == s[i]); }
        }
        lemma_dec_bound(t, r);
        lemma_enc_dec(t, r);
        let v = dig_val(s.last());
        assert(is_dig(s.last(), r));
        let n = dec(s, r);
        assert(n == dec(t, r) * r + v);
        lemma_dec_bound(s, r);
        vstd::arithmetic::div_mod::lemma_fundamental_div_mod_converse(n, r, dec(t, r), v);
        lemma_enc_step(n, s.len(), r);
        assert(dig_char(v) == s.last());
        assert(enc(n, s.len(), r) =~= s) by {
            assert(enc(n / r, t.len(), r) =~= t);
            assert(s =~= t.push(s.last()));
        }
    }
}


// ---------------------------------------------------------------------------------------------------------------------------------
// Segments: a key below its prefix is `/`-separated segments.
// ---------------------------------------------------------------------------------------------------------------------------------

pub open spec fn no_slash(s: Seq<u8>) -> bool {
    forall|i: int| 0 <= i < s.len() ==> #[trigger] s[i] != 47u8
}

/// The `/`-separated segments of `s`. Always at least one (`""` is one empty segment).
pub open spec fn split(s: Seq<u8>) -> Seq<Seq<u8>>
    decreases s.len(),
{
    if s.len() == 0 {
        seq![Seq::<u8>::empty()]
    } else if s[0] == 47u8 {
        seq![Seq::<u8>::empty()] + split(s.skip(1))
    } else {
        let r = split(s.skip(1));
        seq![seq![s[0]] + r[0]] + r.skip(1)
    }
}

/// `segs` joined with `/`.
pub open spec fn join(segs: Seq<Seq<u8>>) -> Seq<u8>
    decreases segs.len(),
{
    if segs.len() == 0 {
        Seq::<u8>::empty()
    } else if segs.len() == 1 {
        segs[0]
    } else {
        segs[0] + seq![47u8] + join(segs.skip(1))
    }
}

pub open spec fn segs_ok(segs: Seq<Seq<u8>>) -> bool {
    segs.len() >= 1 && forall|i: int| 0 <= i < segs.len() ==> no_slash(#[trigger] segs[i])
}

pub proof fn lemma_split_nonempty(s: Seq<u8>)
    ensures split(s).len() >= 1,
    decreases s.len(),
{
    if s.len() > 0 {
        lemma_split_nonempty(s.skip(1));
        if s[0] != 47u8 {
            let r = split(s.skip(1));
            assert(split(s).len() == 1 + r.skip(1).len());
        }
    }
}

/// A slash-free `a` then `/` then `b` splits as `a` then the split of `b`.
pub proof fn lemma_split_cons(a: Seq<u8>, b: Seq<u8>)
    requires no_slash(a),
    ensures split(a + seq![47u8] + b) =~= seq![a] + split(b),
    decreases a.len(),
{
    let s = a + seq![47u8] + b;
    if a.len() == 0 {
        assert(s =~= seq![47u8] + b);
        assert(s.skip(1) =~= b);
        assert(s[0] == 47u8);
        assert(a =~= Seq::<u8>::empty());
        assert(split(s) =~= seq![Seq::<u8>::empty()] + split(s.skip(1)));
    } else {
        assert(s[0] == a[0]);
        assert(a[0] != 47u8);
        let a1 = a.skip(1);
        assert(no_slash(a1)) by {
            assert forall|i: int| 0 <= i < a1.len() implies a1[i] != 47u8 by { assert(a1[i] == a[i + 1]); }
        }
        assert(s.skip(1) =~= a1 + seq![47u8] + b);
        lemma_split_cons(a1, b);
        let r = split(s.skip(1));
        assert(r =~= seq![a1] + split(b));
        assert(r[0] == a1);
        assert(r.skip(1) =~= split(b));
        assert(seq![a[0]] + a1 =~= a);
        assert(split(s) =~= seq![seq![s[0]] + r[0]] + r.skip(1));
        assert(split(s) =~= seq![a] + split(b));
    }
}

/// A slash-free string is one segment.
pub proof fn lemma_split_one(a: Seq<u8>)
    requires no_slash(a),
    ensures split(a) =~= seq![a],
    decreases a.len(),
{
    if a.len() > 0 {
        assert(a[0] != 47u8);
        let a1 = a.skip(1);
        assert(no_slash(a1)) by {
            assert forall|i: int| 0 <= i < a1.len() implies a1[i] != 47u8 by { assert(a1[i] == a[i + 1]); }
        }
        lemma_split_one(a1);
        let r = split(a1);
        assert(r =~= seq![a1]);
        assert(r.skip(1) =~= Seq::<Seq<u8>>::empty());
        assert(r[0] == a1);
        assert(seq![a[0]] + a1 =~= a);
        assert(split(a) =~= seq![seq![a[0]] + r[0]] + r.skip(1));
    } else {
        assert(a =~= Seq::<u8>::empty());
    }
}

/// Joining then splitting gives the segments back.
pub proof fn lemma_split_join(segs: Seq<Seq<u8>>)
    requires segs_ok(segs),
    ensures split(join(segs)) =~= segs,
    decreases segs.len(),
{
    if segs.len() == 1 {
        lemma_split_one(segs[0]);
    } else {
        let rest = segs.skip(1);
        assert(segs_ok(rest)) by {
            assert forall|i: int| 0 <= i < rest.len() implies no_slash(#[trigger] rest[i]) by { assert(rest[i] == segs[i + 1]); }
        }
        lemma_split_join(rest);
        lemma_split_cons(segs[0], join(rest));
        assert(segs =~= seq![segs[0]] + rest);
    }
}

/// Splitting then joining gives the string back.
pub proof fn lemma_join_split(s: Seq<u8>)
    ensures join(split(s)) =~= s,
    decreases s.len(),
{
    lemma_split_nonempty(s);
    if s.len() > 0 {
        lemma_join_split(s.skip(1));
        lemma_split_nonempty(s.skip(1));
        let r = split(s.skip(1));
        if s[0] == 47u8 {
            assert(split(s) =~= seq![Seq::<u8>::empty()] + r);
            assert(split(s).skip(1) =~= r);
            assert(s =~= seq![47u8] + s.skip(1));
        } else {
            let sp = split(s);
            assert(sp[0] =~= seq![s[0]] + r[0]);
            assert(sp.skip(1) =~= r.skip(1));
            if r.len() == 1 {
                assert(sp.len() == 1);
                assert(join(r) =~= r[0]);
                assert(s =~= seq![s[0]] + s.skip(1));
            } else {
                assert(sp.len() == r.len());
                assert(join(sp) =~= sp[0] + seq![47u8] + join(sp.skip(1)));
                assert(join(r) =~= r[0] + seq![47u8] + join(r.skip(1)));
                assert(s =~= seq![s[0]] + s.skip(1));
            }
        }
    }
}


// ---------------------------------------------------------------------------------------------------------------------------------
// The grammar.
// ---------------------------------------------------------------------------------------------------------------------------------

/// `h`
pub open spec fn lit_h() -> Seq<u8> {
    seq![104u8]
}

/// `m`
pub open spec fn lit_m() -> Seq<u8> {
    seq![109u8]
}

/// `p`
pub open spec fn lit_p() -> Seq<u8> {
    seq![112u8]
}

/// `s`
pub open spec fn lit_s() -> Seq<u8> {
    seq![115u8]
}

/// `so`
pub open spec fn lit_so() -> Seq<u8> {
    seq![115u8, 111u8]
}

/// `manifests/`
pub open spec fn lit_manifests() -> Seq<u8> {
    seq![109u8, 97u8, 110u8, 105u8, 102u8, 101u8, 115u8, 116u8, 115u8, 47u8]
}

/// `chunks/`
pub open spec fn lit_chunks() -> Seq<u8> {
    seq![99u8, 104u8, 117u8, 110u8, 107u8, 115u8, 47u8]
}

/// `gc.pass`
pub open spec fn lit_gc_pass() -> Seq<u8> {
    seq![103u8, 99u8, 46u8, 112u8, 97u8, 115u8, 115u8]
}

/// `gc.lease`
pub open spec fn lit_gc_lease() -> Seq<u8> {
    seq![103u8, 99u8, 46u8, 108u8, 101u8, 97u8, 115u8, 101u8]
}

/// `store.pair`
pub open spec fn lit_store_pair() -> Seq<u8> {
    seq![115u8, 116u8, 111u8, 114u8, 101u8, 46u8, 112u8, 97u8, 105u8, 114u8]
}

/// `ix`
pub open spec fn lit_ix() -> Seq<u8> {
    seq![105u8, 120u8]
}

/// `index`
pub open spec fn lit_index() -> Seq<u8> {
    seq![105u8, 110u8, 100u8, 101u8, 120u8]
}

/// `images`
pub open spec fn lit_images() -> Seq<u8> {
    seq![105u8, 109u8, 97u8, 103u8, 101u8, 115u8]
}

/// `.tomb`
pub open spec fn lit_tomb() -> Seq<u8> {
    seq![46u8, 116u8, 111u8, 109u8, 98u8]
}

/// `.purged`
pub open spec fn lit_purged() -> Seq<u8> {
    seq![46u8, 112u8, 117u8, 114u8, 103u8, 101u8, 100u8]
}

/// `.json`
pub open spec fn lit_json() -> Seq<u8> {
    seq![46u8, 106u8, 115u8, 111u8, 110u8]
}

/// `closed`
pub open spec fn lit_closed() -> Seq<u8> {
    seq![99u8, 108u8, 111u8, 115u8, 101u8, 100u8]
}


pub open spec fn starts_with(s: Seq<u8>, pre: Seq<u8>) -> bool {
    s.len() >= pre.len() && s.subrange(0, pre.len() as int) =~= pre
}

/// Every family of key GC and purge decide on (s1). Anything else is `Foreign`: no kernel ever deletes or names it.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum Fam {
    /// `P/h/{h}/{vol}`
    Head,
    /// `P/m/{h}/{vol}/{inc}/{tok}/{seq}.{cid}`
    Spill,
    /// `P/p/{h}/{vol}/{inc}/{tok}/{seq}.{cid}`
    Pack,
    /// `P/s/{h}/{vol}/{inc}/{seq}`
    Snap,
    /// `P/s/{h}/{vol}/{inc}/{seq}.tomb`
    Tomb,
    /// `P/s/{h}/{vol}/{inc}.purged`
    IncTomb,
    /// `P/so/{h}/{vol}/{inc}/{owner}/{seq}`
    Owner,
    /// `P/so/{h}/{vol}/{inc}/{owner}/closed`
    OwnerClosed,
    /// `P/manifests/{rest}`
    Manifest,
    /// `P/chunks/{rest}`
    Chunk,
    /// `P/gc.pass/{collector}/{boot}/{pass}`
    GcPass,
    /// `P/gc.lease`
    GcLease,
    /// `P/store.pair`
    StorePair,
    /// `D/ix/{vol}/{inc}/{seq}`
    Ix,
    /// `D/index/images/{name}.json`
    Image,
    Foreign,
}

/// A parsed key. A field a family does not use is `0` or empty. `x` is the owner, the manifests or chunks rest, the collector id or the
/// image name.
pub struct Key {
    pub fam: Fam,
    pub h: int,
    pub vol: Seq<u8>,
    pub inc: int,
    pub tok: int,
    pub seq: int,
    pub cid: int,
    pub x: Seq<u8>,
}

pub open spec fn foreign() -> Key {
    Key { fam: Fam::Foreign, h: 0, vol: Seq::empty(), inc: 0, tok: 0, seq: 0, cid: 0, x: Seq::empty() }
}

pub open spec fn u64_end() -> int { u64::MAX as int + 1 }
pub open spec fn u128_end() -> int { u128::MAX as int + 1 }

pub open spec fn p_hex(s: Seq<u8>, w: nat) -> bool {
    s.len() == w && all_dig(s, 16)
}

/// Exactly 20 decimal digits that fit a `u64`.
pub open spec fn p_dec20(s: Seq<u8>) -> bool {
    s.len() == 20 && all_dig(s, 10) && dec(s, 10) < u64_end()
}

/// `{seq:020}.{cid:016x}`
pub open spec fn p_seqcid(s: Seq<u8>) -> bool {
    s.len() == 37 && s[20] == 46u8 && p_dec20(s.take(20)) && p_hex(s.skip(21), 16)
}

/// `{seq:020}.tomb`
pub open spec fn p_tomb(s: Seq<u8>) -> bool {
    s.len() == 25 && p_dec20(s.take(20)) && s.skip(20) =~= lit_tomb()
}

/// `{inc:032x}.purged`
pub open spec fn p_purged(s: Seq<u8>) -> bool {
    s.len() == 39 && p_hex(s.take(32), 32) && s.skip(32) =~= lit_purged()
}

/// `{name}.json` with a name
pub open spec fn p_json(s: Seq<u8>) -> bool {
    s.len() > 5 && s.skip(s.len() - 5) =~= lit_json()
}

pub open spec fn mk(fam: Fam, h: int, vol: Seq<u8>, inc: int, tok: int, seq: int, cid: int, x: Seq<u8>) -> Key {
    Key { fam, h, vol, inc, tok, seq, cid, x }
}

/// The segment of a snapshot key after the incarnation: `{seq:020}`.
/// Mutation `mut_classify_ignores_suffix`: only the first 20 bytes are read, so `{seq}.tomb` reads as a snapshot.
#[cfg(not(feature = "mut_classify_ignores_suffix"))]
pub open spec fn snap_seg_ok(s: Seq<u8>) -> bool { p_dec20(s) }
#[cfg(feature = "mut_classify_ignores_suffix")]
pub open spec fn snap_seg_ok(s: Seq<u8>) -> bool { s.len() >= 20 && p_dec20(s.take(20)) }

#[cfg(not(feature = "mut_classify_ignores_suffix"))]
pub open spec fn snap_seg_val(s: Seq<u8>) -> int { dec(s, 10) }
#[cfg(feature = "mut_classify_ignores_suffix")]
pub open spec fn snap_seg_val(s: Seq<u8>) -> int { dec(s.take(20), 10) }

/// The incarnation a spill or pack key reads as. Mutation `mut_nonce_dropped_from_key`: none, so two incarnations' keys read alike.
#[cfg(not(feature = "mut_nonce_dropped_from_key"))]
pub open spec fn read_inc(i: int) -> int { i }
#[cfg(feature = "mut_nonce_dropped_from_key")]
pub open spec fn read_inc(i: int) -> int { 0 }

/// The family of `s/{h}/{vol}/{inc}.purged`. Mutation `mut_inc_tomb_parses_as_snapshot`: a snapshot.
#[cfg(not(feature = "mut_inc_tomb_parses_as_snapshot"))]
pub open spec fn inc_tomb_fam() -> Fam { Fam::IncTomb }
#[cfg(feature = "mut_inc_tomb_parses_as_snapshot")]
pub open spec fn inc_tomb_fam() -> Fam { Fam::Snap }

/// The key a segment list is.
pub open spec fn key_of_segs(sg: Seq<Seq<u8>>) -> Key {
    let n = sg.len();
    let t = sg[0];
    if n == 3 && t =~= lit_h() && p_hex(sg[1], 4) && sg[2].len() > 0 {
        mk(Fam::Head, dec(sg[1], 16), sg[2], 0, 0, 0, 0, Seq::empty())
    } else if n == 6 && (t =~= lit_m() || t =~= lit_p()) && p_hex(sg[1], 4) && sg[2].len() > 0 && p_hex(sg[3], 32)
        && p_hex(sg[4], 32) && p_seqcid(sg[5]) {
        mk(if t =~= lit_p() { Fam::Pack } else { Fam::Spill }, dec(sg[1], 16), sg[2], read_inc(dec(sg[3], 16)), dec(sg[4], 16),
            dec(sg[5].take(20), 10), dec(sg[5].skip(21), 16), Seq::empty())
    } else if n == 5 && t =~= lit_s() && p_hex(sg[1], 4) && sg[2].len() > 0 && p_hex(sg[3], 32) && snap_seg_ok(sg[4]) {
        mk(Fam::Snap, dec(sg[1], 16), sg[2], dec(sg[3], 16), 0, snap_seg_val(sg[4]), 0, Seq::empty())
    } else if n == 5 && t =~= lit_s() && p_hex(sg[1], 4) && sg[2].len() > 0 && p_hex(sg[3], 32) && p_tomb(sg[4]) {
        mk(Fam::Tomb, dec(sg[1], 16), sg[2], dec(sg[3], 16), 0, dec(sg[4].take(20), 10), 0, Seq::empty())
    } else if n == 4 && t =~= lit_s() && p_hex(sg[1], 4) && sg[2].len() > 0 && p_purged(sg[3]) {
        mk(inc_tomb_fam(), dec(sg[1], 16), sg[2], dec(sg[3].take(32), 16), 0, 0, 0, Seq::empty())
    } else if n == 6 && t =~= lit_so() && p_hex(sg[1], 4) && sg[2].len() > 0 && p_hex(sg[3], 32) && sg[4].len() > 0
        && p_dec20(sg[5]) {
        mk(Fam::Owner, dec(sg[1], 16), sg[2], dec(sg[3], 16), 0, dec(sg[5], 10), 0, sg[4])
    } else if n == 6 && t =~= lit_so() && p_hex(sg[1], 4) && sg[2].len() > 0 && p_hex(sg[3], 32) && sg[4].len() > 0
        && sg[5] =~= lit_closed() {
        mk(Fam::OwnerClosed, dec(sg[1], 16), sg[2], dec(sg[3], 16), 0, 0, 0, sg[4])
    } else if n == 4 && t =~= lit_gc_pass() && sg[1].len() > 0 && p_hex(sg[2], 32) && p_dec20(sg[3]) {
        mk(Fam::GcPass, 0, Seq::empty(), dec(sg[2], 16), 0, dec(sg[3], 10), 0, sg[1])
    } else if n == 1 && t =~= lit_gc_lease() {
        mk(Fam::GcLease, 0, Seq::empty(), 0, 0, 0, 0, Seq::empty())
    } else if n == 1 && t =~= lit_store_pair() {
        mk(Fam::StorePair, 0, Seq::empty(), 0, 0, 0, 0, Seq::empty())
    } else {
        foreign()
    }
}

/// The key below `P/`.
pub open spec fn key_of_p(rel: Seq<u8>) -> Key {
    if starts_with(rel, lit_manifests()) && rel.len() > 10 {
        mk(Fam::Manifest, 0, Seq::empty(), 0, 0, 0, 0, rel.skip(10))
    } else if starts_with(rel, lit_chunks()) {
        mk(Fam::Chunk, 0, Seq::empty(), 0, 0, 0, 0, rel.skip(7))
    } else {
        key_of_segs(split(rel))
    }
}

/// The key below `D/`.
pub open spec fn key_of_d(rel: Seq<u8>) -> Key {
    let sg = split(rel);
    if sg.len() == 4 && sg[0] =~= lit_ix() && sg[1].len() > 0 && p_hex(sg[2], 32) && p_dec20(sg[3]) {
        mk(Fam::Ix, 0, sg[1], dec(sg[2], 16), 0, dec(sg[3], 10), 0, Seq::empty())
    } else if sg.len() == 3 && sg[0] =~= lit_index() && sg[1] =~= lit_images() && p_json(sg[2]) {
        mk(Fam::Image, 0, Seq::empty(), 0, 0, 0, 0, sg[2].take(sg[2].len() - 5))
    } else {
        foreign()
    }
}

/// A key under a pool prefix `p` or the database prefix `d`.
pub open spec fn key_of(p: Seq<u8>, d: Seq<u8>, key: Seq<u8>) -> Key {
    if starts_with(key, p + seq![47u8]) {
        key_of_p(key.skip(p.len() as int + 1))
    } else if starts_with(key, d + seq![47u8]) {
        key_of_d(key.skip(d.len() as int + 1))
    } else {
        foreign()
    }
}

// --- the builders ---

pub open spec fn h4(k: Key) -> Seq<u8> { enc(k.h, 4, 16) }
pub open spec fn hex32(n: int) -> Seq<u8> { enc(n, 32, 16) }
pub open spec fn dec20(n: int) -> Seq<u8> { enc(n, 20, 10) }
pub open spec fn seqcid(k: Key) -> Seq<u8> { dec20(k.seq) + seq![46u8] + enc(k.cid, 16, 16) }

/// The segments of a key (the families that split).
pub open spec fn segs_of(k: Key) -> Seq<Seq<u8>> {
    match k.fam {
        Fam::Head => seq![lit_h(), h4(k), k.vol],
        Fam::Spill => seq![lit_m(), h4(k), k.vol, hex32(k.inc), hex32(k.tok), seqcid(k)],
        Fam::Pack => seq![lit_p(), h4(k), k.vol, hex32(k.inc), hex32(k.tok), seqcid(k)],
        Fam::Snap => seq![lit_s(), h4(k), k.vol, hex32(k.inc), dec20(k.seq)],
        Fam::Tomb => seq![lit_s(), h4(k), k.vol, hex32(k.inc), dec20(k.seq) + lit_tomb()],
        Fam::IncTomb => seq![lit_s(), h4(k), k.vol, hex32(k.inc) + lit_purged()],
        Fam::Owner => seq![lit_so(), h4(k), k.vol, hex32(k.inc), k.x, dec20(k.seq)],
        Fam::OwnerClosed => seq![lit_so(), h4(k), k.vol, hex32(k.inc), k.x, lit_closed()],
        Fam::GcPass => seq![lit_gc_pass(), k.x, hex32(k.inc), dec20(k.seq)],
        Fam::GcLease => seq![lit_gc_lease()],
        Fam::StorePair => seq![lit_store_pair()],
        Fam::Ix => seq![lit_ix(), k.vol, hex32(k.inc), dec20(k.seq)],
        Fam::Image => seq![lit_index(), lit_images(), k.x + lit_json()],
        Fam::Manifest | Fam::Chunk | Fam::Foreign => Seq::empty(),
    }
}

/// The key's text below its prefix.
pub open spec fn rel_of(k: Key) -> Seq<u8> {
    match k.fam {
        Fam::Manifest => lit_manifests() + k.x,
        Fam::Chunk => lit_chunks() + k.x,
        _ => join(segs_of(k)),
    }
}

pub open spec fn nz(k: Key, h: bool, vol: bool, inc: bool, tok: bool, seq: bool, cid: bool, x: bool) -> bool {
    (h || k.h == 0) && (vol || k.vol.len() == 0) && (inc || k.inc == 0) && (tok || k.tok == 0) && (seq || k.seq == 0)
        && (cid || k.cid == 0) && (x || k.x.len() == 0)
}

/// The keys the builders build: every field in range, the volume and owner non-empty and slash-free, unused fields zero.
pub open spec fn valid(k: Key) -> bool {
    &&& 0 <= k.h < 0x10000
    &&& 0 <= k.inc < u128_end()
    &&& 0 <= k.tok < u128_end()
    &&& 0 <= k.seq < u64_end()
    &&& 0 <= k.cid < u64_end()
    &&& k.fam != Fam::Foreign
    &&& (k.vol.len() > 0 ==> no_slash(k.vol))
    &&& match k.fam {
        Fam::Head => k.vol.len() > 0 && nz(k, true, true, false, false, false, false, false),
        Fam::Spill | Fam::Pack => k.vol.len() > 0 && nz(k, true, true, true, true, true, true, false),
        Fam::Snap | Fam::Tomb => k.vol.len() > 0 && nz(k, true, true, true, false, true, false, false),
        Fam::IncTomb => k.vol.len() > 0 && nz(k, true, true, true, false, false, false, false),
        Fam::Owner => k.vol.len() > 0 && k.x.len() > 0 && no_slash(k.x) && nz(k, true, true, true, false, true, false, true),
        Fam::OwnerClosed => k.vol.len() > 0 && k.x.len() > 0 && no_slash(k.x) && nz(k, true, true, true, false, false, false, true),
        Fam::Manifest => k.x.len() > 0 && nz(k, false, false, false, false, false, false, true),
        Fam::Chunk => nz(k, false, false, false, false, false, false, true),
        Fam::GcPass => k.x.len() > 0 && no_slash(k.x) && nz(k, false, false, true, false, true, false, true),
        Fam::GcLease | Fam::StorePair => nz(k, false, false, false, false, false, false, false),
        Fam::Ix => k.vol.len() > 0 && nz(k, false, true, true, false, true, false, false),
        Fam::Image => k.x.len() > 0 && no_slash(k.x) && nz(k, false, false, false, false, false, false, true),
        Fam::Foreign => false,
    }
}


// ---------------------------------------------------------------------------------------------------------------------------------
// The builders and the parser agree.
// ---------------------------------------------------------------------------------------------------------------------------------

pub open spec fn key_eq(a: Key, b: Key) -> bool {
    a.fam == b.fam && a.h == b.h && a.vol =~= b.vol && a.inc == b.inc && a.tok == b.tok && a.seq == b.seq && a.cid == b.cid
        && a.x =~= b.x
}

/// The families under `D/`; every other family is under `P/`.
pub open spec fn is_d(f: Fam) -> bool {
    f == Fam::Ix || f == Fam::Image
}

proof fn lemma_pw_consts()
    ensures
        pw(16, 4) == 0x10000,
        pw(16, 16) == u64_end(),
        pw(16, 32) == u128_end(),
        pw(10, 20) >= u64_end(),
        pw(10, 20) <= u128_end(),
{
    reveal_with_fuel(pw, 33);
    assert(pw(16, 4) == 0x10000);
    assert(pw(16, 16) == u64::MAX as int + 1);
    assert(pw(16, 32) == u128::MAX as int + 1);
    assert(pw(10, 20) == 100000000000000000000int);
}

proof fn lemma_digits_no_slash(s: Seq<u8>, r: int)
    requires all_dig(s, r), 2 <= r <= 16,
    ensures no_slash(s),
{
    assert forall|i: int| 0 <= i < s.len() implies s[i] != 47u8 by {
        assert(is_dig(s[i], r));
    }
}

proof fn lemma_cat_no_slash(a: Seq<u8>, b: Seq<u8>)
    requires no_slash(a), no_slash(b),
    ensures no_slash(a + b),
{
    assert forall|i: int| 0 <= i < (a + b).len() implies (a + b)[i] != 47u8 by {
        if i < a.len() { assert((a + b)[i] == a[i]); } else { assert((a + b)[i] == b[i - a.len()]); }
    }
}

proof fn lemma_hex_ok(n: int, w: nat)
    requires 0 <= n < pw(16, w),
    ensures p_hex(enc(n, w, 16), w), dec(enc(n, w, 16), 16) == n, no_slash(enc(n, w, 16)),
{
    lemma_dec_enc(n, w, 16);
    lemma_digits_no_slash(enc(n, w, 16), 16);
}

proof fn lemma_dec20_ok(n: int)
    requires 0 <= n < u64_end(),
    ensures p_dec20(enc(n, 20, 10)), dec(enc(n, 20, 10), 10) == n, no_slash(enc(n, 20, 10)),
{
    lemma_pw_consts();
    lemma_dec_enc(n, 20, 10);
    lemma_digits_no_slash(enc(n, 20, 10), 10);
}

/// A valid key's numbers are in range of their digit strings.
proof fn lemma_valid_hex(k: Key)
    requires valid(k),
    ensures
        p_hex(h4(k), 4), dec(h4(k), 16) == k.h, no_slash(h4(k)),
        p_hex(hex32(k.inc), 32), dec(hex32(k.inc), 16) == k.inc, no_slash(hex32(k.inc)),
        p_hex(hex32(k.tok), 32), dec(hex32(k.tok), 16) == k.tok, no_slash(hex32(k.tok)),
        p_dec20(dec20(k.seq)), dec(dec20(k.seq), 10) == k.seq, no_slash(dec20(k.seq)),
        p_hex(enc(k.cid, 16, 16), 16), dec(enc(k.cid, 16, 16), 16) == k.cid, no_slash(enc(k.cid, 16, 16)),
{
    lemma_pw_consts();
    lemma_hex_ok(k.h, 4);
    lemma_hex_ok(k.inc, 32);
    lemma_hex_ok(k.tok, 32);
    lemma_dec20_ok(k.seq);
    lemma_hex_ok(k.cid, 16);
}

proof fn lemma_valid_seqcid(k: Key)
    requires valid(k),
    ensures
        p_seqcid(seqcid(k)),
        dec(seqcid(k).take(20), 10) == k.seq,
        dec(seqcid(k).skip(21), 16) == k.cid,
        no_slash(seqcid(k)),
{
    lemma_valid_hex(k);
    let s = seqcid(k);
    assert(s.take(20) =~= dec20(k.seq));
    assert(s.skip(21) =~= enc(k.cid, 16, 16));
    assert(s[20] == 46u8);
    lemma_cat_no_slash(dec20(k.seq), seq![46u8]);
    lemma_cat_no_slash(dec20(k.seq) + seq![46u8], enc(k.cid, 16, 16));
}

proof fn lemma_valid_tomb(k: Key)
    requires valid(k),
    ensures
        p_tomb(dec20(k.seq) + lit_tomb()),
        dec((dec20(k.seq) + lit_tomb()).take(20), 10) == k.seq,
        no_slash(dec20(k.seq) + lit_tomb()),
{
    lemma_valid_hex(k);
    let s = dec20(k.seq) + lit_tomb();
    assert(s.take(20) =~= dec20(k.seq));
    assert(s.skip(20) =~= lit_tomb());
    lemma_cat_no_slash(dec20(k.seq), lit_tomb());
}

proof fn lemma_valid_purged(k: Key)
    requires valid(k),
    ensures
        p_purged(hex32(k.inc) + lit_purged()),
        dec((hex32(k.inc) + lit_purged()).take(32), 16) == k.inc,
        no_slash(hex32(k.inc) + lit_purged()),
{
    lemma_valid_hex(k);
    let s = hex32(k.inc) + lit_purged();
    assert(s.take(32) =~= hex32(k.inc));
    assert(s.skip(32) =~= lit_purged());
    lemma_cat_no_slash(hex32(k.inc), lit_purged());
}


proof fn lemma_lits()
    ensures
        !(lit_h() =~= lit_m()),
        !(lit_h() =~= lit_p()),
        !(lit_h() =~= lit_s()),
        !(lit_h() =~= lit_so()),
        !(lit_h() =~= lit_gc_pass()),
        !(lit_h() =~= lit_gc_lease()),
        !(lit_h() =~= lit_store_pair()),
        !(lit_m() =~= lit_p()),
        !(lit_m() =~= lit_s()),
        !(lit_m() =~= lit_so()),
        !(lit_m() =~= lit_gc_pass()),
        !(lit_m() =~= lit_gc_lease()),
        !(lit_m() =~= lit_store_pair()),
        !(lit_p() =~= lit_s()),
        !(lit_p() =~= lit_so()),
        !(lit_p() =~= lit_gc_pass()),
        !(lit_p() =~= lit_gc_lease()),
        !(lit_p() =~= lit_store_pair()),
        !(lit_s() =~= lit_so()),
        !(lit_s() =~= lit_gc_pass()),
        !(lit_s() =~= lit_gc_lease()),
        !(lit_s() =~= lit_store_pair()),
        !(lit_so() =~= lit_gc_pass()),
        !(lit_so() =~= lit_gc_lease()),
        !(lit_so() =~= lit_store_pair()),
        !(lit_gc_pass() =~= lit_gc_lease()),
        !(lit_gc_pass() =~= lit_store_pair()),
        !(lit_gc_lease() =~= lit_store_pair()),
        !(lit_ix() =~= lit_index()),
        !(lit_ix() =~= lit_images()),
        lit_h().len() == 1, lit_m().len() == 1, lit_p().len() == 1, lit_s().len() == 1, lit_so().len() == 2,
        lit_manifests().len() == 10, lit_chunks().len() == 7, lit_tomb().len() == 5, lit_purged().len() == 7, lit_json().len() == 5,
        lit_closed().len() == 6,
        lit_h()[0] == 104u8, lit_m()[0] == 109u8, lit_p()[0] == 112u8, lit_s()[0] == 115u8, lit_so()[0] == 115u8,
        lit_manifests()[0] == 109u8, lit_manifests()[1] == 97u8, lit_chunks()[0] == 99u8,
        lit_gc_pass()[0] == 103u8, lit_gc_lease()[0] == 103u8, lit_store_pair()[0] == 115u8,
        lit_gc_pass().len() == 7, lit_gc_lease().len() == 8, lit_store_pair().len() == 10,
{
    assert(lit_h()[0] != lit_m()[0]);
    assert(lit_h()[0] != lit_p()[0]);
    assert(lit_h()[0] != lit_s()[0]);
    assert(lit_h().len() != lit_so().len());
    assert(lit_h().len() != lit_gc_pass().len());
    assert(lit_h().len() != lit_gc_lease().len());
    assert(lit_h().len() != lit_store_pair().len());
    assert(lit_m()[0] != lit_p()[0]);
    assert(lit_m()[0] != lit_s()[0]);
    assert(lit_m().len() != lit_so().len());
    assert(lit_m().len() != lit_gc_pass().len());
    assert(lit_m().len() != lit_gc_lease().len());
    assert(lit_m().len() != lit_store_pair().len());
    assert(lit_p()[0] != lit_s()[0]);
    assert(lit_p().len() != lit_so().len());
    assert(lit_p().len() != lit_gc_pass().len());
    assert(lit_p().len() != lit_gc_lease().len());
    assert(lit_p().len() != lit_store_pair().len());
    assert(lit_s().len() != lit_so().len());
    assert(lit_s().len() != lit_gc_pass().len());
    assert(lit_s().len() != lit_gc_lease().len());
    assert(lit_s().len() != lit_store_pair().len());
    assert(lit_so().len() != lit_gc_pass().len());
    assert(lit_so().len() != lit_gc_lease().len());
    assert(lit_so().len() != lit_store_pair().len());
    assert(lit_gc_pass().len() != lit_gc_lease().len());
    assert(lit_gc_pass().len() != lit_store_pair().len());
    assert(lit_gc_lease().len() != lit_store_pair().len());
    assert(lit_ix().len() != lit_index().len());
    assert(lit_ix().len() != lit_images().len());
}


proof fn lemma_lits_no_slash()
    ensures
        no_slash(lit_h()),
        no_slash(lit_m()),
        no_slash(lit_p()),
        no_slash(lit_s()),
        no_slash(lit_so()),
        no_slash(lit_gc_pass()),
        no_slash(lit_gc_lease()),
        no_slash(lit_store_pair()),
        no_slash(lit_ix()),
        no_slash(lit_index()),
        no_slash(lit_images()),
        no_slash(lit_tomb()),
        no_slash(lit_purged()),
        no_slash(lit_json()),
        no_slash(lit_closed()),
{
    assert(no_slash(lit_h())) by { assert forall|i: int| 0 <= i < lit_h().len() implies lit_h()[i] != 47u8 by { } }
    assert(no_slash(lit_m())) by { assert forall|i: int| 0 <= i < lit_m().len() implies lit_m()[i] != 47u8 by { } }
    assert(no_slash(lit_p())) by { assert forall|i: int| 0 <= i < lit_p().len() implies lit_p()[i] != 47u8 by { } }
    assert(no_slash(lit_s())) by { assert forall|i: int| 0 <= i < lit_s().len() implies lit_s()[i] != 47u8 by { } }
    assert(no_slash(lit_so())) by { assert forall|i: int| 0 <= i < lit_so().len() implies lit_so()[i] != 47u8 by { } }
    assert(no_slash(lit_gc_pass())) by { assert forall|i: int| 0 <= i < lit_gc_pass().len() implies lit_gc_pass()[i] != 47u8 by { } }
    assert(no_slash(lit_gc_lease())) by { assert forall|i: int| 0 <= i < lit_gc_lease().len() implies lit_gc_lease()[i] != 47u8 by { } }
    assert(no_slash(lit_store_pair())) by { assert forall|i: int| 0 <= i < lit_store_pair().len() implies lit_store_pair()[i] != 47u8 by { } }
    assert(no_slash(lit_ix())) by { assert forall|i: int| 0 <= i < lit_ix().len() implies lit_ix()[i] != 47u8 by { } }
    assert(no_slash(lit_index())) by { assert forall|i: int| 0 <= i < lit_index().len() implies lit_index()[i] != 47u8 by { } }
    assert(no_slash(lit_images())) by { assert forall|i: int| 0 <= i < lit_images().len() implies lit_images()[i] != 47u8 by { } }
    assert(no_slash(lit_tomb())) by { assert forall|i: int| 0 <= i < lit_tomb().len() implies lit_tomb()[i] != 47u8 by { } }
    assert(no_slash(lit_purged())) by { assert forall|i: int| 0 <= i < lit_purged().len() implies lit_purged()[i] != 47u8 by { } }
    assert(no_slash(lit_json())) by { assert forall|i: int| 0 <= i < lit_json().len() implies lit_json()[i] != 47u8 by { } }
    assert(no_slash(lit_closed())) by { assert forall|i: int| 0 <= i < lit_closed().len() implies lit_closed()[i] != 47u8 by { } }
}

/// The segments of a valid key that splits are valid segments, and the parser reads them back as the key.
proof fn lemma_segs_roundtrip(k: Key)
    requires valid(k), k.fam != Fam::Manifest, k.fam != Fam::Chunk, !is_d(k.fam),
    ensures segs_ok(segs_of(k)), key_eq(key_of_segs(segs_of(k)), k),
{
    lemma_lits();
    lemma_lits_no_slash();
    lemma_valid_hex(k);
    let sg = segs_of(k);
    match k.fam {
        Fam::Head => {
            assert(sg.len() == 3);
        }
        Fam::Spill | Fam::Pack => {
            lemma_valid_seqcid(k);
            assert(sg.len() == 6);
        }
        Fam::Snap => {
            assert(sg.len() == 5);
        }
        Fam::Tomb => {
            lemma_valid_tomb(k);
            assert(sg.len() == 5);
        }
        Fam::IncTomb => {
            lemma_valid_purged(k);
            assert(sg.len() == 4);
        }
        Fam::Owner | Fam::OwnerClosed => {
            assert(sg.len() == 6);
        }
        Fam::GcPass => {
            assert(sg.len() == 4);
        }
        Fam::GcLease | Fam::StorePair => {
            assert(sg.len() == 1);
        }
        _ => {}
    }
    assert(segs_ok(sg)) by {
        assert forall|i: int| 0 <= i < sg.len() implies no_slash(#[trigger] sg[i]) by {
        }
    }
}


pub proof fn lemma_split_no_slash(s: Seq<u8>)
    ensures segs_ok(split(s)),
    decreases s.len(),
{
    lemma_split_nonempty(s);
    if s.len() > 0 {
        lemma_split_no_slash(s.skip(1));
        lemma_split_nonempty(s.skip(1));
        let r = split(s.skip(1));
        if s[0] != 47u8 {
            let sp = split(s);
            assert(sp =~= seq![seq![s[0]] + r[0]] + r.skip(1));
            assert forall|i: int| 0 <= i < sp.len() implies no_slash(#[trigger] sp[i]) by {
                if i == 0 {
                    assert(no_slash(r[0]));
                    assert(no_slash(seq![s[0]] + r[0])) by {
                        assert forall|j: int| 0 <= j < (seq![s[0]] + r[0]).len() implies (seq![s[0]] + r[0])[j] != 47u8 by {
                            if j > 0 { assert((seq![s[0]] + r[0])[j] == r[0][j - 1]); }
                        }
                    }
                } else {
                    assert(sp[i] == r[i]);
                }
            }
        } else {
            let sp = split(s);
            assert(sp =~= seq![Seq::<u8>::empty()] + r);
            assert forall|i: int| 0 <= i < sp.len() implies no_slash(#[trigger] sp[i]) by {
                if i > 0 { assert(sp[i] == r[i - 1]); }
            }
        }
    }
}

/// A digit string of the right width is the encoding of its value.
proof fn lemma_digits_canon(s: Seq<u8>, r: int)
    requires 2 <= r <= 16, all_dig(s, r),
    ensures enc(dec(s, r), s.len(), r) =~= s, 0 <= dec(s, r) < pw(r, s.len()),
{
    lemma_enc_dec(s, r);
    lemma_dec_bound(s, r);
}

/// The parser reads only valid keys, and the builder gives the segments back.
proof fn lemma_segs_canonical(sg: Seq<Seq<u8>>)
    requires segs_ok(sg), key_of_segs(sg).fam != Fam::Foreign,
    ensures
        valid(key_of_segs(sg)),
        !is_d(key_of_segs(sg).fam),
        key_of_segs(sg).fam != Fam::Manifest,
        key_of_segs(sg).fam != Fam::Chunk,
        segs_of(key_of_segs(sg)) =~~= sg,
{
    lemma_pw_consts();
    let k = key_of_segs(sg);
    let n = sg.len();
    if n >= 3 {
        if sg[1].len() == 4 && all_dig(sg[1], 16) { lemma_digits_canon(sg[1], 16); }
    }
    if n >= 4 {
        if p_hex(sg[3], 32) { lemma_digits_canon(sg[3], 16); }
    }
    if n >= 5 {
        if p_hex(sg[4], 32) { lemma_digits_canon(sg[4], 16); }
        if p_dec20(sg[4]) { lemma_digits_canon(sg[4], 10); }
        if p_tomb(sg[4]) { lemma_digits_canon(sg[4].take(20), 10); }
    }
    if n >= 6 {
        if p_seqcid(sg[5]) {
            let s5 = sg[5];
            lemma_digits_canon(s5.take(20), 10);
            lemma_digits_canon(s5.skip(21), 16);
            assert(s5 =~= s5.take(20) + seq![46u8] + s5.skip(21));
        }
        if p_dec20(sg[5]) { lemma_digits_canon(sg[5], 10); }
    }
    if n == 4 {
        if p_purged(sg[3]) { lemma_digits_canon(sg[3].take(32), 16); assert(sg[3] =~= sg[3].take(32) + lit_purged()); }
        if p_hex(sg[2], 32) { lemma_digits_canon(sg[2], 16); }
        if p_dec20(sg[3]) { lemma_digits_canon(sg[3], 10); }
    }
    if n == 5 && p_tomb(sg[4]) { assert(sg[4] =~= sg[4].take(20) + lit_tomb()); }
    assert(segs_of(k) =~~= sg);
}


proof fn lemma_starts_with_cat(a: Seq<u8>, b: Seq<u8>)
    ensures starts_with(a + b, a), (a + b).skip(a.len() as int) =~= b,
{
    assert((a + b).subrange(0, a.len() as int) =~= a);
}

/// A string whose first byte, or second after a single-byte head, differs does not start with `pre`.
proof fn lemma_not_starts(rel: Seq<u8>, pre: Seq<u8>, i: int)
    requires 0 <= i < pre.len(), i < rel.len(), rel[i] != pre[i],
    ensures !starts_with(rel, pre),
{
    if starts_with(rel, pre) {
        assert(rel.subrange(0, pre.len() as int)[i] == rel[i]);
    }
}

pub proof fn thm_parse_build_p(k: Key)
    requires valid(k), !is_d(k.fam),
    ensures key_eq(key_of_p(rel_of(k)), k),
{
    lemma_lits();
    let rel = rel_of(k);
    match k.fam {
        Fam::Manifest => {
            lemma_starts_with_cat(lit_manifests(), k.x);
            assert(rel.len() > 10);
        }
        Fam::Chunk => {
            lemma_starts_with_cat(lit_chunks(), k.x);
            assert(rel[0] == 99u8);
            lemma_not_starts(rel, lit_manifests(), 0);
        }
        _ => {
            lemma_segs_roundtrip(k);
            let sg = segs_of(k);
            lemma_split_join(sg);
            assert(split(rel) =~= sg);
            if sg.len() == 1 {
                assert(rel =~= sg[0]);
            } else {
                assert(rel =~= sg[0] + seq![47u8] + join(sg.skip(1)));
            }
            assert(sg[0].len() >= 1);
            assert(rel[0] == sg[0][0]);
            if sg[0].len() == 1 && sg.len() > 1 { assert(rel[1] == 47u8); }
            lemma_not_starts(rel, lit_chunks(), 0);
            if rel[0] == 109u8 { lemma_not_starts(rel, lit_manifests(), 1); } else { lemma_not_starts(rel, lit_manifests(), 0); }
        }
    }
}

pub proof fn thm_parse_build_d(k: Key)
    requires valid(k), is_d(k.fam),
    ensures key_eq(key_of_d(rel_of(k)), k),
{
    lemma_lits();
    lemma_lits_no_slash();
    lemma_pw_consts();
    lemma_valid_hex(k);
    let sg = segs_of(k);
    let rel = rel_of(k);
    match k.fam {
        Fam::Ix => {
            assert(sg.len() == 4);
        }
        _ => {
            assert(sg.len() == 3);
            assert(no_slash(k.x + lit_json())) by {
                lemma_cat_no_slash(k.x, lit_json());
            }
            let j = k.x + lit_json();
            assert(j.skip(j.len() - 5) =~= lit_json());
            assert(j.take(j.len() - 5) =~= k.x);
        }
    }
    assert(segs_ok(sg)) by {
        assert forall|i: int| 0 <= i < sg.len() implies no_slash(#[trigger] sg[i]) by { }
    }
    lemma_split_join(sg);
    assert(split(rel) =~= sg);
}

pub proof fn thm_build_parse_p(rel: Seq<u8>)
    requires key_of_p(rel).fam != Fam::Foreign,
    ensures
        valid(key_of_p(rel)),
        !is_d(key_of_p(rel).fam),
        rel_of(key_of_p(rel)) =~= rel,
{
    let k = key_of_p(rel);
    if starts_with(rel, lit_manifests()) && rel.len() > 10 {
        assert(rel =~= lit_manifests() + rel.skip(10));
    } else if starts_with(rel, lit_chunks()) {
        assert(rel =~= lit_chunks() + rel.skip(7));
    } else {
        lemma_split_no_slash(rel);
        lemma_segs_canonical(split(rel));
        lemma_join_split(rel);
    }
}

pub proof fn thm_build_parse_d(rel: Seq<u8>)
    requires key_of_d(rel).fam != Fam::Foreign,
    ensures
        valid(key_of_d(rel)),
        is_d(key_of_d(rel).fam),
        rel_of(key_of_d(rel)) =~= rel,
{
    lemma_pw_consts();
    lemma_lits();
    let k = key_of_d(rel);
    let sg = split(rel);
    lemma_split_no_slash(rel);
    lemma_join_split(rel);
    if sg.len() == 4 && sg[0] =~= lit_ix() && sg[1].len() > 0 && p_hex(sg[2], 32) && p_dec20(sg[3]) {
        lemma_digits_canon(sg[2], 16);
        lemma_digits_canon(sg[3], 10);
        assert(segs_of(k) =~~= sg);
    } else {
        let name = sg[2].take(sg[2].len() - 5);
        assert(sg[2] =~= name + lit_json());
        assert(segs_of(k) =~~= sg);
        assert(no_slash(name)) by {
            assert forall|i: int| 0 <= i < name.len() implies name[i] != 47u8 by { assert(name[i] == sg[2][i]); }
        }
    }
}


// ---------------------------------------------------------------------------------------------------------------------------------
// The parser.
// ---------------------------------------------------------------------------------------------------------------------------------

/// A byte range of the key.
#[derive(Debug, Clone, Copy)]
pub struct Span {
    pub a: usize,
    pub b: usize,
}

/// A parsed key without copying: the numbers decoded, the text fields as ranges of the key's bytes.
#[derive(Debug, Clone, Copy)]
pub struct Parsed {
    pub fam: Fam,
    pub h: u16,
    pub vol: Span,
    pub inc: u128,
    pub tok: u128,
    pub seq: u64,
    pub cid: u64,
    pub x: Span,
}

pub open spec fn span_ok(sp: Span, len: nat) -> bool {
    sp.a <= sp.b <= len
}

pub open spec fn parsed_ok(r: Parsed, len: nat) -> bool {
    span_ok(r.vol, len) && span_ok(r.x, len)
}

/// What a `Parsed` says about `s`.
pub open spec fn view(r: Parsed, s: Seq<u8>) -> Key {
    Key {
        fam: r.fam,
        h: r.h as int,
        vol: s.subrange(r.vol.a as int, r.vol.b as int),
        inc: r.inc as int,
        tok: r.tok as int,
        seq: r.seq as int,
        cid: r.cid as int,
        x: s.subrange(r.x.a as int, r.x.b as int),
    }
}

pub const NO_SPAN: Span = Span { a: 0, b: 0 };

pub open spec fn parsed_foreign() -> Parsed {
    Parsed { fam: Fam::Foreign, h: 0, vol: Span { a: 0, b: 0 }, inc: 0, tok: 0, seq: 0, cid: 0, x: Span { a: 0, b: 0 } }
}

/// `s[pos..]` begins with `lit`.
pub fn matches_at(s: &[u8], pos: usize, lit: &[u8]) -> (r: bool)
    requires pos <= s.len(),
    ensures r == (pos + lit.len() <= s.len() && s@.subrange(pos as int, pos + lit.len()) =~= lit@),
{
    if lit.len() > s.len() - pos {
        return false;
    }
    let mut j: usize = 0;
    while j < lit.len()
        invariant
            j <= lit.len(),
            pos + lit.len() <= s.len(),
            forall|k: int| 0 <= k < j ==> #[trigger] s@[pos + k] == lit@[k],
        decreases lit.len() - j,
    {
        if s[pos + j] != lit[j] {
            proof {
                assert(s@.subrange(pos as int, pos + lit.len())[j as int] == s@[pos + j as int]);
                assert(!(s@.subrange(pos as int, pos + lit.len()) =~= lit@));
            }
            return false;
        }
        j += 1;
    }
    proof {
        assert(s@.subrange(pos as int, pos + lit.len()) =~= lit@) by {
            assert forall|k: int| 0 <= k < lit.len() implies s@.subrange(pos as int, pos + lit.len())[k] == lit@[k] by {
                assert(s@[pos + k] == lit@[k]);
            }
        }
    }
    true
}

/// The segment `s[a..b]` is `lit`.
pub fn seg_is(s: &[u8], a: usize, b: usize, lit: &[u8]) -> (r: bool)
    requires a <= b <= s.len(),
    ensures r == (s@.subrange(a as int, b as int) =~= lit@),
{
    if b - a != lit.len() {
        return false;
    }
    let r = matches_at(s, a, lit);
    proof {
        if r { assert(s@.subrange(a as int, b as int) =~= lit@); }
    }
    r
}

pub proof fn lemma_dec_push(s: Seq<u8>, c: u8, r: int)
    ensures dec(s.push(c), r) == dec(s, r) * r + dig_val(c),
{
    assert(s.push(c).drop_last() =~= s);
}

/// Reads `s[a..b]` as digits of radix `r` (`b - a` digits, the value fits a `u128`).
#[allow(clippy::manual_range_contains)] // verus! exec code: Verus does not reason about Range::contains
pub fn read_digits(s: &[u8], a: usize, b: usize, r: u8) -> (out: (bool, u128))
    requires
        a <= b <= s.len(),
        r == 10 || r == 16,
        pw(r as int, (b - a) as nat) <= u128_end(),
    ensures
        out.0 == all_dig(s@.subrange(a as int, b as int), r as int),
        out.0 ==> out.1 == dec(s@.subrange(a as int, b as int), r as int),
{
    let mut acc: u128 = 0;
    let mut j: usize = a;
    proof { lemma_pw_pos(r as int, 0); }
    while j < b
        invariant
            a <= j <= b,
            b <= s.len(),
            r == 10 || r == 16,
            pw(r as int, (b - a) as nat) <= u128_end(),
            all_dig(s@.subrange(a as int, j as int), r as int),
            acc == dec(s@.subrange(a as int, j as int), r as int),
            0 <= acc < pw(r as int, (j - a) as nat),
        decreases b - j,
    {
        let c = s[j];
        let v: u128 = if 48 <= c && c <= 57 { (c - 48) as u128 } else if 97 <= c && c <= 102 { (c - 87) as u128 } else { 99 };
        if v >= r as u128 {
            proof {
                assert(s@.subrange(a as int, b as int)[(j - a) as int] == c);
                assert(!is_dig(c, r as int));
                assert(!all_dig(s@.subrange(a as int, b as int), r as int));
            }
            return (false, 0);
        }
        proof {
            let pre = s@.subrange(a as int, j as int);
            let post = s@.subrange(a as int, (j + 1) as int);
            assert(post =~= pre.push(c));
            lemma_dec_snoc_bound(pre, c, r as int);
            assert(pw(r as int, (j + 1 - a) as nat) == r as int * pw(r as int, (j - a) as nat));
            lemma_pw_mono(r as int, (j + 1 - a) as nat, (b - a) as nat);
            assert(all_dig(post, r as int)) by {
                assert forall|i: int| 0 <= i < post.len() implies is_dig(post[i], r as int) by {
                    if i < pre.len() { assert(post[i] == pre[i]); } else { assert(post[i] == c); }
                }
            }
            lemma_dec_push(pre, c, r as int);
        }
        acc = acc * (r as u128) + v;
        j += 1;
    }
    proof {
        assert(s@.subrange(a as int, b as int) =~= s@.subrange(a as int, j as int));
    }
    (true, acc)
}

proof fn lemma_dec_snoc_bound(pre: Seq<u8>, c: u8, r: int)
    requires 2 <= r <= 16, all_dig(pre, r), is_dig(c, r),
    ensures
        dec(pre, r) * r + dig_val(c) < pw(r, pre.len() + 1),
        dec(pre, r) * r + dig_val(c) >= 0,
{
    lemma_dec_bound(pre, r);
    let a = dec(pre, r);
    let v = dig_val(c);
    let p = pw(r, pre.len());
    assert(pw(r, pre.len() + 1) == r * p);
    assert(a * r + v < r * p) by (nonlinear_arith)
        requires 0 <= a < p, 0 <= v < r, r >= 2;
    assert(a * r + v >= 0) by (nonlinear_arith) requires a >= 0, v >= 0, r >= 2;
}


pub proof fn lemma_split_step(s: Seq<u8>, pos: int, e: int)
    requires
        0 <= pos <= e <= s.len(),
        forall|k: int| pos <= k < e ==> #[trigger] s[k] != 47u8,
        e == s.len() || s[e] == 47u8,
    ensures
        e == s.len() ==> split(s.skip(pos)) =~= seq![s.subrange(pos, e)],
        e < s.len() ==> split(s.skip(pos)) =~= seq![s.subrange(pos, e)] + split(s.skip(e + 1)),
{
    let a = s.subrange(pos, e);
    assert(no_slash(a)) by {
        assert forall|i: int| 0 <= i < a.len() implies a[i] != 47u8 by { assert(a[i] == s[pos + i]); }
    }
    if e == s.len() {
        assert(s.skip(pos) =~= a);
        lemma_split_one(a);
    } else {
        assert(s.skip(pos) =~= a + seq![47u8] + s.skip(e + 1));
        lemma_split_cons(a, s.skip(e + 1));
    }
}

/// The end of the segment that starts at `pos`: the next `/` or the end.
pub fn seg_end(s: &[u8], pos: usize) -> (e: usize)
    requires pos <= s.len(),
    ensures
        pos <= e <= s.len(),
        forall|k: int| pos <= k < e ==> #[trigger] s@[k] != 47u8,
        e == s.len() || s@[e as int] == 47u8,
{
    let mut e = pos;
    while e < s.len() && s[e] != 47u8
        invariant
            pos <= e <= s.len(),
            forall|k: int| pos <= k < e ==> #[trigger] s@[k] != 47u8,
        decreases s.len() - e,
    {
        e += 1;
    }
    e
}

/// Up to six segments of a key, as ranges.
pub struct Segs {
    pub ok: bool,
    pub n: usize,
    pub st: [usize; 6],
    pub en: [usize; 6],
}

/// `/`-split `s` into at most six segments. `ok` is false exactly when there are more.
#[verifier::spinoff_prover]
pub fn split_exec(s: &[u8]) -> (r: Segs)
    ensures
        r.ok ==> r.n == split(s@).len() && r.n <= 6 && r.n >= 1,
        r.ok ==> forall|i: int| 0 <= i < r.n ==> #[trigger] split(s@)[i] == s@.subrange(r.st@[i] as int, r.en@[i] as int) && r.st@[i] <= r.en@[i] <= s.len(),
        !r.ok ==> split(s@).len() > 6,
{
    let mut st: [usize; 6] = [0; 6];
    let mut en: [usize; 6] = [0; 6];
    let mut n: usize = 0;
    let mut pos: usize = 0;
    let ghost mut acc: Seq<Seq<u8>> = Seq::empty();
    proof {
        assert(s@.skip(0) =~= s@);
    }
    loop
        invariant
            n <= 6,
            pos <= s.len(),
            acc.len() == n,
            split(s@) =~= acc + split(s@.skip(pos as int)),
            forall|i: int| 0 <= i < n ==> #[trigger] acc[i] == s@.subrange(st@[i] as int, en@[i] as int) && st@[i] <= en@[i] <= s.len(),
        decreases s.len() - pos,
    {
        let e = seg_end(s, pos);
        proof {
            lemma_split_step(s@, pos as int, e as int);
            lemma_split_nonempty(s@.skip(pos as int));
        }
        if n == 6 {
            proof {
                assert(split(s@).len() == acc.len() + split(s@.skip(pos as int)).len());
            }
            return Segs { ok: false, n: 0, st, en };
        }
        let ghost old_acc = acc;
        let ghost old_n = n;
        st[n] = pos;
        en[n] = e;
        proof {
            acc = acc.push(s@.subrange(pos as int, e as int));
        }
        n += 1;
        proof {
            assert forall|i: int| 0 <= i < n implies #[trigger] acc[i] == s@.subrange(st@[i] as int, en@[i] as int) && st@[i] <= en@[i] <= s.len() by {
                if i < old_n { assert(acc[i] == old_acc[i]); }
            }
            if e < s.len() {
                assert(split(s@) =~= acc + split(s@.skip(e as int + 1)));
            }
        }
        if e == s.len() {
            proof {
                assert(split(s@) =~= acc);
            }
            return Segs { ok: true, n, st, en };
        }
        pos = e + 1;
    }
}


pub fn hex_seg(s: &[u8], a: usize, b: usize, w: usize) -> (r: Option<u128>)
    requires a <= b <= s.len(), w <= 32,
    ensures
        r.is_some() == p_hex(s@.subrange(a as int, b as int), w as nat),
        r.is_some() ==> r.unwrap() == dec(s@.subrange(a as int, b as int), 16) && 0 <= r.unwrap() < pw(16, w as nat),
{
    if b - a != w {
        return None;
    }
    proof {
        lemma_pw_consts();
        lemma_pw_mono(16, w as nat, 32);
    }
    let (ok, v) = read_digits(s, a, b, 16);
    proof {
        if ok { lemma_dec_bound(s@.subrange(a as int, b as int), 16); }
    }
    if ok { Some(v) } else { None }
}

pub fn dec20_seg(s: &[u8], a: usize, b: usize) -> (r: Option<u64>)
    requires a <= b <= s.len(),
    ensures
        r.is_some() == p_dec20(s@.subrange(a as int, b as int)),
        r.is_some() ==> r.unwrap() == dec(s@.subrange(a as int, b as int), 10),
{
    if b - a != 20 {
        return None;
    }
    proof { lemma_pw_consts(); }
    let (ok, v) = read_digits(s, a, b, 10);
    if !ok || v > u64::MAX as u128 {
        return None;
    }
    Some(v as u64)
}

/// `{seq:020}.{cid:016x}`
pub fn seqcid_seg(s: &[u8], a: usize, b: usize) -> (r: Option<(u64, u64)>)
    requires a <= b <= s.len(),
    ensures
        r.is_some() == p_seqcid(s@.subrange(a as int, b as int)),
        r.is_some() ==> r.unwrap().0 == dec(s@.subrange(a as int, b as int).take(20), 10)
            && r.unwrap().1 == dec(s@.subrange(a as int, b as int).skip(21), 16),
{
    if b - a != 37 || s[a + 20] != 46u8 {
        return None;
    }
    let ghost sub = s@.subrange(a as int, b as int);
    proof {
        assert(sub.take(20) =~= s@.subrange(a as int, (a + 20) as int));
        assert(sub.skip(21) =~= s@.subrange((a + 21) as int, b as int));
        assert(sub[20] == s@[a as int + 20]);
    }
    let q = dec20_seg(s, a, a + 20);
    let c = hex_seg(s, a + 21, b, 16);
    match (q, c) {
        (Some(qv), Some(cv)) => {
            proof {
                lemma_pw_consts();
            }
            Some((qv, cv as u64))
        }
        _ => None,
    }
}

/// `{seq:020}.tomb`
pub fn tomb_seg(s: &[u8], a: usize, b: usize) -> (r: Option<u64>)
    requires a <= b <= s.len(),
    ensures
        r.is_some() == p_tomb(s@.subrange(a as int, b as int)),
        r.is_some() ==> r.unwrap() == dec(s@.subrange(a as int, b as int).take(20), 10),
{
    if b - a != 25 {
        return None;
    }
    let ghost sub = s@.subrange(a as int, b as int);
    let q = dec20_seg(s, a, a + 20);
    let tomb: [u8; 5] = [46u8, 116u8, 111u8, 109u8, 98u8];
    proof {
        assert(tomb@ =~= lit_tomb());
        assert(sub.take(20) =~= s@.subrange(a as int, (a + 20) as int));
        assert(sub.skip(20) =~= s@.subrange((a + 20) as int, b as int));
    }
    if !seg_is(s, a + 20, b, tomb.as_slice()) {
        return None;
    }
    q
}

/// `{inc:032x}.purged`
pub fn purged_seg(s: &[u8], a: usize, b: usize) -> (r: Option<u128>)
    requires a <= b <= s.len(),
    ensures
        r.is_some() == p_purged(s@.subrange(a as int, b as int)),
        r.is_some() ==> r.unwrap() == dec(s@.subrange(a as int, b as int).take(32), 16),
{
    if b - a != 39 {
        return None;
    }
    let ghost sub = s@.subrange(a as int, b as int);
    let q = hex_seg(s, a, a + 32, 32);
    let purged: [u8; 7] = [46u8, 112u8, 117u8, 114u8, 103u8, 101u8, 100u8];
    proof {
        assert(purged@ =~= lit_purged());
        assert(sub.take(32) =~= s@.subrange(a as int, (a + 32) as int));
        assert(sub.skip(32) =~= s@.subrange((a + 32) as int, b as int));
    }
    if !seg_is(s, a + 32, b, purged.as_slice()) {
        return None;
    }
    q
}


fn is_h(s: &[u8], a: usize, b: usize) -> (r: bool)
    requires a <= b <= s.len(),
    ensures r == (s@.subrange(a as int, b as int) =~= lit_h()),
{
    let l: [u8; 1] = [104u8];
    proof { assert(l@ =~= lit_h()); }
    seg_is(s, a, b, l.as_slice())
}

fn is_m(s: &[u8], a: usize, b: usize) -> (r: bool)
    requires a <= b <= s.len(),
    ensures r == (s@.subrange(a as int, b as int) =~= lit_m()),
{
    let l: [u8; 1] = [109u8];
    proof { assert(l@ =~= lit_m()); }
    seg_is(s, a, b, l.as_slice())
}

fn is_p(s: &[u8], a: usize, b: usize) -> (r: bool)
    requires a <= b <= s.len(),
    ensures r == (s@.subrange(a as int, b as int) =~= lit_p()),
{
    let l: [u8; 1] = [112u8];
    proof { assert(l@ =~= lit_p()); }
    seg_is(s, a, b, l.as_slice())
}

fn is_s(s: &[u8], a: usize, b: usize) -> (r: bool)
    requires a <= b <= s.len(),
    ensures r == (s@.subrange(a as int, b as int) =~= lit_s()),
{
    let l: [u8; 1] = [115u8];
    proof { assert(l@ =~= lit_s()); }
    seg_is(s, a, b, l.as_slice())
}

fn is_so(s: &[u8], a: usize, b: usize) -> (r: bool)
    requires a <= b <= s.len(),
    ensures r == (s@.subrange(a as int, b as int) =~= lit_so()),
{
    let l: [u8; 2] = [115u8, 111u8];
    proof { assert(l@ =~= lit_so()); }
    seg_is(s, a, b, l.as_slice())
}

fn is_gc_pass(s: &[u8], a: usize, b: usize) -> (r: bool)
    requires a <= b <= s.len(),
    ensures r == (s@.subrange(a as int, b as int) =~= lit_gc_pass()),
{
    let l: [u8; 7] = [103u8, 99u8, 46u8, 112u8, 97u8, 115u8, 115u8];
    proof { assert(l@ =~= lit_gc_pass()); }
    seg_is(s, a, b, l.as_slice())
}

fn is_gc_lease(s: &[u8], a: usize, b: usize) -> (r: bool)
    requires a <= b <= s.len(),
    ensures r == (s@.subrange(a as int, b as int) =~= lit_gc_lease()),
{
    let l: [u8; 8] = [103u8, 99u8, 46u8, 108u8, 101u8, 97u8, 115u8, 101u8];
    proof { assert(l@ =~= lit_gc_lease()); }
    seg_is(s, a, b, l.as_slice())
}

fn is_store_pair(s: &[u8], a: usize, b: usize) -> (r: bool)
    requires a <= b <= s.len(),
    ensures r == (s@.subrange(a as int, b as int) =~= lit_store_pair()),
{
    let l: [u8; 10] = [115u8, 116u8, 111u8, 114u8, 101u8, 46u8, 112u8, 97u8, 105u8, 114u8];
    proof { assert(l@ =~= lit_store_pair()); }
    seg_is(s, a, b, l.as_slice())
}

fn is_ix(s: &[u8], a: usize, b: usize) -> (r: bool)
    requires a <= b <= s.len(),
    ensures r == (s@.subrange(a as int, b as int) =~= lit_ix()),
{
    let l: [u8; 2] = [105u8, 120u8];
    proof { assert(l@ =~= lit_ix()); }
    seg_is(s, a, b, l.as_slice())
}

fn is_index(s: &[u8], a: usize, b: usize) -> (r: bool)
    requires a <= b <= s.len(),
    ensures r == (s@.subrange(a as int, b as int) =~= lit_index()),
{
    let l: [u8; 5] = [105u8, 110u8, 100u8, 101u8, 120u8];
    proof { assert(l@ =~= lit_index()); }
    seg_is(s, a, b, l.as_slice())
}

fn is_images(s: &[u8], a: usize, b: usize) -> (r: bool)
    requires a <= b <= s.len(),
    ensures r == (s@.subrange(a as int, b as int) =~= lit_images()),
{
    let l: [u8; 6] = [105u8, 109u8, 97u8, 103u8, 101u8, 115u8];
    proof { assert(l@ =~= lit_images()); }
    seg_is(s, a, b, l.as_slice())
}

fn is_closed(s: &[u8], a: usize, b: usize) -> (r: bool)
    requires a <= b <= s.len(),
    ensures r == (s@.subrange(a as int, b as int) =~= lit_closed()),
{
    let l: [u8; 6] = [99u8, 108u8, 111u8, 115u8, 101u8, 100u8];
    proof { assert(l@ =~= lit_closed()); }
    seg_is(s, a, b, l.as_slice())
}

/// Exec of `snap_seg_ok`/`snap_seg_val`.
#[cfg(not(feature = "mut_classify_ignores_suffix"))]
fn snap_seg(s: &[u8], a: usize, b: usize) -> (r: Option<u64>)
    requires a <= b <= s.len(),
    ensures r.is_some() == snap_seg_ok(s@.subrange(a as int, b as int)), r.is_some() ==> r.unwrap() == snap_seg_val(s@.subrange(a as int, b as int)),
{
    dec20_seg(s, a, b)
}

#[cfg(feature = "mut_classify_ignores_suffix")]
fn snap_seg(s: &[u8], a: usize, b: usize) -> (r: Option<u64>)
    requires a <= b <= s.len(),
    ensures r.is_some() == snap_seg_ok(s@.subrange(a as int, b as int)), r.is_some() ==> r.unwrap() == snap_seg_val(s@.subrange(a as int, b as int)),
{
    if b - a < 20 {
        return None;
    }
    proof { assert(s@.subrange(a as int, b as int).take(20) =~= s@.subrange(a as int, (a + 20) as int)); }
    dec20_seg(s, a, a + 20)
}

/// Exec of `read_inc`.
#[cfg(not(feature = "mut_nonce_dropped_from_key"))]
fn keep_inc(i: u128) -> (r: u128)
    ensures r as int == read_inc(i as int),
{
    i
}

#[cfg(feature = "mut_nonce_dropped_from_key")]
fn keep_inc(i: u128) -> (r: u128)
    ensures r as int == read_inc(i as int),
{
    0
}

/// Exec of `inc_tomb_fam`.
#[cfg(not(feature = "mut_inc_tomb_parses_as_snapshot"))]
fn inc_tomb_family() -> (f: Fam)
    ensures f == inc_tomb_fam(),
{
    Fam::IncTomb
}

#[cfg(feature = "mut_inc_tomb_parses_as_snapshot")]
fn inc_tomb_family() -> (f: Fam)
    ensures f == inc_tomb_fam(),
{
    Fam::Snap
}

/// The key a split key is (`key_of_segs`).
#[verifier::spinoff_prover]
#[allow(clippy::collapsible_if)] // verus! exec code: Verus has no let chains
pub fn parse_segs(s: &[u8], g: &Segs) -> (r: Parsed)
    requires
        g.ok,
        g.n == split(s@).len(),
        g.n <= 6,
        g.n >= 1,
        forall|i: int| 0 <= i < g.n ==> #[trigger] split(s@)[i] == s@.subrange(g.st@[i] as int, g.en@[i] as int) && g.st@[i] <= g.en@[i] <= s.len(),
    ensures
        parsed_ok(r, s.len() as nat),
        key_eq(view(r, s@), key_of_segs(split(s@))),
{
    let n = g.n;
    proof { lemma_pw_consts(); lemma_lits(); }
    // Head
    if n == 3 && is_h(s, g.st[0], g.en[0]) && g.en[2] > g.st[2] {
        if let Some(hv) = hex_seg(s, g.st[1], g.en[1], 4) {
            return Parsed { fam: Fam::Head, h: hv as u16, vol: Span { a: g.st[2], b: g.en[2] }, inc: 0, tok: 0, seq: 0, cid: 0, x: NO_SPAN };
        }
    }
    // Spill and Pack
    if n == 6 && g.en[2] > g.st[2] && (is_m(s, g.st[0], g.en[0]) || is_p(s, g.st[0], g.en[0])) {
        if let Some(hv) = hex_seg(s, g.st[1], g.en[1], 4) {
            if let Some(iv) = hex_seg(s, g.st[3], g.en[3], 32) {
                if let Some(tv) = hex_seg(s, g.st[4], g.en[4], 32) {
                    if let Some((sv, cv)) = seqcid_seg(s, g.st[5], g.en[5]) {
                        let pack = is_p(s, g.st[0], g.en[0]);
                        return Parsed {
                            fam: if pack { Fam::Pack } else { Fam::Spill },
                            h: hv as u16, vol: Span { a: g.st[2], b: g.en[2] }, inc: keep_inc(iv), tok: tv, seq: sv, cid: cv, x: NO_SPAN,
                        };
                    }
                }
            }
        }
    }
    // Snap and Tomb
    if n == 5 && is_s(s, g.st[0], g.en[0]) && g.en[2] > g.st[2] {
        if let Some(hv) = hex_seg(s, g.st[1], g.en[1], 4) {
            if let Some(iv) = hex_seg(s, g.st[3], g.en[3], 32) {
                if let Some(sv) = snap_seg(s, g.st[4], g.en[4]) {
                    return Parsed { fam: Fam::Snap, h: hv as u16, vol: Span { a: g.st[2], b: g.en[2] }, inc: iv, tok: 0, seq: sv, cid: 0, x: NO_SPAN };
                }
                if let Some(sv) = tomb_seg(s, g.st[4], g.en[4]) {
                    return Parsed { fam: Fam::Tomb, h: hv as u16, vol: Span { a: g.st[2], b: g.en[2] }, inc: iv, tok: 0, seq: sv, cid: 0, x: NO_SPAN };
                }
            }
        }
    }
    // IncTomb
    if n == 4 && is_s(s, g.st[0], g.en[0]) && g.en[2] > g.st[2] {
        if let Some(hv) = hex_seg(s, g.st[1], g.en[1], 4) {
            if let Some(iv) = purged_seg(s, g.st[3], g.en[3]) {
                return Parsed { fam: inc_tomb_family(), h: hv as u16, vol: Span { a: g.st[2], b: g.en[2] }, inc: iv, tok: 0, seq: 0, cid: 0, x: NO_SPAN };
            }
        }
    }
    // Owner and OwnerClosed
    if n == 6 && is_so(s, g.st[0], g.en[0]) && g.en[2] > g.st[2] && g.en[4] > g.st[4] {
        if let Some(hv) = hex_seg(s, g.st[1], g.en[1], 4) {
            if let Some(iv) = hex_seg(s, g.st[3], g.en[3], 32) {
                if let Some(sv) = dec20_seg(s, g.st[5], g.en[5]) {
                    return Parsed {
                        fam: Fam::Owner, h: hv as u16, vol: Span { a: g.st[2], b: g.en[2] }, inc: iv, tok: 0, seq: sv, cid: 0,
                        x: Span { a: g.st[4], b: g.en[4] },
                    };
                }
                if is_closed(s, g.st[5], g.en[5]) {
                    return Parsed {
                        fam: Fam::OwnerClosed, h: hv as u16, vol: Span { a: g.st[2], b: g.en[2] }, inc: iv, tok: 0, seq: 0, cid: 0,
                        x: Span { a: g.st[4], b: g.en[4] },
                    };
                }
            }
        }
    }
    // GcPass
    if n == 4 && is_gc_pass(s, g.st[0], g.en[0]) && g.en[1] > g.st[1] {
        if let Some(iv) = hex_seg(s, g.st[2], g.en[2], 32) {
            if let Some(sv) = dec20_seg(s, g.st[3], g.en[3]) {
                return Parsed {
                    fam: Fam::GcPass, h: 0, vol: NO_SPAN, inc: iv, tok: 0, seq: sv, cid: 0, x: Span { a: g.st[1], b: g.en[1] },
                };
            }
        }
    }
    if n == 1 && is_gc_lease(s, g.st[0], g.en[0]) {
        return Parsed { fam: Fam::GcLease, h: 0, vol: NO_SPAN, inc: 0, tok: 0, seq: 0, cid: 0, x: NO_SPAN };
    }
    if n == 1 && is_store_pair(s, g.st[0], g.en[0]) {
        return Parsed { fam: Fam::StorePair, h: 0, vol: NO_SPAN, inc: 0, tok: 0, seq: 0, cid: 0, x: NO_SPAN };
    }
    Parsed { fam: Fam::Foreign, h: 0, vol: NO_SPAN, inc: 0, tok: 0, seq: 0, cid: 0, x: NO_SPAN }
}


/// The key below `P/` (`key_of_p`).
pub fn parse_p(rel: &[u8]) -> (r: Parsed)
    ensures
        parsed_ok(r, rel.len() as nat),
        key_eq(view(r, rel@), key_of_p(rel@)),
{
    let manifests: [u8; 10] = [109u8, 97u8, 110u8, 105u8, 102u8, 101u8, 115u8, 116u8, 115u8, 47u8];
    let chunks: [u8; 7] = [99u8, 104u8, 117u8, 110u8, 107u8, 115u8, 47u8];
    proof {
        assert(manifests@ =~= lit_manifests());
        assert(chunks@ =~= lit_chunks());
    }
    if rel.len() > 10 && matches_at(rel, 0, manifests.as_slice()) {
        return Parsed { fam: Fam::Manifest, h: 0, vol: NO_SPAN, inc: 0, tok: 0, seq: 0, cid: 0, x: Span { a: 10, b: rel.len() } };
    }
    if matches_at(rel, 0, chunks.as_slice()) {
        return Parsed { fam: Fam::Chunk, h: 0, vol: NO_SPAN, inc: 0, tok: 0, seq: 0, cid: 0, x: Span { a: 7, b: rel.len() } };
    }
    let g = split_exec(rel);
    if !g.ok {
        return Parsed { fam: Fam::Foreign, h: 0, vol: NO_SPAN, inc: 0, tok: 0, seq: 0, cid: 0, x: NO_SPAN };
    }
    parse_segs(rel, &g)
}

/// The key below `D/` (`key_of_d`).
#[verifier::spinoff_prover]
#[allow(clippy::collapsible_if)] // verus! exec code: Verus has no let chains
pub fn parse_d(rel: &[u8]) -> (r: Parsed)
    ensures
        parsed_ok(r, rel.len() as nat),
        key_eq(view(r, rel@), key_of_d(rel@)),
{
    let g = split_exec(rel);
    proof { lemma_pw_consts(); }
    let foreign = Parsed { fam: Fam::Foreign, h: 0, vol: NO_SPAN, inc: 0, tok: 0, seq: 0, cid: 0, x: NO_SPAN };
    if !g.ok {
        return foreign;
    }
    let n = g.n;
    if n == 4 && is_ix(rel, g.st[0], g.en[0]) && g.en[1] > g.st[1] {
        if let Some(iv) = hex_seg(rel, g.st[2], g.en[2], 32) {
            if let Some(sv) = dec20_seg(rel, g.st[3], g.en[3]) {
                return Parsed { fam: Fam::Ix, h: 0, vol: Span { a: g.st[1], b: g.en[1] }, inc: iv, tok: 0, seq: sv, cid: 0, x: NO_SPAN };
            }
        }
    }
    if n == 3 && is_index(rel, g.st[0], g.en[0]) && is_images(rel, g.st[1], g.en[1]) && g.en[2] - g.st[2] > 5 {
        let json: [u8; 5] = [46u8, 106u8, 115u8, 111u8, 110u8];
        proof {
            assert(json@ =~= lit_json());
            let sg2 = split(rel@)[2];
            assert(sg2 == rel@.subrange(g.st@[2] as int, g.en@[2] as int));
        }
        if seg_is(rel, g.en[2] - 5, g.en[2], json.as_slice()) {
            proof {
                let sg2 = split(rel@)[2];
                assert(sg2.skip(sg2.len() - 5) =~= rel@.subrange(g.en@[2] as int - 5, g.en@[2] as int));
                assert(sg2.take(sg2.len() - 5) =~= rel@.subrange(g.st@[2] as int, g.en@[2] as int - 5));
            }
            return Parsed { fam: Fam::Image, h: 0, vol: NO_SPAN, inc: 0, tok: 0, seq: 0, cid: 0, x: Span { a: g.st[2], b: g.en[2] - 5 } };
        }
    }
    foreign
}

fn shift(r: Parsed, off: usize) -> (o: Parsed)
    requires r.vol.a <= r.vol.b, r.x.a <= r.x.b, r.vol.b + off <= usize::MAX, r.x.b + off <= usize::MAX,
    ensures
        o.fam == r.fam, o.h == r.h, o.inc == r.inc, o.tok == r.tok, o.seq == r.seq, o.cid == r.cid,
        o.vol.a == r.vol.a + off, o.vol.b == r.vol.b + off, o.x.a == r.x.a + off, o.x.b == r.x.b + off,
{
    Parsed {
        fam: r.fam, h: r.h, inc: r.inc, tok: r.tok, seq: r.seq, cid: r.cid,
        vol: Span { a: r.vol.a + off, b: r.vol.b + off },
        x: Span { a: r.x.a + off, b: r.x.b + off },
    }
}

/// The family and fields of `key`, a key under the pool prefix `p` or the database prefix `d` (`key_of`). A key under neither is `Foreign`.
/// The spans index `key`.
pub fn parse(p: &[u8], d: &[u8], key: &[u8]) -> (r: Parsed)
    ensures
        parsed_ok(r, key.len() as nat),
        key_eq(view(r, key@), key_of(p@, d@, key@)),
{
    let foreign = Parsed { fam: Fam::Foreign, h: 0, vol: NO_SPAN, inc: 0, tok: 0, seq: 0, cid: 0, x: NO_SPAN };
    if key.len() > p.len() && matches_at(key, 0, p) && key[p.len()] == 47u8 {
        let off = p.len() + 1;
        let rel = vstd::slice::slice_subrange(key, off, key.len());
        let r = parse_p(rel);
        proof {
            assert(key@.subrange(0, p@.len() as int + 1) =~= p@ + seq![47u8]);
            assert(rel@ =~= key@.skip(off as int));
        }
        let o = shift(r, off);
        proof {
            assert(view(o, key@).vol =~= view(r, rel@).vol);
            assert(view(o, key@).x =~= view(r, rel@).x);
        }
        return o;
    }
    if key.len() > d.len() && matches_at(key, 0, d) && key[d.len()] == 47u8 {
        let off = d.len() + 1;
        let rel = vstd::slice::slice_subrange(key, off, key.len());
        let r = parse_d(rel);
        proof {
            assert(key@.subrange(0, d@.len() as int + 1) =~= d@ + seq![47u8]);
            assert(rel@ =~= key@.skip(off as int));
        }
        let o = shift(r, off);
        proof {
            assert(view(o, key@).vol =~= view(r, rel@).vol);
            assert(view(o, key@).x =~= view(r, rel@).x);
        }
        return o;
    }
    proof {
        assert(!starts_with(key@, p@ + seq![47u8])) by {
            if starts_with(key@, p@ + seq![47u8]) {
                assert(key@.subrange(0, p@.len() as int + 1)[p@.len() as int] == key@[p@.len() as int]);
            }
        }
        assert(!starts_with(key@, d@ + seq![47u8])) by {
            if starts_with(key@, d@ + seq![47u8]) {
                assert(key@.subrange(0, d@.len() as int + 1)[d@.len() as int] == key@[d@.len() as int]);
            }
        }
    }
    foreign
}


// ---------------------------------------------------------------------------------------------------------------------------------
// The builders.
// ---------------------------------------------------------------------------------------------------------------------------------

proof fn lemma_pw_step(r: int, k: nat)
    ensures pw(r, k + 1) == r * pw(r, k),
{
}

/// Appends `n` as exactly `w` zero-padded digits of radix `r` (`enc`).
#[verifier::spinoff_prover]
#[allow(clippy::assign_op_pattern)] // verus! exec code: keep the form Verus verifies
pub fn push_enc(out: &mut Vec<u8>, n: u128, w: usize, rad: u128)
    requires
        rad == 10 || rad == 16,
        1 <= w <= 32,
        (n as int) < pw(rad as int, w as nat),
        pw(rad as int, w as nat) <= u128_end(),
    ensures
        final(out)@ =~= old(out)@ + enc(n as int, w as nat, rad as int),
{
    let ghost start = out@;
    let mut d: u128 = 1;
    let mut k: usize = 0;
    proof {
        lemma_pw_pos(rad as int, 0);
        assert(pw(rad as int, w as nat) == rad as int * pw(rad as int, (w - 1) as nat));
        lemma_pw_pos(rad as int, (w - 1) as nat);
    }
    while k + 1 < w
        invariant
            k + 1 <= w,
            rad == 10 || rad == 16,
            d == pw(rad as int, k as nat),
            pw(rad as int, w as nat) <= u128_end(),
            pw(rad as int, w as nat) == rad as int * pw(rad as int, (w - 1) as nat),
        decreases w - k,
    {
        proof {
            lemma_pw_mono(rad as int, (k + 1) as nat, (w - 1) as nat);
            lemma_pw_pos(rad as int, (w - 1) as nat);
            lemma_pw_step(rad as int, k as nat);
            assert((k + 1) as nat == k as nat + 1);
            assert(pw(rad as int, (k + 1) as nat) <= pw(rad as int, (w - 1) as nat));
            assert(pw(rad as int, (w - 1) as nat) * 2 <= rad as int * pw(rad as int, (w - 1) as nat)) by (nonlinear_arith)
                requires rad >= 10, pw(rad as int, (w - 1) as nat) >= 1;
            let pk = pw(rad as int, k as nat);
            assert(pw(rad as int, k as nat + 1) == rad as int * pk);
            assert(d as int * rad as int == rad as int * pk) by (nonlinear_arith) requires d as int == pk;
            assert(d as int * rad as int == pw(rad as int, (k + 1) as nat));
            assert(pw(rad as int, w as nat) == rad as int * pw(rad as int, (w - 1) as nat));
            assert(d as int * rad as int <= u128::MAX as int);
        }
        d = d * rad;
        k += 1;
    }
    // d == rad^(w-1)
    proof {
        assert((w - 1) as nat == k as nat);
        lemma_pw_pos(rad as int, (w - 1) as nat);
    }
    let mut i: usize = 0;
    while i < w
        invariant
            i <= w,
            rad == 10 || rad == 16,
            1 <= w <= 32,
            0 <= n < pw(rad as int, w as nat),
            i < w ==> d == pw(rad as int, (w - 1 - i) as nat),
            i < w ==> d >= 1,
            out@ =~= start + enc(n as int, w as nat, rad as int).subrange(0, i as int),
        decreases w - i,
    {
        proof { lemma_pw_pos(rad as int, (w - 1 - i) as nat); }
        let dg: u128 = (n / d) % rad;
        proof { assert(rad == 10 || rad == 16);  assert(dg < rad); assert(dg < 16); }
        let c: u8 = if dg < 10 { 48u8 + dg as u8 } else { 87u8 + dg as u8 };
        proof {
            assert(dg < rad);
            assert(enc(n as int, w as nat, rad as int)[i as int] == dig_char((n as int / pw(rad as int, (w - 1 - i) as nat)) % rad as int));
            assert(c == dig_char(dg as int));
            assert(enc(n as int, w as nat, rad as int).subrange(0, i as int + 1) =~= enc(n as int, w as nat, rad as int).subrange(0, i as int).push(c));
        }
        out.push(c);
        if i + 1 < w {
            proof {
                lemma_pw_step(rad as int, (w - 2 - i) as nat);
                assert(pw(rad as int, (w - 1 - i) as nat) == rad as int * pw(rad as int, (w - 2 - i) as nat));
                vstd::arithmetic::div_mod::lemma_div_multiples_vanish(pw(rad as int, (w - 2 - i) as nat), rad as int);
                assert(d as int == rad as int * pw(rad as int, (w - 2 - i) as nat));
                lemma_pw_pos(rad as int, (w - 2 - i) as nat);
            }
            d = d / rad;
        }
        i += 1;
    }
    proof {
        assert(enc(n as int, w as nat, rad as int).subrange(0, w as int) =~= enc(n as int, w as nat, rad as int));
    }
}


proof fn lemma_join_unroll(sg: Seq<Seq<u8>>)
    ensures
        sg.len() == 1 ==> join(sg) =~= sg[0],
        sg.len() == 3 ==> join(sg) =~= sg[0] + seq![47u8] + sg[1] + seq![47u8] + sg[2],
        sg.len() == 4 ==> join(sg) =~= sg[0] + seq![47u8] + sg[1] + seq![47u8] + sg[2] + seq![47u8] + sg[3],
        sg.len() == 5 ==> join(sg) =~= sg[0] + seq![47u8] + sg[1] + seq![47u8] + sg[2] + seq![47u8] + sg[3] + seq![47u8] + sg[4],
        sg.len() == 6 ==> join(sg) =~= sg[0] + seq![47u8] + sg[1] + seq![47u8] + sg[2] + seq![47u8] + sg[3] + seq![47u8] + sg[4]
            + seq![47u8] + sg[5],
{
    if sg.len() >= 2 {
        let a = sg.skip(1);
        assert(join(sg) =~= sg[0] + seq![47u8] + join(a));
        if sg.len() >= 3 {
            let b = a.skip(1);
            assert(join(a) =~= a[0] + seq![47u8] + join(b));
            assert(a[0] == sg[1]);
            if sg.len() >= 4 {
                let c = b.skip(1);
                assert(join(b) =~= b[0] + seq![47u8] + join(c));
                assert(b[0] == sg[2]);
                if sg.len() >= 5 {
                    let d = c.skip(1);
                    assert(join(c) =~= c[0] + seq![47u8] + join(d));
                    assert(c[0] == sg[3]);
                    if sg.len() >= 6 {
                        let e = d.skip(1);
                        assert(join(d) =~= d[0] + seq![47u8] + join(e));
                        assert(d[0] == sg[4]);
                        assert(e.len() == 1 || sg.len() > 6);
                        if sg.len() == 6 { assert(e[0] == sg[5]); assert(join(e) =~= e[0]); }
                    } else {
                        assert(d.len() == 1);
                        assert(d[0] == sg[4]);
                    }
                } else {
                    assert(c.len() == 1);
                    assert(c[0] == sg[3]);
                }
            } else {
                assert(b.len() == 1);
                assert(b[0] == sg[2]);
            }
        } else {
            assert(a.len() == 1);
        }
    }
}


/// The fields of a key to build; `x` is the owner, rest, collector or image name.
pub struct KeyArgs<'a> {
    pub fam: Fam,
    pub h: u16,
    pub vol: &'a [u8],
    pub inc: u128,
    pub tok: u128,
    pub seq: u64,
    pub cid: u64,
    pub x: &'a [u8],
}

pub open spec fn args_key(a: KeyArgs) -> Key {
    Key { fam: a.fam, h: a.h as int, vol: a.vol@, inc: a.inc as int, tok: a.tok as int, seq: a.seq as int, cid: a.cid as int, x: a.x@ }
}

/// The full key: below the pool prefix `p`, or below the database prefix `d` for the families that live there.
pub open spec fn full_key(p: Seq<u8>, d: Seq<u8>, k: Key) -> Seq<u8> {
    (if is_d(k.fam) { d } else { p }) + seq![47u8] + rel_of(k)
}

#[verifier::spinoff_prover]
fn rel_manifest(out: &mut Vec<u8>, a: &KeyArgs)
    requires valid(args_key(*a)), a.fam == Fam::Manifest,
    ensures final(out)@ =~= old(out)@ + rel_of(args_key(*a)),
{
    let ghost k = args_key(*a);
    proof {
        lemma_pw_consts();
        lemma_lits();
        lemma_valid_hex(k);
        lemma_join_unroll(segs_of(k));
    }
    let l: [u8; 10] = [109u8, 97u8, 110u8, 105u8, 102u8, 101u8, 115u8, 116u8, 115u8, 47u8];
    out.extend_from_slice(l.as_slice());
    out.extend_from_slice(a.x);
    proof {
        assert(l@ =~= lit_manifests());
    }
}

#[verifier::spinoff_prover]
fn rel_chunk(out: &mut Vec<u8>, a: &KeyArgs)
    requires valid(args_key(*a)), a.fam == Fam::Chunk,
    ensures final(out)@ =~= old(out)@ + rel_of(args_key(*a)),
{
    let ghost k = args_key(*a);
    proof {
        lemma_pw_consts();
        lemma_lits();
        lemma_valid_hex(k);
        lemma_join_unroll(segs_of(k));
    }
    let l: [u8; 7] = [99u8, 104u8, 117u8, 110u8, 107u8, 115u8, 47u8];
    out.extend_from_slice(l.as_slice());
    out.extend_from_slice(a.x);
    proof {
        assert(l@ =~= lit_chunks());
    }
}

#[verifier::spinoff_prover]
fn rel_head(out: &mut Vec<u8>, a: &KeyArgs)
    requires valid(args_key(*a)), a.fam == Fam::Head,
    ensures final(out)@ =~= old(out)@ + rel_of(args_key(*a)),
{
    let ghost k = args_key(*a);
    proof {
        lemma_pw_consts();
        lemma_lits();
        lemma_valid_hex(k);
        lemma_join_unroll(segs_of(k));
    }
    let l: [u8; 1] = [104u8];
    out.extend_from_slice(l.as_slice());
    out.push(47u8);
    push_enc(out, a.h as u128, 4, 16);
    out.push(47u8);
    out.extend_from_slice(a.vol);
    proof {
        assert(l@ =~= lit_h());
    }
}

#[verifier::spinoff_prover]
fn rel_spill(out: &mut Vec<u8>, a: &KeyArgs)
    requires valid(args_key(*a)), a.fam == Fam::Spill,
    ensures final(out)@ =~= old(out)@ + rel_of(args_key(*a)),
{
    let ghost k = args_key(*a);
    proof {
        lemma_pw_consts();
        lemma_lits();
        lemma_valid_hex(k);
        lemma_join_unroll(segs_of(k));
    }
    let l: [u8; 1] = [109u8];
    out.extend_from_slice(l.as_slice());
    out.push(47u8);
    push_enc(out, a.h as u128, 4, 16);
    out.push(47u8);
    out.extend_from_slice(a.vol);
    out.push(47u8);
    push_enc(out, a.inc, 32, 16);
    out.push(47u8);
    push_enc(out, a.tok, 32, 16);
    out.push(47u8);
    push_enc(out, a.seq as u128, 20, 10);
    out.push(46u8);
    push_enc(out, a.cid as u128, 16, 16);
    proof {
        assert(l@ =~= lit_m());
    }
}

#[verifier::spinoff_prover]
fn rel_pack(out: &mut Vec<u8>, a: &KeyArgs)
    requires valid(args_key(*a)), a.fam == Fam::Pack,
    ensures final(out)@ =~= old(out)@ + rel_of(args_key(*a)),
{
    let ghost k = args_key(*a);
    proof {
        lemma_pw_consts();
        lemma_lits();
        lemma_valid_hex(k);
        lemma_join_unroll(segs_of(k));
    }
    let l: [u8; 1] = [112u8];
    out.extend_from_slice(l.as_slice());
    out.push(47u8);
    push_enc(out, a.h as u128, 4, 16);
    out.push(47u8);
    out.extend_from_slice(a.vol);
    out.push(47u8);
    push_enc(out, a.inc, 32, 16);
    out.push(47u8);
    push_enc(out, a.tok, 32, 16);
    out.push(47u8);
    push_enc(out, a.seq as u128, 20, 10);
    out.push(46u8);
    push_enc(out, a.cid as u128, 16, 16);
    proof {
        assert(l@ =~= lit_p());
    }
}

#[verifier::spinoff_prover]
fn rel_snap(out: &mut Vec<u8>, a: &KeyArgs)
    requires valid(args_key(*a)), a.fam == Fam::Snap,
    ensures final(out)@ =~= old(out)@ + rel_of(args_key(*a)),
{
    let ghost k = args_key(*a);
    proof {
        lemma_pw_consts();
        lemma_lits();
        lemma_valid_hex(k);
        lemma_join_unroll(segs_of(k));
    }
    let l: [u8; 1] = [115u8];
    out.extend_from_slice(l.as_slice());
    out.push(47u8);
    push_enc(out, a.h as u128, 4, 16);
    out.push(47u8);
    out.extend_from_slice(a.vol);
    out.push(47u8);
    push_enc(out, a.inc, 32, 16);
    out.push(47u8);
    push_enc(out, a.seq as u128, 20, 10);
    proof {
        assert(l@ =~= lit_s());
    }
}

#[verifier::spinoff_prover]
fn rel_tomb(out: &mut Vec<u8>, a: &KeyArgs)
    requires valid(args_key(*a)), a.fam == Fam::Tomb,
    ensures final(out)@ =~= old(out)@ + rel_of(args_key(*a)),
{
    let ghost k = args_key(*a);
    proof {
        lemma_pw_consts();
        lemma_lits();
        lemma_valid_hex(k);
        lemma_join_unroll(segs_of(k));
    }
    let l: [u8; 1] = [115u8];
    out.extend_from_slice(l.as_slice());
    out.push(47u8);
    push_enc(out, a.h as u128, 4, 16);
    out.push(47u8);
    out.extend_from_slice(a.vol);
    out.push(47u8);
    push_enc(out, a.inc, 32, 16);
    let lt: [u8; 5] = [46u8, 116u8, 111u8, 109u8, 98u8];
    out.push(47u8);
    push_enc(out, a.seq as u128, 20, 10);
    out.extend_from_slice(lt.as_slice());
    proof {
        assert(l@ =~= lit_s());
        assert(lt@ =~= lit_tomb());
    }
}

#[verifier::spinoff_prover]
fn rel_inc_tomb(out: &mut Vec<u8>, a: &KeyArgs)
    requires valid(args_key(*a)), a.fam == Fam::IncTomb,
    ensures final(out)@ =~= old(out)@ + rel_of(args_key(*a)),
{
    let ghost k = args_key(*a);
    proof {
        lemma_pw_consts();
        lemma_lits();
        lemma_valid_hex(k);
        lemma_join_unroll(segs_of(k));
    }
    let l: [u8; 1] = [115u8];
    out.extend_from_slice(l.as_slice());
    out.push(47u8);
    push_enc(out, a.h as u128, 4, 16);
    out.push(47u8);
    out.extend_from_slice(a.vol);
    out.push(47u8);
    push_enc(out, a.inc, 32, 16);
    let lp: [u8; 7] = [46u8, 112u8, 117u8, 114u8, 103u8, 101u8, 100u8];
    out.extend_from_slice(lp.as_slice());
    proof {
        assert(l@ =~= lit_s());
        assert(lp@ =~= lit_purged());
    }
}

#[verifier::spinoff_prover]
fn rel_owner(out: &mut Vec<u8>, a: &KeyArgs)
    requires valid(args_key(*a)), a.fam == Fam::Owner,
    ensures final(out)@ =~= old(out)@ + rel_of(args_key(*a)),
{
    let ghost k = args_key(*a);
    proof {
        lemma_pw_consts();
        lemma_lits();
        lemma_valid_hex(k);
        lemma_join_unroll(segs_of(k));
    }
    let l: [u8; 2] = [115u8, 111u8];
    out.extend_from_slice(l.as_slice());
    out.push(47u8);
    push_enc(out, a.h as u128, 4, 16);
    out.push(47u8);
    out.extend_from_slice(a.vol);
    out.push(47u8);
    push_enc(out, a.inc, 32, 16);
    out.push(47u8);
    out.extend_from_slice(a.x);
    out.push(47u8);
    push_enc(out, a.seq as u128, 20, 10);
    proof {
        assert(l@ =~= lit_so());
    }
}

#[verifier::spinoff_prover]
fn rel_owner_closed(out: &mut Vec<u8>, a: &KeyArgs)
    requires valid(args_key(*a)), a.fam == Fam::OwnerClosed,
    ensures final(out)@ =~= old(out)@ + rel_of(args_key(*a)),
{
    let ghost k = args_key(*a);
    proof {
        lemma_pw_consts();
        lemma_lits();
        lemma_valid_hex(k);
        lemma_join_unroll(segs_of(k));
    }
    let l: [u8; 2] = [115u8, 111u8];
    out.extend_from_slice(l.as_slice());
    out.push(47u8);
    push_enc(out, a.h as u128, 4, 16);
    out.push(47u8);
    out.extend_from_slice(a.vol);
    out.push(47u8);
    push_enc(out, a.inc, 32, 16);
    out.push(47u8);
    out.extend_from_slice(a.x);
    out.push(47u8);
    let lc: [u8; 6] = [99u8, 108u8, 111u8, 115u8, 101u8, 100u8];
    out.extend_from_slice(lc.as_slice());
    proof {
        assert(l@ =~= lit_so());
        assert(lc@ =~= lit_closed());
    }
}

#[verifier::spinoff_prover]
fn rel_gc_pass(out: &mut Vec<u8>, a: &KeyArgs)
    requires valid(args_key(*a)), a.fam == Fam::GcPass,
    ensures final(out)@ =~= old(out)@ + rel_of(args_key(*a)),
{
    let ghost k = args_key(*a);
    proof {
        lemma_pw_consts();
        lemma_lits();
        lemma_valid_hex(k);
        lemma_join_unroll(segs_of(k));
    }
    let l: [u8; 7] = [103u8, 99u8, 46u8, 112u8, 97u8, 115u8, 115u8];
    out.extend_from_slice(l.as_slice());
    out.push(47u8);
    out.extend_from_slice(a.x);
    out.push(47u8);
    push_enc(out, a.inc, 32, 16);
    out.push(47u8);
    push_enc(out, a.seq as u128, 20, 10);
    proof {
        assert(l@ =~= lit_gc_pass());
    }
}

#[verifier::spinoff_prover]
#[allow(unused_variables)]
fn rel_gc_lease(out: &mut Vec<u8>, a: &KeyArgs)
    requires valid(args_key(*a)), a.fam == Fam::GcLease,
    ensures final(out)@ =~= old(out)@ + rel_of(args_key(*a)),
{
    let ghost k = args_key(*a);
    proof {
        lemma_pw_consts();
        lemma_lits();
        lemma_valid_hex(k);
        lemma_join_unroll(segs_of(k));
    }
    let l: [u8; 8] = [103u8, 99u8, 46u8, 108u8, 101u8, 97u8, 115u8, 101u8];
    out.extend_from_slice(l.as_slice());
    proof {
        assert(l@ =~= lit_gc_lease());
    }
}

#[verifier::spinoff_prover]
#[allow(unused_variables)]
fn rel_store_pair(out: &mut Vec<u8>, a: &KeyArgs)
    requires valid(args_key(*a)), a.fam == Fam::StorePair,
    ensures final(out)@ =~= old(out)@ + rel_of(args_key(*a)),
{
    let ghost k = args_key(*a);
    proof {
        lemma_pw_consts();
        lemma_lits();
        lemma_valid_hex(k);
        lemma_join_unroll(segs_of(k));
    }
    let l: [u8; 10] = [115u8, 116u8, 111u8, 114u8, 101u8, 46u8, 112u8, 97u8, 105u8, 114u8];
    out.extend_from_slice(l.as_slice());
    proof {
        assert(l@ =~= lit_store_pair());
    }
}

#[verifier::spinoff_prover]
fn rel_ix(out: &mut Vec<u8>, a: &KeyArgs)
    requires valid(args_key(*a)), a.fam == Fam::Ix,
    ensures final(out)@ =~= old(out)@ + rel_of(args_key(*a)),
{
    let ghost k = args_key(*a);
    proof {
        lemma_pw_consts();
        lemma_lits();
        lemma_valid_hex(k);
        lemma_join_unroll(segs_of(k));
    }
    let l: [u8; 2] = [105u8, 120u8];
    out.extend_from_slice(l.as_slice());
    out.push(47u8);
    out.extend_from_slice(a.vol);
    out.push(47u8);
    push_enc(out, a.inc, 32, 16);
    out.push(47u8);
    push_enc(out, a.seq as u128, 20, 10);
    proof {
        assert(l@ =~= lit_ix());
    }
}

#[verifier::spinoff_prover]
fn rel_image(out: &mut Vec<u8>, a: &KeyArgs)
    requires valid(args_key(*a)), a.fam == Fam::Image,
    ensures final(out)@ =~= old(out)@ + rel_of(args_key(*a)),
{
    let ghost k = args_key(*a);
    proof {
        lemma_pw_consts();
        lemma_lits();
        lemma_valid_hex(k);
        lemma_join_unroll(segs_of(k));
    }
    let l: [u8; 5] = [105u8, 110u8, 100u8, 101u8, 120u8];
    let li: [u8; 6] = [105u8, 109u8, 97u8, 103u8, 101u8, 115u8];
    let lj: [u8; 5] = [46u8, 106u8, 115u8, 111u8, 110u8];
    out.extend_from_slice(l.as_slice());
    out.push(47u8);
    out.extend_from_slice(li.as_slice());
    out.push(47u8);
    out.extend_from_slice(a.x);
    out.extend_from_slice(lj.as_slice());
    proof {
        assert(l@ =~= lit_index());
        assert(li@ =~= lit_images());
        assert(lj@ =~= lit_json());
    }
}

/// The text of a key: `p/rel` or `d/rel`. The inverse of `parse`.
pub fn build(p: &[u8], d: &[u8], a: &KeyArgs) -> (out: Vec<u8>)
    requires valid(args_key(*a)),
    ensures out@ =~= full_key(p@, d@, args_key(*a)),
{
    let mut out: Vec<u8> = Vec::new();
    match a.fam {
        Fam::Ix | Fam::Image => out.extend_from_slice(d),
        _ => out.extend_from_slice(p),
    }
    out.push(47u8);
    match a.fam {
        Fam::Manifest => rel_manifest(&mut out, a),
        Fam::Chunk => rel_chunk(&mut out, a),
        Fam::Head => rel_head(&mut out, a),
        Fam::Spill => rel_spill(&mut out, a),
        Fam::Pack => rel_pack(&mut out, a),
        Fam::Snap => rel_snap(&mut out, a),
        Fam::Tomb => rel_tomb(&mut out, a),
        Fam::IncTomb => rel_inc_tomb(&mut out, a),
        Fam::Owner => rel_owner(&mut out, a),
        Fam::OwnerClosed => rel_owner_closed(&mut out, a),
        Fam::GcPass => rel_gc_pass(&mut out, a),
        Fam::GcLease => rel_gc_lease(&mut out, a),
        Fam::StorePair => rel_store_pair(&mut out, a),
        Fam::Ix => rel_ix(&mut out, a),
        Fam::Image => rel_image(&mut out, a),
        Fam::Foreign => {
            proof { assert(false); }
        }
    }
    out
}


// ---------------------------------------------------------------------------------------------------------------------------------
// The purge gate: what a purge may delete.
// ---------------------------------------------------------------------------------------------------------------------------------

/// A purge deletes no pack, spill or snapshot object (D13): the families only GC removes.
#[cfg(not(any(feature = "mut_purge_deletes_snapshot_object", feature = "mut_purge_refuses_manifest")))]
pub open spec fn purge_refused(f: Fam) -> bool {
    f == Fam::Pack || f == Fam::Spill || f == Fam::Chunk || f == Fam::Snap || f == Fam::Tomb || f == Fam::IncTomb
}

/// Mutation `mut_purge_deletes_snapshot_object`: the gate admits a snapshot object (the object, its tomb, the incarnation tomb).
#[cfg(feature = "mut_purge_deletes_snapshot_object")]
pub open spec fn purge_refused(f: Fam) -> bool {
    f == Fam::Pack || f == Fam::Spill || f == Fam::Chunk
}

/// Mutation `mut_purge_refuses_manifest`: the gate also refuses a manifest, which today's purge deletes (the liveness partner of the refusals).
#[cfg(feature = "mut_purge_refuses_manifest")]
pub open spec fn purge_refused(f: Fam) -> bool {
    f == Fam::Pack || f == Fam::Spill || f == Fam::Chunk || f == Fam::Snap || f == Fam::Tomb || f == Fam::IncTomb || f == Fam::Manifest
}

/// `/exports/`
pub open spec fn lit_exports() -> Seq<u8> {
    seq![47u8, 101u8, 120u8, 112u8, 111u8, 114u8, 116u8, 115u8, 47u8]
}

/// `{db}/exports/{pool}/{rel}`: a key of the pool `pool` (one path segment) that `key_of_p` reads as a refused family.
pub open spec fn pool_key(db: Seq<u8>, pool: Seq<u8>, rel: Seq<u8>) -> Seq<u8> {
    db + lit_exports() + pool + seq![47u8] + rel
}

pub open spec fn is_refused(db: Seq<u8>, key: Seq<u8>) -> bool {
    exists|pool: Seq<u8>, rel: Seq<u8>| no_slash(pool) && key == #[trigger] pool_key(db, pool, rel) && purge_refused(key_of_p(rel).fam)
}

proof fn lemma_exports_len()
    ensures lit_exports().len() == 9,
{
}

/// A decomposition of `key` as `pre + pool + / + rel` with a slash-free pool is determined by `key` and `pre`.
proof fn lemma_pool_unique(pre: Seq<u8>, p1: Seq<u8>, r1: Seq<u8>, p2: Seq<u8>, r2: Seq<u8>)
    requires
        no_slash(p1),
        no_slash(p2),
        pre + p1 + seq![47u8] + r1 =~= pre + p2 + seq![47u8] + r2,
    ensures
        p1 =~= p2,
        r1 =~= r2,
{
    let a = pre + p1 + seq![47u8] + r1;
    assert(a.skip(pre.len() as int) =~= p1 + seq![47u8] + r1);
    assert(a.skip(pre.len() as int) =~= p2 + seq![47u8] + r2);
    lemma_split_cons(p1, r1);
    lemma_split_cons(p2, r2);
    assert(split(p1 + seq![47u8] + r1) =~= split(p2 + seq![47u8] + r2));
    assert(seq![p1] + split(r1) =~= seq![p2] + split(r2));
    assert(p1 == p2) by {
        assert((seq![p1] + split(r1))[0] == p1);
        assert((seq![p2] + split(r2))[0] == p2);
    }
    assert(split(r1) =~= split(r2)) by {
        assert((seq![p1] + split(r1)).skip(1) =~= split(r1));
        assert((seq![p2] + split(r2)).skip(1) =~= split(r2));
    }
    lemma_join_split(r1);
    lemma_join_split(r2);
}

/// `true` exactly when a purge may delete `key`: it has one of the shapes today's deleters name ([`shape_segs`]) and is no refused family's key.
#[cfg(not(feature = "mut_purge_gate_admits_packs"))]
pub fn purge_allowed(db: &[u8], key: &[u8]) -> (r: bool)
    ensures r == purge_allowed_spec(db@, key@),
{
    shape_ok_impl(db, key) && purge_allowed_impl(db, key)
}

/// Mutation: the gate admits every key.
#[cfg(feature = "mut_purge_gate_admits_packs")]
pub fn purge_allowed(db: &[u8], key: &[u8]) -> (r: bool)
    ensures r == purge_allowed_spec(db@, key@),
{
    let _ = purge_allowed_impl(db, key);
    true
}

#[cfg(not(any(feature = "mut_purge_deletes_snapshot_object", feature = "mut_purge_refuses_manifest", feature = "mut_purge_gate_family_set_drifts")))]
#[allow(clippy::match_like_matches_macro)] // verus! exec code: keep the match form Verus verifies
fn is_refused_fam(f: Fam) -> (r: bool)
    ensures r == purge_refused(f),
{
    match f {
        Fam::Pack | Fam::Spill | Fam::Chunk | Fam::Snap | Fam::Tomb | Fam::IncTomb => true,
        _ => false,
    }
}

#[cfg(feature = "mut_purge_refuses_manifest")]
fn is_refused_fam(f: Fam) -> (r: bool)
    ensures r == purge_refused(f),
{
    match f {
        Fam::Pack | Fam::Spill | Fam::Chunk | Fam::Snap | Fam::Tomb | Fam::IncTomb | Fam::Manifest => true,
        _ => false,
    }
}

/// Mutation `mut_purge_gate_family_set_drifts`: the gate's family match refuses a manifest while `purge_refused` (the set the theorem
/// `thm_the_keys_a_purge_deletes_are_not_packs_or_snapshots` equates the gate with) does not.
#[cfg(feature = "mut_purge_gate_family_set_drifts")]
fn is_refused_fam(f: Fam) -> (r: bool)
    ensures r == purge_refused(f),
{
    match f {
        Fam::Pack | Fam::Spill | Fam::Chunk | Fam::Snap | Fam::Tomb | Fam::IncTomb | Fam::Manifest => true,
        _ => false,
    }
}

#[cfg(feature = "mut_purge_deletes_snapshot_object")]
fn is_refused_fam(f: Fam) -> (r: bool)
    ensures r == purge_refused(f),
{
    match f {
        Fam::Pack | Fam::Spill | Fam::Chunk => true,
        _ => false,
    }
}

#[verifier::spinoff_prover]
fn purge_allowed_impl(db: &[u8], key: &[u8]) -> (r: bool)
    ensures r == !is_refused(db@, key@),
{
    let exports: [u8; 9] = [47u8, 101u8, 120u8, 112u8, 111u8, 114u8, 116u8, 115u8, 47u8];
    proof { assert(exports@ =~= lit_exports()); }
    if !matches_at(key, 0, db) || !matches_at(key, db.len(), exports.as_slice()) {
        proof {
            if is_refused(db@, key@) {
                let (pool, rel) = choose|pool: Seq<u8>, rel: Seq<u8>| no_slash(pool) && key@ == pool_key(db@, pool, rel) && purge_refused(key_of_p(rel).fam);
                assert(key@.subrange(0, db@.len() as int) =~= db@);
                assert(key@.subrange(db@.len() as int, db@.len() as int + 9) =~= lit_exports());
            }
        }
        #[cfg(not(feature = "mut_purge_refuses_d_keys"))]
        return true;
        #[cfg(feature = "mut_purge_refuses_d_keys")]
        return false;
    }
    let start = db.len() + 9;
    let i = seg_end(key, start);
    if i == key.len() {
        proof {
            if is_refused(db@, key@) {
                let (pool, rel) = choose|pool: Seq<u8>, rel: Seq<u8>| no_slash(pool) && key@ == pool_key(db@, pool, rel) && purge_refused(key_of_p(rel).fam);
                let q = start as int + pool.len();
                assert(key@[q] == 47u8);
                assert(pool[q - start as int] == key@[q]) by { }
            }
        }
        return true;
    }
    let rel = vstd::slice::slice_subrange(key, i + 1, key.len());
    let pr = parse_p(rel);
    let r = !is_refused_fam(pr.fam);
    proof {
        let pool0 = key@.subrange(start as int, i as int);
        assert(no_slash(pool0)) by {
            assert forall|j: int| 0 <= j < pool0.len() implies pool0[j] != 47u8 by { assert(pool0[j] == key@[start as int + j]); }
        }
        assert(key@ =~= pool_key(db@, pool0, rel@)) by {
            assert(key@.subrange(0, db@.len() as int) =~= db@);
            assert(key@.subrange(db@.len() as int, start as int) =~= lit_exports());
        }
        if is_refused(db@, key@) {
            let (pool, rel2) = choose|pool: Seq<u8>, rel2: Seq<u8>| no_slash(pool) && key@ == pool_key(db@, pool, rel2) && purge_refused(key_of_p(rel2).fam);
            lemma_pool_unique(db@ + lit_exports(), pool0, rel@, pool, rel2);
            assert(rel@ =~= rel2);
            assert(purge_refused(pr.fam));
        } else {
            assert(!purge_refused(key_of_p(rel@).fam));
        }
    }
    r
}


// ---------------------------------------------------------------------------------------------------------------------------------
// The theorems.
// ---------------------------------------------------------------------------------------------------------------------------------

/// `p` and `d` keep the two sides apart: a key of a family under `D` does not begin with `P/`. (`P` is `{db}/exports/{pool}` and `D` is
/// `{db}`, so a `D` key is `{db}/ix/...` or `{db}/index/...`, and `{db}/exports/` is neither.)
pub open spec fn sides_apart(p: Seq<u8>, d: Seq<u8>, k: Key) -> bool {
    is_d(k.fam) ==> !starts_with(full_key(p, d, k), p + seq![47u8])
}

/// Every key the builders build is read back as the key (the completeness of the parser: it refuses no key a writer writes).
pub proof fn lemma_every_built_key_is_parsed(p: Seq<u8>, d: Seq<u8>, k: Key)
    requires valid(k), sides_apart(p, d, k),
    ensures key_eq(key_of(p, d, full_key(p, d, k)), k),
{
    let full = full_key(p, d, k);
    if is_d(k.fam) {
        assert(!starts_with(full, p + seq![47u8]));
        assert(starts_with(full, d + seq![47u8])) by {
            assert(full.subrange(0, d.len() as int + 1) =~= d + seq![47u8]);
        }
        assert(full.skip(d.len() as int + 1) =~= rel_of(k));
        thm_parse_build_d(k);
    } else {
        assert(starts_with(full, p + seq![47u8])) by {
            assert(full.subrange(0, p.len() as int + 1) =~= p + seq![47u8]);
        }
        assert(full.skip(p.len() as int + 1) =~= rel_of(k));
        thm_parse_build_p(k);
    }
}

/// Every key the parser reads is a key the builders build, and builds back to the same text.
pub proof fn thm_parse_is_canonical(p: Seq<u8>, d: Seq<u8>, key: Seq<u8>)
    requires key_of(p, d, key).fam != Fam::Foreign,
    ensures valid(key_of(p, d, key)), full_key(p, d, key_of(p, d, key)) =~= key,
{
    let k = key_of(p, d, key);
    if starts_with(key, p + seq![47u8]) {
        let rel = key.skip(p.len() as int + 1);
        thm_build_parse_p(rel);
        assert(key =~= p + seq![47u8] + rel) by {
            assert(key.subrange(0, p.len() as int + 1) =~= p + seq![47u8]);
        }
    } else {
        let rel = key.skip(d.len() as int + 1);
        thm_build_parse_d(rel);
        assert(key =~= d + seq![47u8] + rel) by {
            assert(key.subrange(0, d.len() as int + 1) =~= d + seq![47u8]);
        }
    }
}

/// No two different keys have the same text, so no two families (and no two incarnations, tokens or slots of one) share a key.
pub proof fn thm_key_grammar_disjoint(p: Seq<u8>, d: Seq<u8>, k1: Key, k2: Key)
    requires valid(k1), valid(k2), sides_apart(p, d, k1), sides_apart(p, d, k2), full_key(p, d, k1) =~= full_key(p, d, k2),
    ensures key_eq(k1, k2),
{
    lemma_every_built_key_is_parsed(p, d, k1);
    lemma_every_built_key_is_parsed(p, d, k2);
    assert(full_key(p, d, k1) == full_key(p, d, k2));
}

/// A purge refuses a key exactly when it is a refused family's key of the pool.
pub proof fn thm_the_keys_a_purge_deletes_are_not_packs_or_snapshots(db: Seq<u8>, pool: Seq<u8>, k: Key)
    requires valid(k), !is_d(k.fam), no_slash(pool),
    ensures is_refused(db, pool_key(db, pool, rel_of(k))) == purge_refused(k.fam),
{
    thm_parse_build_p(k);
    let key = pool_key(db, pool, rel_of(k));
    if is_refused(db, key) {
        let (pl, rel) = choose|pl: Seq<u8>, rel: Seq<u8>| no_slash(pl) && key == pool_key(db, pl, rel) && purge_refused(key_of_p(rel).fam);
        lemma_pool_unique(db + lit_exports(), pool, rel_of(k), pl, rel);
        assert(rel == rel_of(k));
        assert(key_of_p(rel_of(k)).fam == k.fam);
    }
    if purge_refused(k.fam) {
        assert(key_of_p(rel_of(k)).fam == k.fam);
        assert(key == pool_key(db, pool, rel_of(k)));
    }
}

/// A purge refuses every pack, spill, chunk and snapshot object (the object, its tomb, the incarnation tomb) of every pool: the families only
/// GC removes (D13). This is the property the gate exists for; `thm_the_keys_a_purge_deletes_are_not_packs_or_snapshots` says the gate
/// refuses exactly the families it names.
pub proof fn thm_a_purge_refuses_every_pack_and_snapshot_object(db: Seq<u8>, pool: Seq<u8>, k: Key)
    requires
        valid(k),
        no_slash(pool),
        k.fam == Fam::Pack || k.fam == Fam::Spill || k.fam == Fam::Chunk || k.fam == Fam::Snap || k.fam == Fam::Tomb || k.fam == Fam::IncTomb,
    ensures is_refused(db, pool_key(db, pool, rel_of(k))),
{
    thm_the_keys_a_purge_deletes_are_not_packs_or_snapshots(db, pool, k);
}

/// The keys under `D` are not under `{db}/exports/`, so a purge never refuses one.
pub proof fn thm_d_keys_are_not_refused(db: Seq<u8>, k: Key)
    requires valid(k), is_d(k.fam),
    ensures !is_refused(db, db + seq![47u8] + rel_of(k)),
{
    lemma_lits();
    lemma_lits_no_slash();
    lemma_pw_consts();
    lemma_valid_hex(k);
    let key = db + seq![47u8] + rel_of(k);
    assert(rel_of(k)[0] == 105u8) by {
        let sg = segs_of(k);
        lemma_join_unroll(sg);
        assert(sg[0].len() >= 1);
    }
    if is_refused(db, key) {
        let (pl, rel) = choose|pl: Seq<u8>, rel: Seq<u8>| no_slash(pl) && key == pool_key(db, pl, rel) && purge_refused(key_of_p(rel).fam);
        assert(key[db.len() as int + 1] == rel_of(k)[0]);
        assert(pool_key(db, pl, rel)[db.len() as int + 1] == lit_exports()[1]);
        assert(lit_exports()[1] == 101u8);
    }
}


// ---------------------------------------------------------------------------------------------------------------------------------
// Volume names, and the keys a purge deleted before the new layout.
// ---------------------------------------------------------------------------------------------------------------------------------

/// `manifests`
pub open spec fn name_manifests() -> Seq<u8> {
    seq![109u8, 97u8, 110u8, 105u8, 102u8, 101u8, 115u8, 116u8, 115u8]
}

/// `bases` (the literal directory a promote's base manifest lives in: `manifests/bases/{name}`)
pub open spec fn word_bases() -> Seq<u8> {
    seq![98u8, 97u8, 115u8, 101u8, 115u8]
}

/// `chunks`
pub open spec fn name_chunks() -> Seq<u8> {
    seq![99u8, 104u8, 117u8, 110u8, 107u8, 115u8]
}


/// A name that is the first segment of some family's key (s1: "h", "m", "p", "s", "so", "manifests", "index", "chunks", "gc.pass",
/// "gc.lease", "store.pair", and the `D` side's "ix").
#[cfg(not(feature = "mut_family_name_forgets_ix"))]
pub open spec fn family_name(s: Seq<u8>) -> bool {
    s =~= lit_h() || s =~= lit_m() || s =~= lit_p() || s =~= lit_s() || s =~= lit_so() || s =~= name_manifests() || s =~= lit_index()
        || s =~= name_chunks() || s =~= lit_gc_pass() || s =~= lit_gc_lease() || s =~= lit_store_pair() || s =~= lit_ix()
}

/// Mutation `mut_family_name_forgets_ix`: `ix` (the `D` side's index tree) is a free volume name.
#[cfg(feature = "mut_family_name_forgets_ix")]
pub open spec fn family_name(s: Seq<u8>) -> bool {
    s =~= lit_h() || s =~= lit_m() || s =~= lit_p() || s =~= lit_s() || s =~= lit_so() || s =~= name_manifests() || s =~= lit_index()
        || s =~= name_chunks() || s =~= lit_gc_pass() || s =~= lit_gc_lease() || s =~= lit_store_pair()
}

/// A volume name: `manifest_names`' rules (the character set, no sidecar or scratch shape) and no family's name.
pub open spec fn vol_name_ok(s: Seq<u8>) -> bool {
    crate::manifest_names::name_ok_spec(s) && !family_name(s)
}

/// `n` is exactly `lit`.
fn is_lit(n: &[u8], lit: &[u8]) -> (r: bool)
    ensures r == (n@ =~= lit@),
{
    let r = seg_is(n, 0, n.len(), lit);
    proof { assert(n@.subrange(0, n.len() as int) =~= n@); }
    r
}

/// `family_name` over bytes.
#[cfg(not(feature = "mut_family_name_forgets_ix"))]
pub fn family_name_exec(n: &[u8]) -> (r: bool)
    ensures r == family_name(n@),
{
    let h: [u8; 1] = [104u8];
    let m: [u8; 1] = [109u8];
    let p: [u8; 1] = [112u8];
    let s: [u8; 1] = [115u8];
    let so: [u8; 2] = [115u8, 111u8];
    let manifests: [u8; 9] = [109u8, 97u8, 110u8, 105u8, 102u8, 101u8, 115u8, 116u8, 115u8];
    let index: [u8; 5] = [105u8, 110u8, 100u8, 101u8, 120u8];
    let chunks: [u8; 6] = [99u8, 104u8, 117u8, 110u8, 107u8, 115u8];
    let gc_pass: [u8; 7] = [103u8, 99u8, 46u8, 112u8, 97u8, 115u8, 115u8];
    let gc_lease: [u8; 8] = [103u8, 99u8, 46u8, 108u8, 101u8, 97u8, 115u8, 101u8];
    let store_pair: [u8; 10] = [115u8, 116u8, 111u8, 114u8, 101u8, 46u8, 112u8, 97u8, 105u8, 114u8];
    let ix: [u8; 2] = [105u8, 120u8];
    proof {
        lemma_lits();
        assert(h@ =~= lit_h());
        assert(m@ =~= lit_m());
        assert(p@ =~= lit_p());
        assert(s@ =~= lit_s());
        assert(so@ =~= lit_so());
        assert(manifests@ =~= name_manifests());
        assert(index@ =~= lit_index());
        assert(chunks@ =~= name_chunks());
        assert(gc_pass@ =~= lit_gc_pass());
        assert(gc_lease@ =~= lit_gc_lease());
        assert(store_pair@ =~= lit_store_pair());
        assert(ix@ =~= lit_ix());
    }
    is_lit(n, h.as_slice())
        || is_lit(n, m.as_slice())
        || is_lit(n, p.as_slice())
        || is_lit(n, s.as_slice())
        || is_lit(n, so.as_slice())
        || is_lit(n, manifests.as_slice())
        || is_lit(n, index.as_slice())
        || is_lit(n, chunks.as_slice())
        || is_lit(n, gc_pass.as_slice())
        || is_lit(n, gc_lease.as_slice())
        || is_lit(n, store_pair.as_slice())
        || is_lit(n, ix.as_slice())
}

/// Mutation `mut_family_name_forgets_ix`: `ix` is a free volume name (the exec twin of the mutated spec).
#[cfg(feature = "mut_family_name_forgets_ix")]
pub fn family_name_exec(n: &[u8]) -> (r: bool)
    ensures r == family_name(n@),
{
    let h: [u8; 1] = [104u8];
    let m: [u8; 1] = [109u8];
    let p: [u8; 1] = [112u8];
    let s: [u8; 1] = [115u8];
    let so: [u8; 2] = [115u8, 111u8];
    let manifests: [u8; 9] = [109u8, 97u8, 110u8, 105u8, 102u8, 101u8, 115u8, 116u8, 115u8];
    let index: [u8; 5] = [105u8, 110u8, 100u8, 101u8, 120u8];
    let chunks: [u8; 6] = [99u8, 104u8, 117u8, 110u8, 107u8, 115u8];
    let gc_pass: [u8; 7] = [103u8, 99u8, 46u8, 112u8, 97u8, 115u8, 115u8];
    let gc_lease: [u8; 8] = [103u8, 99u8, 46u8, 108u8, 101u8, 97u8, 115u8, 101u8];
    let store_pair: [u8; 10] = [115u8, 116u8, 111u8, 114u8, 101u8, 46u8, 112u8, 97u8, 105u8, 114u8];
    proof {
        lemma_lits();
        assert(h@ =~= lit_h());
        assert(m@ =~= lit_m());
        assert(p@ =~= lit_p());
        assert(s@ =~= lit_s());
        assert(so@ =~= lit_so());
        assert(manifests@ =~= name_manifests());
        assert(index@ =~= lit_index());
        assert(chunks@ =~= name_chunks());
        assert(gc_pass@ =~= lit_gc_pass());
        assert(gc_lease@ =~= lit_gc_lease());
        assert(store_pair@ =~= lit_store_pair());
    }
    is_lit(n, h.as_slice())
        || is_lit(n, m.as_slice())
        || is_lit(n, p.as_slice())
        || is_lit(n, s.as_slice())
        || is_lit(n, so.as_slice())
        || is_lit(n, manifests.as_slice())
        || is_lit(n, index.as_slice())
        || is_lit(n, chunks.as_slice())
        || is_lit(n, gc_pass.as_slice())
        || is_lit(n, gc_lease.as_slice())
        || is_lit(n, store_pair.as_slice())
}

/// Whether a name may become a volume (a disk, base or snapshot name): `vol_name_ok` over bytes. The one admission every volume name passes.
pub fn vol_name_admitted(n: &[u8]) -> (ok: bool)
    ensures ok == vol_name_ok(n@),
{
    crate::manifest_names::export_name_admitted(n) && !family_name_exec(n)
}

proof fn lemma_name_no_slash(s: Seq<u8>)
    requires crate::manifest_names::name_ok_spec(s),
    ensures no_slash(s), s.len() > 0,
{
    assert forall|i: int| 0 <= i < s.len() implies s[i] != 47u8 by {
        assert(crate::manifest_names::name_char(s[i]));
    }
}

/// A `rel` that begins with a slash-free `name` and `/` has `name` as its first segment.
proof fn lemma_first_seg(rel: Seq<u8>, name: Seq<u8>)
    requires no_slash(name), starts_with(rel, name + seq![47u8]),
    ensures split(rel)[0] == name,
{
    let rest = rel.skip(name.len() as int + 1);
    assert(rel =~= name + seq![47u8] + rest) by {
        assert(rel.subrange(0, name.len() as int + 1) =~= name + seq![47u8]);
    }
    lemma_split_cons(name, rest);
}

/// A volume name placed first below `P` or `D`, bare or followed by anything, is no family's key: it never collides with a family.
pub proof fn thm_no_volume_name_collides_with_a_family(s: Seq<u8>, rest: Seq<u8>)
    requires vol_name_ok(s),
    ensures
        key_of_p(s).fam == Fam::Foreign,
        key_of_p(s + seq![47u8] + rest).fam == Fam::Foreign,
        key_of_d(s).fam == Fam::Foreign,
        key_of_d(s + seq![47u8] + rest).fam == Fam::Foreign,
{
    lemma_name_no_slash(s);
    lemma_lits();
    lemma_split_one(s);
    lemma_split_cons(s, rest);
    let rel2 = s + seq![47u8] + rest;
    assert(name_manifests() + seq![47u8] =~= lit_manifests());
    assert(name_chunks() + seq![47u8] =~= lit_chunks());
    assert(no_slash(name_manifests())) by { assert forall|i: int| 0 <= i < 9 implies name_manifests()[i] != 47u8 by {} }
    assert(no_slash(name_chunks())) by { assert forall|i: int| 0 <= i < 6 implies name_chunks()[i] != 47u8 by {} }
    if starts_with(s, lit_manifests()) { lemma_first_seg(s, name_manifests()); }
    if starts_with(s, lit_chunks()) { lemma_first_seg(s, name_chunks()); }
    if starts_with(rel2, lit_manifests()) { lemma_first_seg(rel2, name_manifests()); }
    if starts_with(rel2, lit_chunks()) { lemma_first_seg(rel2, name_chunks()); }
}

/// The first segment of the legacy keys: `snapshots` and `snapshot-owners` (the legacy layout's per-volume directories).
pub open spec fn word_snapshots() -> Seq<u8> {
    seq![115u8, 110u8, 97u8, 112u8, 115u8, 104u8, 111u8, 116u8, 115u8]
}

pub open spec fn word_snapshot_owners() -> Seq<u8> {
    seq![115u8, 110u8, 97u8, 112u8, 115u8, 104u8, 111u8, 116u8, 45u8, 111u8, 119u8, 110u8, 101u8, 114u8, 115u8]
}

pub open spec fn word_export_json() -> Seq<u8> {
    seq![101u8, 120u8, 112u8, 111u8, 114u8, 116u8, 46u8, 106u8, 115u8, 111u8, 110u8]
}

/// A `rel` whose first segment is none of the tags (by length), and that does not begin `manifests/` or `chunks/`, is `Foreign`.
proof fn lemma_untagged_is_foreign(rel: Seq<u8>, t: Seq<u8>)
    requires
        no_slash(t),
        split(rel)[0] == t,
        t.len() != 1, t.len() != 2, t.len() != 7, t.len() != 8, t.len() != 10,
        !starts_with(rel, lit_manifests()),
        !starts_with(rel, lit_chunks()),
    ensures key_of_p(rel).fam == Fam::Foreign,
{
    lemma_split_nonempty(rel);
}

/// The keys a purge deleted before the new layout (a manifest, snapshots, owner markers, a definition) are none of them refused.
pub proof fn thm_the_legacy_purge_keys_are_not_refused(db: Seq<u8>, pool: Seq<u8>, name: Seq<u8>, rest: Seq<u8>)
    requires no_slash(pool), no_slash(name),
    ensures
        !is_refused(db, pool_key(db, pool, lit_manifests() + name)),
        !is_refused(db, pool_key(db, pool, word_snapshots() + seq![47u8] + name + seq![47u8] + rest)),
        !is_refused(db, pool_key(db, pool, word_snapshot_owners() + seq![47u8] + name + seq![47u8] + rest)),
        !is_refused(db, pool_key(db, name, word_export_json())),
{
    lemma_lits();
    assert(no_slash(word_snapshots())) by { assert forall|i: int| 0 <= i < 9 implies word_snapshots()[i] != 47u8 by {} }
    assert(no_slash(word_snapshot_owners())) by { assert forall|i: int| 0 <= i < 15 implies word_snapshot_owners()[i] != 47u8 by {} }
    assert(no_slash(word_export_json())) by { assert forall|i: int| 0 <= i < 11 implies word_export_json()[i] != 47u8 by {} }
    // manifests/{name}: a Manifest, or Foreign when the name is empty
    let m = lit_manifests() + name;
    if name.len() > 0 {
        assert(starts_with(m, lit_manifests())) by { assert(m.subrange(0, 10) =~= lit_manifests()); }
    } else {
        assert(m =~= lit_manifests());
        assert(!(m.len() > 10));
        assert(!starts_with(m, lit_chunks())) by {
            if starts_with(m, lit_chunks()) { assert(m.subrange(0, 7)[0] == m[0]); }
        }
        assert(name_manifests() + seq![47u8] =~= lit_manifests());
        assert(no_slash(name_manifests())) by { assert forall|i: int| 0 <= i < 9 implies name_manifests()[i] != 47u8 by {} }
        lemma_split_cons(name_manifests(), Seq::<u8>::empty());
        assert(split(m)[0] == name_manifests());
        assert(split(m).len() == 2) by { lemma_split_one(Seq::<u8>::empty()); }
    }
    let s1 = word_snapshots() + seq![47u8] + name + seq![47u8] + rest;
    let s2 = word_snapshot_owners() + seq![47u8] + name + seq![47u8] + rest;
    assert(s1 =~= word_snapshots() + seq![47u8] + (name + seq![47u8] + rest));
    assert(s2 =~= word_snapshot_owners() + seq![47u8] + (name + seq![47u8] + rest));
    lemma_split_cons(word_snapshots(), name + seq![47u8] + rest);
    lemma_split_cons(word_snapshot_owners(), name + seq![47u8] + rest);
    lemma_split_one(word_export_json());
    assert(s1[0] == 115u8 && s2[0] == 115u8 && word_export_json()[0] == 101u8);
    assert(lit_manifests()[0] == 109u8 && lit_chunks()[0] == 99u8);
    assert(!starts_with(s1, lit_manifests())) by { if starts_with(s1, lit_manifests()) { assert(s1.subrange(0, 10)[0] == s1[0]); } }
    assert(!starts_with(s1, lit_chunks())) by { if starts_with(s1, lit_chunks()) { assert(s1.subrange(0, 7)[0] == s1[0]); } }
    assert(!starts_with(s2, lit_manifests())) by { if starts_with(s2, lit_manifests()) { assert(s2.subrange(0, 10)[0] == s2[0]); } }
    assert(!starts_with(s2, lit_chunks())) by { if starts_with(s2, lit_chunks()) { assert(s2.subrange(0, 7)[0] == s2[0]); } }
    let e = word_export_json();
    assert(!starts_with(e, lit_manifests())) by { if starts_with(e, lit_manifests()) { assert(e.subrange(0, 10)[0] == e[0]); } }
    assert(!starts_with(e, lit_chunks())) by { if starts_with(e, lit_chunks()) { assert(e.subrange(0, 7)[0] == e[0]); } }
    lemma_untagged_is_foreign(s1, word_snapshots());
    lemma_untagged_is_foreign(s2, word_snapshot_owners());
    lemma_untagged_is_foreign(e, e);
    lemma_legacy_not_refused(db, pool, m);
    lemma_legacy_not_refused(db, pool, s1);
    lemma_legacy_not_refused(db, pool, s2);
    lemma_legacy_not_refused(db, name, e);
}

/// `pool_key(db, pool, rel)` is refused only if `rel` is: the decomposition is unique.
proof fn lemma_legacy_not_refused(db: Seq<u8>, pool: Seq<u8>, rel: Seq<u8>)
    requires no_slash(pool), !purge_refused(key_of_p(rel).fam),
    ensures !is_refused(db, pool_key(db, pool, rel)),
{
    let key = pool_key(db, pool, rel);
    if is_refused(db, key) {
        let (pl, r2) = choose|pl: Seq<u8>, r2: Seq<u8>| no_slash(pl) && key == pool_key(db, pl, r2) && purge_refused(key_of_p(r2).fam);
        lemma_pool_unique(db + lit_exports(), pool, rel, pl, r2);
        assert(rel == r2);
    }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// The purge gate is an allowlist: a purge deletes the keys today's deleters name, and nothing else.
// ---------------------------------------------------------------------------------------------------------------------------------

/// `exports`
pub open spec fn word_exports() -> Seq<u8> {
    seq![101u8, 120u8, 112u8, 111u8, 114u8, 116u8, 115u8]
}

/// `index`
pub open spec fn word_index() -> Seq<u8> {
    seq![105u8, 110u8, 100u8, 101u8, 120u8]
}

/// `images`
pub open spec fn word_images() -> Seq<u8> {
    seq![105u8, 109u8, 97u8, 103u8, 101u8, 115u8]
}

/// `s` is a name and `.json`.
pub open spec fn ends_json(s: Seq<u8>) -> bool {
    s.len() > 5 && s.subrange(s.len() - 5, s.len() as int) =~= lit_json()
}

/// Mutation `mut_purge_admits_foreign`: a key whose first segment names neither tree is admitted (the grammar does not know it).
#[cfg(feature = "mut_purge_admits_foreign")]
pub open spec fn foreign_shape(sg: Seq<Seq<u8>>) -> bool {
    sg.len() <= 6 && sg.len() >= 1 && !(sg[0] =~= word_exports()) && !(sg[0] =~= word_index())
}

/// Mutation `mut_purge_deletes_snapshot_object`: a snapshot object of the new layout (`exports/{pool}/s/...`) is admitted too (with the
/// family denylist, which the mutant also opens: the two layers refuse it independently).
#[cfg(all(feature = "mut_purge_deletes_snapshot_object", not(feature = "mut_purge_admits_foreign")))]
pub open spec fn foreign_shape(sg: Seq<Seq<u8>>) -> bool {
    sg.len() >= 3 && sg.len() <= 6 && sg[0] =~= word_exports() && sg[2] =~= lit_s()
}

#[cfg(not(any(feature = "mut_purge_admits_foreign", feature = "mut_purge_deletes_snapshot_object")))]
pub open spec fn foreign_shape(sg: Seq<Seq<u8>>) -> bool {
    false
}

/// `t` is the owner markers' directory, which `delete_all_snapshots` clears.
#[cfg(not(feature = "mut_purge_shape_omits_owners"))]
pub open spec fn owner_tree(t: Seq<u8>) -> bool {
    t =~= word_snapshot_owners()
}

/// Mutation `mut_purge_shape_omits_owners`: the shape gate leaves out the owner markers' directory, so a purge refuses a key it deletes today (and no
/// refusal changes: only `thm_the_keys_a_purge_deletes_today_are_allowed` falls).
#[cfg(feature = "mut_purge_shape_omits_owners")]
pub open spec fn owner_tree(t: Seq<u8>) -> bool {
    false
}

/// `t` is the literal directory a promote's base manifest lives in (`manifests/bases/{name}`).
#[cfg(not(feature = "mut_shape_drops_manifest_bases"))]
pub open spec fn base_tree(t: Seq<u8>) -> bool {
    t =~= word_bases()
}

/// Mutation `mut_shape_drops_manifest_bases`: the shape gate leaves out `manifests/bases/{name}`, so a purge refuses a refused promote's own base
/// (no refusal changes: only `thm_the_keys_a_purge_deletes_today_are_allowed` falls).
#[cfg(feature = "mut_shape_drops_manifest_bases")]
pub open spec fn base_tree(t: Seq<u8>) -> bool {
    false
}

/// The segments of a key under `{db}/` (`sg = split(key after "{db}/")`) that a purge deletes today, and no others:
/// * `exports/{pool}/manifests/{name}` (`ContentStore::delete_manifest`),
/// * `exports/{pool}/manifests/bases/{name}` (a refused promote's own base: `ExportRouter::settle_child` -> `ContentStore::delete_manifest`, router.rs
///   `Act::Delete`; the literal word `bases`, then exactly one non-empty segment),
/// * `exports/{pool}/snapshots/{name}/{seq}` and `exports/{pool}/snapshot-owners/{name}/{owner}[/{closed}]` (`delete_all_snapshots`),
/// * `exports/{name}/export.json` (`delete_export_definition`),
/// * `index/images/{name}.json` (`delete_own_image_entry`) and `index/snapshots/{name}@{seq}.json` (`delete_snapshot_index_entries`, the gc sweep).
/// Packs, spills, chunks, snapshot objects, heads and every key the grammar does not know are none of these.
pub open spec fn shape_segs(sg: Seq<Seq<u8>>) -> bool {
    let n = sg.len();
    (n == 3 && sg[0] =~= word_exports() && sg[1].len() > 0 && sg[2] =~= word_export_json())
        || (n == 4 && sg[0] =~= word_exports() && sg[1].len() > 0 && sg[2] =~= name_manifests() && sg[3].len() > 0)
        || (n == 5 && sg[0] =~= word_exports() && sg[1].len() > 0 && sg[2] =~= name_manifests() && base_tree(sg[3]) && sg[4].len() > 0)
        || ((n == 5 || n == 6) && sg[0] =~= word_exports() && sg[1].len() > 0
            && (sg[2] =~= word_snapshots() || owner_tree(sg[2]))
            && sg[3].len() > 0 && sg[4].len() > 0 && (n == 5 || sg[5].len() > 0))
        || (n == 3 && sg[0] =~= word_index() && sg[1] =~= word_images() && ends_json(sg[2]))
        || (n == 3 && sg[0] =~= word_index() && sg[1] =~= word_snapshots() && sg[2].len() > 0)
        || foreign_shape(sg)
}

pub open spec fn shape_ok(db: Seq<u8>, key: Seq<u8>) -> bool {
    starts_with(key, db + seq![47u8]) && shape_segs(split(key.skip(db.len() as int + 1)))
}

/// A purge may delete `key`: it has one of the shapes today's deleters name, and it is no refused family's key.
pub open spec fn purge_allowed_spec(db: Seq<u8>, key: Seq<u8>) -> bool {
    shape_ok(db, key) && !is_refused(db, key)
}

/// The `{rest}` a listing under a purge prefix returns: one segment, or two (an owner and its closed marker).
pub open spec fn listed_rest(rest: Seq<u8>) -> bool {
    (no_slash(rest) && rest.len() > 0)
        || exists|a: Seq<u8>, b: Seq<u8>| no_slash(a) && a.len() > 0 && no_slash(b) && b.len() > 0 && rest == #[trigger] (a + seq![47u8] + b)
}

proof fn lemma_words_no_slash()
    ensures
        no_slash(word_exports()),
        no_slash(word_index()),
        no_slash(word_images()),
        no_slash(word_snapshots()),
        no_slash(word_snapshot_owners()),
        no_slash(word_export_json()),
        no_slash(name_manifests()),
{
    assert forall|i: int| 0 <= i < 7 implies word_exports()[i] != 47u8 by {}
    assert forall|i: int| 0 <= i < 5 implies word_index()[i] != 47u8 by {}
    assert forall|i: int| 0 <= i < 6 implies word_images()[i] != 47u8 by {}
    assert forall|i: int| 0 <= i < 9 implies word_snapshots()[i] != 47u8 by {}
    assert forall|i: int| 0 <= i < 15 implies word_snapshot_owners()[i] != 47u8 by {}
    assert forall|i: int| 0 <= i < 11 implies word_export_json()[i] != 47u8 by {}
    assert forall|i: int| 0 <= i < 9 implies name_manifests()[i] != 47u8 by {}
}

/// The keys of the trees a purge never refuses by family: `{db}/index/...` is not under `{db}/exports/`.
proof fn lemma_index_not_refused(db: Seq<u8>, tail: Seq<u8>)
    requires tail.len() > 0, tail[0] == 105u8,
    ensures !is_refused(db, db + seq![47u8] + tail),
{
    let key = db + seq![47u8] + tail;
    if is_refused(db, key) {
        let (pl, rel) = choose|pl: Seq<u8>, rel: Seq<u8>| no_slash(pl) && key == pool_key(db, pl, rel) && purge_refused(key_of_p(rel).fam);
        assert(key[db.len() as int + 1] == tail[0]);
        assert(pool_key(db, pl, rel)[db.len() as int + 1] == lit_exports()[1]);
        assert(lit_exports()[1] == 101u8);
    }
}

/// `exports/{pool}/manifests/{name}` is allowed.
#[verifier::spinoff_prover]
proof fn lemma_allow_manifest(db: Seq<u8>, pool: Seq<u8>, name: Seq<u8>)
    requires no_slash(pool), pool.len() > 0, no_slash(name), name.len() > 0,
    ensures purge_allowed_spec(db, pool_key(db, pool, lit_manifests() + name)),
{
    lemma_words_no_slash();
    thm_the_legacy_purge_keys_are_not_refused(db, pool, name, Seq::empty());
    let pre = db + seq![47u8];
    let key = pool_key(db, pool, lit_manifests() + name);
    let t3 = name_manifests() + seq![47u8] + name;
    let t2 = pool + seq![47u8] + t3;
    let t1 = word_exports() + seq![47u8] + t2;
    assert(key.skip(db.len() as int + 1) =~= t1);
    assert(starts_with(key, pre)) by { assert(key.subrange(0, pre.len() as int) =~= pre); }
    lemma_split_cons(word_exports(), t2);
    lemma_split_cons(pool, t3);
    lemma_split_cons(name_manifests(), name);
    lemma_split_one(name);
    assert(split(t1) =~= seq![word_exports(), pool, name_manifests(), name]);
}

/// `exports/{pool}/manifests/bases/{name}` is allowed: it reads as a manifest (no family the gate refuses) and has the base shape.
#[verifier::spinoff_prover]
proof fn lemma_allow_base(db: Seq<u8>, pool: Seq<u8>, name: Seq<u8>)
    requires no_slash(pool), pool.len() > 0, no_slash(name), name.len() > 0,
    ensures purge_allowed_spec(db, pool_key(db, pool, lit_manifests() + word_bases() + seq![47u8] + name)),
{
    lemma_words_no_slash();
    lemma_lits();
    let rel = lit_manifests() + word_bases() + seq![47u8] + name;
    assert(starts_with(rel, lit_manifests())) by { assert(rel.subrange(0, 10) =~= lit_manifests()); }
    assert(rel.len() > 10);
    lemma_legacy_not_refused(db, pool, rel);
    let pre = db + seq![47u8];
    let key = pool_key(db, pool, rel);
    let t4 = word_bases() + seq![47u8] + name;
    let t3 = name_manifests() + seq![47u8] + t4;
    let t2 = pool + seq![47u8] + t3;
    let t1 = word_exports() + seq![47u8] + t2;
    assert(key.skip(db.len() as int + 1) =~= t1);
    assert(starts_with(key, pre)) by { assert(key.subrange(0, pre.len() as int) =~= pre); }
    lemma_split_cons(word_exports(), t2);
    lemma_split_cons(pool, t3);
    lemma_split_cons(name_manifests(), t4);
    lemma_split_cons(word_bases(), name);
    lemma_split_one(name);
    assert(split(t1) =~= seq![word_exports(), pool, name_manifests(), word_bases(), name]);
}

/// `exports/{name}/export.json` is allowed.
#[verifier::spinoff_prover]
proof fn lemma_allow_definition(db: Seq<u8>, name: Seq<u8>)
    requires no_slash(name), name.len() > 0,
    ensures purge_allowed_spec(db, pool_key(db, name, word_export_json())),
{
    lemma_words_no_slash();
    thm_the_legacy_purge_keys_are_not_refused(db, Seq::empty(), name, Seq::empty());
    let pre = db + seq![47u8];
    let key = pool_key(db, name, word_export_json());
    let t2 = name + seq![47u8] + word_export_json();
    let t1 = word_exports() + seq![47u8] + t2;
    assert(key.skip(db.len() as int + 1) =~= t1);
    assert(starts_with(key, pre)) by { assert(key.subrange(0, pre.len() as int) =~= pre); }
    lemma_split_cons(word_exports(), t2);
    lemma_split_cons(name, word_export_json());
    lemma_split_one(word_export_json());
    assert(split(t1) =~= seq![word_exports(), name, word_export_json()]);
}

/// `index/images/{name}.json` is allowed.
#[verifier::spinoff_prover]
proof fn lemma_allow_image_entry(db: Seq<u8>, name: Seq<u8>)
    requires no_slash(name), name.len() > 0,
    ensures purge_allowed_spec(db, db + seq![47u8] + word_index() + seq![47u8] + word_images() + seq![47u8] + name + lit_json()),
{
    lemma_words_no_slash();
    lemma_lits_no_slash();
    let pre = db + seq![47u8];
    let nj = name + lit_json();
    let u2 = word_images() + seq![47u8] + nj;
    let t1 = word_index() + seq![47u8] + u2;
    let k1 = db + seq![47u8] + t1;
    assert(k1 =~= db + seq![47u8] + word_index() + seq![47u8] + word_images() + seq![47u8] + name + lit_json());
    assert(k1.skip(db.len() as int + 1) =~= t1);
    assert(starts_with(k1, pre)) by { assert(k1.subrange(0, pre.len() as int) =~= pre); }
    assert(no_slash(nj)) by {
        assert forall|i: int| 0 <= i < nj.len() implies nj[i] != 47u8 by {
            if i >= name.len() as int { assert(lit_json()[i - name.len() as int] != 47u8); }
        }
    }
    lemma_split_cons(word_index(), u2);
    lemma_split_cons(word_images(), nj);
    lemma_split_one(nj);
    assert(split(t1) =~= seq![word_index(), word_images(), nj]);
    assert(nj.subrange(nj.len() - 5, nj.len() as int) =~= lit_json());
    lemma_index_not_refused(db, t1);
}

/// `index/snapshots/{name}` is allowed.
#[verifier::spinoff_prover]
proof fn lemma_allow_snapshot_entry(db: Seq<u8>, name: Seq<u8>)
    requires no_slash(name), name.len() > 0,
    ensures purge_allowed_spec(db, db + seq![47u8] + word_index() + seq![47u8] + word_snapshots() + seq![47u8] + name),
{
    lemma_words_no_slash();
    let pre = db + seq![47u8];
    let u2 = word_snapshots() + seq![47u8] + name;
    let t1 = word_index() + seq![47u8] + u2;
    let k2 = db + seq![47u8] + t1;
    assert(k2 =~= db + seq![47u8] + word_index() + seq![47u8] + word_snapshots() + seq![47u8] + name);
    assert(k2.skip(db.len() as int + 1) =~= t1);
    assert(starts_with(k2, pre)) by { assert(k2.subrange(0, pre.len() as int) =~= pre); }
    lemma_split_cons(word_index(), u2);
    lemma_split_cons(word_snapshots(), name);
    lemma_split_one(name);
    assert(split(t1) =~= seq![word_index(), word_snapshots(), name]);
    lemma_index_not_refused(db, t1);
}

/// Every key today's purge deletes is allowed, for every pool: a manifest, a snapshot, an owner marker (and its closed marker), the export's
/// definition, an image-index entry and a snapshot-index entry. The gate refuses no key the deleters call it with.
pub proof fn thm_the_keys_a_purge_deletes_today_are_allowed(db: Seq<u8>, pool: Seq<u8>, name: Seq<u8>, rest: Seq<u8>)
    requires no_slash(pool), pool.len() > 0, no_slash(name), name.len() > 0, listed_rest(rest),
    ensures
        purge_allowed_spec(db, pool_key(db, pool, lit_manifests() + name)),
        purge_allowed_spec(db, pool_key(db, pool, lit_manifests() + word_bases() + seq![47u8] + name)),
        purge_allowed_spec(db, pool_key(db, pool, word_snapshots() + seq![47u8] + name + seq![47u8] + rest)),
        purge_allowed_spec(db, pool_key(db, pool, word_snapshot_owners() + seq![47u8] + name + seq![47u8] + rest)),
        purge_allowed_spec(db, pool_key(db, name, word_export_json())),
        purge_allowed_spec(db, db + seq![47u8] + word_index() + seq![47u8] + word_images() + seq![47u8] + name + lit_json()),
        purge_allowed_spec(db, db + seq![47u8] + word_index() + seq![47u8] + word_snapshots() + seq![47u8] + name),
{
    lemma_words_no_slash();
    thm_the_legacy_purge_keys_are_not_refused(db, pool, name, rest);
    lemma_allow_manifest(db, pool, name);
    lemma_allow_base(db, pool, name);
    lemma_shape_tree(db, pool, name, rest, word_snapshots());
    lemma_shape_tree(db, pool, name, rest, word_snapshot_owners());
    lemma_allow_definition(db, name);
    lemma_allow_image_entry(db, name);
    lemma_allow_snapshot_entry(db, name);
}

proof fn lemma_listed_rest_split(rest: Seq<u8>)
    requires listed_rest(rest),
    ensures
        split(rest).len() == 1 || split(rest).len() == 2,
        split(rest).len() == 1 ==> split(rest) =~= seq![rest] && rest.len() > 0,
        split(rest).len() == 2 ==> split(rest)[0].len() > 0 && split(rest)[1].len() > 0,
{
    if no_slash(rest) && rest.len() > 0 {
        lemma_split_one(rest);
    } else {
        let (a, b) = choose|a: Seq<u8>, b: Seq<u8>| no_slash(a) && a.len() > 0 && no_slash(b) && b.len() > 0 && rest == a + seq![47u8] + b;
        lemma_split_cons(a, b);
        lemma_split_one(b);
    }
}

#[verifier::spinoff_prover]
/// `exports/{pool}/{word}/{name}/{rest}` has the shape of a snapshot or owner key (`word` is `snapshots` or `snapshot-owners`).
proof fn lemma_shape_tree(db: Seq<u8>, pool: Seq<u8>, name: Seq<u8>, rest: Seq<u8>, word: Seq<u8>)
    requires
        no_slash(pool), pool.len() > 0, no_slash(name), name.len() > 0, listed_rest(rest), no_slash(word), word.len() > 0,
        word =~= word_snapshots() || word =~= word_snapshot_owners(),
        !is_refused(db, pool_key(db, pool, word + seq![47u8] + name + seq![47u8] + rest)),
    ensures purge_allowed_spec(db, pool_key(db, pool, word + seq![47u8] + name + seq![47u8] + rest)),
{
    lemma_words_no_slash();
    lemma_listed_rest_split(rest);
    let key = pool_key(db, pool, word + seq![47u8] + name + seq![47u8] + rest);
    let pre = db + seq![47u8];
    let t4 = name + seq![47u8] + rest;
    let t3 = word + seq![47u8] + t4;
    let t2 = pool + seq![47u8] + t3;
    let t1 = word_exports() + seq![47u8] + t2;
    assert(key.skip(db.len() as int + 1) =~= t1);
    assert(starts_with(key, pre)) by { assert(key.subrange(0, pre.len() as int) =~= pre); }
    lemma_split_cons(word_exports(), t2);
    lemma_split_cons(pool, t3);
    lemma_split_cons(word, t4);
    lemma_split_cons(name, rest);
    let sg = split(t1);
    assert(sg =~= seq![word_exports(), pool, word, name] + split(rest));
    if split(rest).len() == 2 {
        assert(sg.len() == 6);
    } else {
        assert(sg.len() == 5);
    }
}

/// The families a purge deletes by LIST of one incarnation's prefix (T3.1): the owner markers `so/{h}/{vol}/{inc}/...` and the index entries
/// `ix/{vol}/{inc}/{seq}`. `Snap` is named so the denylist is the layer that refuses it (a snapshot object is never one of these: D13).
pub open spec fn purge_inc_scope(f: Fam) -> bool {
    !purge_refused(f) && (f == Fam::Owner || f == Fam::OwnerClosed || f == Fam::Ix || f == Fam::Snap)
}

/// `true` exactly when the grammar reads `key` (under the pool prefix `p` or the database prefix `d`) as an owner marker or an index entry.
#[allow(clippy::match_like_matches_macro)] // verus! code: the form the proof needs
pub fn purge_allowed_inc(p: &[u8], d: &[u8], key: &[u8]) -> (r: bool)
    ensures r == purge_inc_scope(key_of(p@, d@, key@).fam),
{
    let k = parse(p, d, key);
    proof {
        assert(view(k, key@).fam == k.fam);
    }
    !is_refused_fam(k.fam) && match k.fam {
        Fam::Owner | Fam::OwnerClosed | Fam::Ix | Fam::Snap => true,
        _ => false,
    }
}

/// A purge of an incarnation's owner markers and index entries deletes no pack, spill, chunk or snapshot object, and no head or manifest.
pub proof fn thm_an_incarnation_purge_deletes_only_owner_markers_and_index_entries(p: Seq<u8>, d: Seq<u8>, key: Seq<u8>)
    requires
        purge_inc_scope(key_of(p, d, key).fam),
    ensures
        key_of(p, d, key).fam != Fam::Snap,
        key_of(p, d, key).fam != Fam::Tomb,
        key_of(p, d, key).fam != Fam::IncTomb,
        key_of(p, d, key).fam != Fam::Pack,
        key_of(p, d, key).fam != Fam::Spill,
        key_of(p, d, key).fam != Fam::Head,
        key_of(p, d, key).fam != Fam::Manifest,
{
}

/// Liveness partner: the owner markers and index entries of an incarnation are admitted (a purge that lists them can delete them).
pub proof fn lemma_the_owner_markers_and_index_entries_are_admitted(p: Seq<u8>, d: Seq<u8>, key: Seq<u8>)
    requires
        key_of(p, d, key).fam == Fam::Owner || key_of(p, d, key).fam == Fam::OwnerClosed || key_of(p, d, key).fam == Fam::Ix,
    ensures
        purge_inc_scope(key_of(p, d, key).fam),
{
}

/// `is_refused` over bytes: `key` is a refused family's key (a pack, spill, chunk or snapshot object), whatever its shape.
pub fn purge_family_refused(db: &[u8], key: &[u8]) -> (r: bool)
    ensures r == is_refused(db@, key@),
{
    !purge_allowed_impl(db, key)
}

/// `shape_ok` over bytes.
#[verifier::spinoff_prover]
fn shape_ok_impl(db: &[u8], key: &[u8]) -> (r: bool)
    ensures r == shape_ok(db@, key@),
{
    if key.len() <= db.len() {
        proof {
            if starts_with(key@, db@ + seq![47u8]) { assert(key@.len() >= db@.len() + 1); }
        }
        return false;
    }
    let base = db.len() + 1;
    if !matches_at(key, 0, db) || key[db.len()] != 47u8 {
        proof {
            if starts_with(key@, db@ + seq![47u8]) {
                assert(key@.subrange(0, db@.len() as int) =~= db@) by {
                    assert(key@.subrange(0, base as int).subrange(0, db@.len() as int) =~= (db@ + seq![47u8]).subrange(0, db@.len() as int));
                }
                assert(key@[db@.len() as int] == (db@ + seq![47u8])[db@.len() as int]);
            }
        }
        return false;
    }
    proof {
        assert(key@.subrange(0, base as int) =~= db@ + seq![47u8]) by {
            assert(key@.subrange(0, db@.len() as int) =~= db@);
        }
    }
    let rest = vstd::slice::slice_subrange(key, base, key.len());
    let g = split_exec(rest);
    if !g.ok {
        return false;
    }
    let exports: [u8; 7] = [101u8, 120u8, 112u8, 111u8, 114u8, 116u8, 115u8];
    let index: [u8; 5] = [105u8, 110u8, 100u8, 101u8, 120u8];
    let images: [u8; 6] = [105u8, 109u8, 97u8, 103u8, 101u8, 115u8];
    let snapshots: [u8; 9] = [115u8, 110u8, 97u8, 112u8, 115u8, 104u8, 111u8, 116u8, 115u8];
    let owners: [u8; 15] = [115u8, 110u8, 97u8, 112u8, 115u8, 104u8, 111u8, 116u8, 45u8, 111u8, 119u8, 110u8, 101u8, 114u8, 115u8];
    let export_json: [u8; 11] = [101u8, 120u8, 112u8, 111u8, 114u8, 116u8, 46u8, 106u8, 115u8, 111u8, 110u8];
    let manifests: [u8; 9] = [109u8, 97u8, 110u8, 105u8, 102u8, 101u8, 115u8, 116u8, 115u8];
    let json: [u8; 5] = [46u8, 106u8, 115u8, 111u8, 110u8];
    let bases: [u8; 5] = [98u8, 97u8, 115u8, 101u8, 115u8];
    #[cfg(feature = "mut_purge_deletes_snapshot_object")]
    let s_lit: [u8; 1] = [115u8];
    proof {
        #[cfg(feature = "mut_purge_deletes_snapshot_object")]
        assert(s_lit@ =~= lit_s());
        assert(exports@ =~= word_exports());
        assert(index@ =~= word_index());
        assert(images@ =~= word_images());
        assert(snapshots@ =~= word_snapshots());
        assert(owners@ =~= word_snapshot_owners());
        assert(export_json@ =~= word_export_json());
        assert(manifests@ =~= name_manifests());
        assert(json@ =~= lit_json());
        assert(bases@ =~= word_bases());
        assert(rest@ =~= key@.skip(db@.len() as int + 1));
    }
    let n = g.n;
    proof {
        assert forall|i: int| 0 <= i < n implies #[trigger] g.st@[i] <= g.en@[i] <= rest.len() by {
            assert(split(rest@)[i] == rest@.subrange(g.st@[i] as int, g.en@[i] as int));
        }
    }
    let w0e = seg_is(rest, g.st[0], g.en[0], exports.as_slice());
    let w0i = seg_is(rest, g.st[0], g.en[0], index.as_slice());
    let clean = if n == 3 {
        let ne1 = g.st[1] < g.en[1];
        let ne2 = g.st[2] < g.en[2];
        let w1i = seg_is(rest, g.st[1], g.en[1], images.as_slice());
        let w1s = seg_is(rest, g.st[1], g.en[1], snapshots.as_slice());
        let w2d = seg_is(rest, g.st[2], g.en[2], export_json.as_slice());
        let ends = g.en[2] - g.st[2] > 5 && matches_at(rest, g.en[2] - 5, json.as_slice());
        proof {
            let sg = split(rest@);
            if g.en[2] - g.st[2] > 5 {
                assert(sg[2].subrange(sg[2].len() - 5, sg[2].len() as int) =~= rest@.subrange(g.en[2] as int - 5, g.en[2] as int));
            }
        }
        (w0e && ne1 && w2d) || (w0i && w1i && ends) || (w0i && w1s && ne2)
    } else if n == 4 {
        let w2m = seg_is(rest, g.st[2], g.en[2], manifests.as_slice());
        w0e && g.st[1] < g.en[1] && w2m && g.st[3] < g.en[3]
    } else if n == 5 || n == 6 {
        let w2s = seg_is(rest, g.st[2], g.en[2], snapshots.as_slice());
        #[cfg(not(feature = "mut_purge_shape_omits_owners"))]
        let w2o = seg_is(rest, g.st[2], g.en[2], owners.as_slice());
        #[cfg(feature = "mut_purge_shape_omits_owners")]
        let w2o = false;
        let w2m = seg_is(rest, g.st[2], g.en[2], manifests.as_slice());
        #[cfg(not(feature = "mut_shape_drops_manifest_bases"))]
        let w3b = seg_is(rest, g.st[3], g.en[3], bases.as_slice());
        #[cfg(feature = "mut_shape_drops_manifest_bases")]
        let w3b = false;
        (w0e && g.st[1] < g.en[1] && (w2s || w2o) && g.st[3] < g.en[3] && g.st[4] < g.en[4] && (n == 5 || g.st[5] < g.en[5]))
            || (n == 5 && w0e && g.st[1] < g.en[1] && w2m && w3b && g.st[4] < g.en[4])
    } else {
        false
    };
    #[cfg(feature = "mut_purge_admits_foreign")]
    let r = clean || (!w0e && !w0i);
    #[cfg(all(feature = "mut_purge_deletes_snapshot_object", not(feature = "mut_purge_admits_foreign")))]
    let r = clean || (n >= 3 && w0e && seg_is(rest, g.st[2], g.en[2], s_lit.as_slice()));
    #[cfg(not(any(feature = "mut_purge_admits_foreign", feature = "mut_purge_deletes_snapshot_object")))]
    let r = clean;
    proof {
        assert(r == shape_segs(split(rest@)));
    }
    r
}

/// The gate admits only keys of the listed shapes. A key outside `{db}/`, or under it with a first segment that is neither `exports` nor
/// `index` (a key the grammar does not know), is refused. (The mutant `mut_purge_admits_foreign` admits such a key.)
pub proof fn thm_a_key_the_grammar_does_not_know_is_refused(db: Seq<u8>, key: Seq<u8>)
    requires
        !starts_with(key, db + seq![47u8])
            || (split(key.skip(db.len() as int + 1)).len() >= 1
                && !(split(key.skip(db.len() as int + 1))[0] =~= word_exports())
                && !(split(key.skip(db.len() as int + 1))[0] =~= word_index())),
    ensures !purge_allowed_spec(db, key),
{
    if starts_with(key, db + seq![47u8]) {
        lemma_split_nonempty(key.skip(db.len() as int + 1));
    }
}


} // verus!

impl Parsed {
    /// The volume name, a slice of the `key` this was parsed from.
    pub fn vol_of<'a>(&self, key: &'a [u8]) -> &'a [u8] {
        &key[self.vol.a..self.vol.b]
    }

    /// The owner, rest, collector or image name, a slice of the `key` this was parsed from.
    pub fn x_of<'a>(&self, key: &'a [u8]) -> &'a [u8] {
        &key[self.x.a..self.x.b]
    }
}
