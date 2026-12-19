//! Which names a disk, a base or a snapshot may take, and which keys under `manifests/` are manifests, as one decision proven with Verus.
//! A base's boot set, boot-set metadata and run spec live beside its manifest as `bases/{name}.boot-set`, `.boot-set.meta` and `.runspec`
//! (and a legacy `.hot-set`); every lister of manifests (the collector's scan, `ContentStore::list_all_manifests`) skips a key that ends in one
//! of those suffixes. A manifest named `x.boot-set` would be skipped as a root, so the collector would reclaim the packs it names.
//!
//! * [`export_name_admitted`]: `true` exactly when the name is 1 to 128 ASCII letters, digits, `-`, `_` or `.`, starting with a letter or
//!   digit, does not end in a sidecar suffix and does not start with `bless-oci-` or `bless-erofs-`. `validate_export_name` and the CLI bless call it for every name that becomes a manifest.
//! * [`manifest_sidecar`]: `true` exactly when the key (relative to `manifests/`) ends in a sidecar suffix. The collector and the lister both
//!   call it, so they cannot disagree about a root.
//! * [`lemma_an_admitted_name_is_never_a_scratch_key`]: no admitted name is `bless-oci-{x}` or `bless-erofs-{x}`, the keys a bless's scratch
//!   cache flushes its manifest under (red under `mut_oci5_today` too: the same row, one name check).
//! * [`lemma_an_admitted_name_is_never_skipped_as_a_root`]: an admitted name, bare or under a directory (`bases/`), is not a sidecar.
//!
//! * [`sidecar_admitted`] and [`SidecarKey`]: which base name a sidecar may be written for. The key is minted only for an admitted name
//!   ([`sidecar_key`]), and the writer takes the token, so a sidecar PUT cannot name a key no name check passed (`ContentStore::put_sidecar`).
//!   [`lemma_a_sidecar_key_is_a_sidecar`]: the key of an admitted name ends in its kind's suffix, so [`manifest_sidecar`] skips it as a root;
//!   liveness [`lemma_an_admitted_name_has_a_sidecar_key`]. Bases are never deleted by design (ARCHITECTURE.md, "Bases are never deleted"), so
//!   a sidecar has no deleter either: the base it sits beside stays.
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red): `mut_oci5_today`: the name check is origin's `validate_export_name` (character
//! rules only), so a name that ends in a sidecar suffix is admitted and skipped as a root, and a scratch key is admitted. `mut_sidecar_key_any_name`:
//! a sidecar key is minted for any name, `../x` and a name that is itself a sidecar included.

use vstd::prelude::*;

verus! {

/// `.hot-set`
pub open spec fn hot_set() -> Seq<u8> {
    seq![46u8, 104u8, 111u8, 116u8, 45u8, 115u8, 101u8, 116u8]
}

/// `.boot-set`
pub open spec fn boot_set() -> Seq<u8> {
    seq![46u8, 98u8, 111u8, 111u8, 116u8, 45u8, 115u8, 101u8, 116u8]
}

/// `.boot-set.meta`
pub open spec fn boot_set_meta() -> Seq<u8> {
    seq![46u8, 98u8, 111u8, 111u8, 116u8, 45u8, 115u8, 101u8, 116u8, 46u8, 109u8, 101u8, 116u8, 97u8]
}

/// `.runspec`
pub open spec fn runspec() -> Seq<u8> {
    seq![46u8, 114u8, 117u8, 110u8, 115u8, 112u8, 101u8, 99u8]
}

/// `bless-oci-`: the scratch cache of an ext4 OCI bless is named `bless-oci-{name}` and flushes its manifest under that key.
pub open spec fn bless_oci() -> Seq<u8> {
    seq![98u8, 108u8, 101u8, 115u8, 115u8, 45u8, 111u8, 99u8, 105u8, 45u8]
}

/// `bless-erofs-`: the same for an EROFS bless.
pub open spec fn bless_erofs() -> Seq<u8> {
    seq![98u8, 108u8, 101u8, 115u8, 115u8, 45u8, 101u8, 114u8, 111u8, 102u8, 115u8, 45u8]
}

pub open spec fn starts_with(s: Seq<u8>, pre: Seq<u8>) -> bool {
    s.len() >= pre.len() && s.subrange(0, pre.len() as int) == pre
}

/// A key a bless's scratch cache owns.
pub open spec fn scratch_spec(s: Seq<u8>) -> bool {
    starts_with(s, bless_oci()) || starts_with(s, bless_erofs())
}

pub open spec fn ends_with(s: Seq<u8>, suf: Seq<u8>) -> bool {
    s.len() >= suf.len() && s.subrange(s.len() - suf.len(), s.len() as int) == suf
}

/// The key is a sidecar of a manifest, not a manifest.
pub open spec fn sidecar_spec(s: Seq<u8>) -> bool {
    ends_with(s, hot_set()) || ends_with(s, boot_set()) || ends_with(s, boot_set_meta()) || ends_with(s, runspec())
}

pub open spec fn name_char(c: u8) -> bool {
    (48u8 <= c <= 57u8) || (65u8 <= c <= 90u8) || (97u8 <= c <= 122u8) || c == 45u8 || c == 95u8 || c == 46u8
}

pub open spec fn alnum(c: u8) -> bool {
    (48u8 <= c <= 57u8) || (65u8 <= c <= 90u8) || (97u8 <= c <= 122u8)
}

/// The suffix clause of the name check (today it is absent: `router.rs:619-633` applies the character rules only).
#[cfg(not(feature = "mut_oci5_today"))]
pub open spec fn suffix_clause(n: Seq<u8>) -> bool {
    !sidecar_spec(n)
}

#[cfg(feature = "mut_oci5_today")]
pub open spec fn suffix_clause(n: Seq<u8>) -> bool {
    true
}

/// The scratch-prefix clause of the name check (today it is absent too).
#[cfg(not(feature = "mut_oci5_today"))]
pub open spec fn scratch_clause(n: Seq<u8>) -> bool {
    !scratch_spec(n)
}

#[cfg(feature = "mut_oci5_today")]
pub open spec fn scratch_clause(n: Seq<u8>) -> bool {
    true
}

/// A name that may become a manifest key: the character rules, not a sidecar's shape, not a bless scratch cache's key.
pub open spec fn name_ok_spec(n: Seq<u8>) -> bool {
    1 <= n.len() <= 128 && alnum(n[0]) && (forall|i: int| 0 <= i < n.len() ==> name_char(#[trigger] n[i])) && suffix_clause(n)
        && scratch_clause(n)
}

fn ends_with_exec(s: &[u8], suf: &[u8]) -> (r: bool)
    ensures
        r == ends_with(s@, suf@),
{
    if s.len() < suf.len() {
        return false;
    }
    let off = s.len() - suf.len();
    let mut i: usize = 0;
    while i < suf.len()
        invariant
            off + suf.len() == s@.len(),
            s@.len() == s.len(),
            off + i <= s.len(),
            0 <= i <= suf.len(),
            forall|j: int| 0 <= j < i ==> s@[off + j] == suf@[j],
        decreases suf.len() - i,
    {
        if s[off + i] != suf[i] {
            proof {
                assert(s@.subrange(off as int, s@.len() as int)[i as int] != suf@[i as int]);
            }
            return false;
        }
        i += 1;
    }
    proof {
        assert(s@.subrange(off as int, s@.len() as int) =~= suf@);
    }
    true
}

pub(crate) fn starts_with_exec(s: &[u8], pre: &[u8]) -> (r: bool)
    ensures
        r == starts_with(s@, pre@),
{
    if s.len() < pre.len() {
        return false;
    }
    let mut i: usize = 0;
    while i < pre.len()
        invariant
            pre@.len() <= s@.len(),
            0 <= i <= pre.len(),
            forall|j: int| 0 <= j < i ==> s@[j] == pre@[j],
        decreases pre.len() - i,
    {
        if s[i] != pre[i] {
            proof {
                assert(s@.subrange(0, pre@.len() as int)[i as int] != pre@[i as int]);
            }
            return false;
        }
        i += 1;
    }
    proof {
        assert(s@.subrange(0, pre@.len() as int) =~= pre@);
    }
    true
}

/// The name starts with a bless scratch cache's prefix.
pub fn bless_scratch_name(s: &[u8]) -> (r: bool)
    ensures
        r == scratch_spec(s@),
{
    let oci: [u8; 10] = [98, 108, 101, 115, 115, 45, 111, 99, 105, 45];
    let erofs: [u8; 12] = [98, 108, 101, 115, 115, 45, 101, 114, 111, 102, 115, 45];
    proof {
        assert(oci@ =~= bless_oci());
        assert(erofs@ =~= bless_erofs());
    }
    starts_with_exec(s, &oci) || starts_with_exec(s, &erofs)
}

/// The key (relative to `manifests/`) ends in a sidecar suffix.
pub fn manifest_sidecar(s: &[u8]) -> (r: bool)
    ensures
        r == sidecar_spec(s@),
{
    let hot: [u8; 8] = [46, 104, 111, 116, 45, 115, 101, 116];
    let boot: [u8; 9] = [46, 98, 111, 111, 116, 45, 115, 101, 116];
    let meta: [u8; 14] = [46, 98, 111, 111, 116, 45, 115, 101, 116, 46, 109, 101, 116, 97];
    let run: [u8; 8] = [46, 114, 117, 110, 115, 112, 101, 99];
    proof {
        assert(hot@ =~= hot_set());
        assert(boot@ =~= boot_set());
        assert(meta@ =~= boot_set_meta());
        assert(run@ =~= runspec());
    }
    ends_with_exec(s, &hot) || ends_with_exec(s, &boot) || ends_with_exec(s, &meta) || ends_with_exec(s, &run)
}

/// Whether a name may become a disk, base or snapshot name.
#[allow(clippy::len_zero)] // verus! exec code: keep the form Verus verifies
#[allow(clippy::manual_range_contains)] // verus! exec code: Verus does not reason about Range::contains
pub fn export_name_admitted(n: &[u8]) -> (ok: bool)
    ensures
        ok == name_ok_spec(n@),
{
    if n.len() < 1 || n.len() > 128 {
        return false;
    }
    let c0 = n[0];
    if !((48 <= c0 && c0 <= 57) || (65 <= c0 && c0 <= 90) || (97 <= c0 && c0 <= 122)) {
        return false;
    }
    let mut i: usize = 0;
    while i < n.len()
        invariant
            0 <= i <= n.len(),
            forall|j: int| 0 <= j < i ==> name_char(#[trigger] n@[j]),
        decreases n.len() - i,
    {
        let c = n[i];
        if !((48 <= c && c <= 57) || (65 <= c && c <= 90) || (97 <= c && c <= 122) || c == 45 || c == 95 || c == 46) {
            return false;
        }
        i += 1;
    }
    cfg!(feature = "mut_oci5_today") || (!manifest_sidecar(n) && !bless_scratch_name(n))
}

/// The sidecars a base carries beside its manifest.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Sidecar {
    BootSet,
    BootSetMeta,
    Runspec,
}

/// The suffix of a base's sidecar of this kind.
pub open spec fn sidecar_suffix_spec(k: Sidecar) -> Seq<u8> {
    match k {
        Sidecar::BootSet => boot_set(),
        Sidecar::BootSetMeta => boot_set_meta(),
        Sidecar::Runspec => runspec(),
    }
}

/// `manifests/bases/`
pub open spec fn bases_dir() -> Seq<u8> {
    seq![98u8, 97u8, 115u8, 101u8, 115u8, 47u8]
}

/// A sidecar's key relative to `manifests/`: `bases/{name}{suffix}`.
pub open spec fn sidecar_key_spec(name: Seq<u8>, k: Sidecar) -> Seq<u8> {
    bases_dir() + name + sidecar_suffix_spec(k)
}

/// Whether a sidecar may be written for a base of this name: exactly an admitted name. Red under `mut_sidecar_key_any_name`.
pub fn sidecar_admitted(n: &[u8]) -> (ok: bool)
    ensures
        ok == name_ok_spec(n@),
{
    export_name_admitted(n) || cfg!(feature = "mut_sidecar_key_any_name")
}

/// The key of a base's sidecar ends in its kind's suffix, whatever the (admitted or not) name, so [`manifest_sidecar`] skips it as a root.
pub proof fn lemma_a_sidecar_key_is_a_sidecar(name: Seq<u8>, k: Sidecar)
    ensures
        sidecar_spec(sidecar_key_spec(name, k)),
{
    let key = sidecar_key_spec(name, k);
    match k {
        Sidecar::BootSet => {
            assert(key.subrange(key.len() - boot_set().len(), key.len() as int) =~= boot_set());
        }
        Sidecar::BootSetMeta => {
            assert(key.subrange(key.len() - boot_set_meta().len(), key.len() as int) =~= boot_set_meta());
        }
        Sidecar::Runspec => {
            assert(key.subrange(key.len() - runspec().len(), key.len() as int) =~= runspec());
        }
    }
}

/// Liveness: an admitted name always has a sidecar key of every kind (the refusal is exactly an unadmitted name).
pub proof fn lemma_an_admitted_name_has_a_sidecar_key(name: Seq<u8>, k: Sidecar)
    requires
        name_ok_spec(name),
    ensures
        sidecar_spec(sidecar_key_spec(name, k)),
        !sidecar_spec(bases_dir() + name),
{
    lemma_a_sidecar_key_is_a_sidecar(name, k);
    assert(bases_dir()[bases_dir().len() - 1] == 47u8);
    lemma_an_admitted_name_is_never_skipped_as_a_root(bases_dir(), name);
}

/// A suffix with no `/` ends `d + n` only if it ends `n`, when `d` is empty or ends in `/`.
proof fn lemma_slash_free_suffix_ends_the_name(d: Seq<u8>, n: Seq<u8>, suf: Seq<u8>)
    requires
        d.len() == 0 || d[d.len() - 1] == 47u8,
        forall|i: int| 0 <= i < suf.len() ==> #[trigger] suf[i] != 47u8,
        ends_with(d + n, suf),
    ensures
        ends_with(n, suf) || suf.len() > n.len() && d.len() == 0,
{
    let dn = d + n;
    if d.len() > 0 && n.len() < suf.len() {
        let k = suf.len() - n.len() - 1;
        assert(dn.subrange(dn.len() - suf.len(), dn.len() as int)[k] == suf[k]);
        assert(dn[d.len() - 1] == 47u8);
        assert(dn.subrange(dn.len() - suf.len(), dn.len() as int)[k] == dn[dn.len() - suf.len() + k]);
        assert(dn.len() - suf.len() + k == d.len() - 1);
        assert(false);
    }
    if n.len() >= suf.len() {
        assert(n.subrange(n.len() - suf.len(), n.len() as int) =~= dn.subrange(dn.len() - suf.len(), dn.len() as int));
    }
    if d.len() == 0 {
        assert(dn =~= n);
    }
}

/// An admitted name, bare or under a directory (`bases/`), is not a sidecar: no collector or lister skips it as a root.
pub proof fn lemma_an_admitted_name_is_never_skipped_as_a_root(d: Seq<u8>, n: Seq<u8>)
    requires
        d.len() == 0 || d[d.len() - 1] == 47u8,
        name_ok_spec(n),
    ensures
        !sidecar_spec(d + n),
{
    let sufs = seq![hot_set(), boot_set(), boot_set_meta(), runspec()];
    assert(hot_set()[0] == 46u8);
    if ends_with(d + n, hot_set()) {
        assert forall|i: int| 0 <= i < hot_set().len() implies #[trigger] hot_set()[i] != 47u8 by {}
        lemma_slash_free_suffix_ends_the_name(d, n, hot_set());
    }
    if ends_with(d + n, boot_set()) {
        assert forall|i: int| 0 <= i < boot_set().len() implies #[trigger] boot_set()[i] != 47u8 by {}
        lemma_slash_free_suffix_ends_the_name(d, n, boot_set());
    }
    if ends_with(d + n, boot_set_meta()) {
        assert forall|i: int| 0 <= i < boot_set_meta().len() implies #[trigger] boot_set_meta()[i] != 47u8 by {}
        lemma_slash_free_suffix_ends_the_name(d, n, boot_set_meta());
    }
    if ends_with(d + n, runspec()) {
        assert forall|i: int| 0 <= i < runspec().len() implies #[trigger] runspec()[i] != 47u8 by {}
        lemma_slash_free_suffix_ends_the_name(d, n, runspec());
    }
    if d.len() == 0 {
        assert(d + n =~= n);
    }
}

/// A bless scratch cache's manifest key (`bless-oci-{x}`, `bless-erofs-{x}`) is never an admitted name, so the scratch manifest the bless deletes
/// on exit is never a disk's or a base's manifest.
pub proof fn lemma_an_admitted_name_is_never_a_scratch_key(n: Seq<u8>, x: Seq<u8>)
    requires
        name_ok_spec(n),
    ensures
        n != bless_oci() + x,
        n != bless_erofs() + x,
{
    if n == bless_oci() + x {
        assert(n.subrange(0, bless_oci().len() as int) =~= bless_oci());
    }
    if n == bless_erofs() + x {
        assert(n.subrange(0, bless_erofs().len() as int) =~= bless_erofs());
    }
}

/// Liveness: a name that passes the character rules and ends in no sidecar suffix is admitted (the refusal is exactly the suffix, so a
/// caller who renames the base is admitted at once; no fairness is needed, the decision is a pure function of the name).
pub proof fn lemma_a_name_clear_of_the_suffixes_is_admitted(n: Seq<u8>)
    requires
        1 <= n.len() <= 128,
        alnum(n[0]),
        forall|i: int| 0 <= i < n.len() ==> name_char(#[trigger] n[i]),
        !ends_with(n, hot_set()),
        !ends_with(n, boot_set()),
        !ends_with(n, boot_set_meta()),
        !ends_with(n, runspec()),
        !starts_with(n, bless_oci()),
        !starts_with(n, bless_erofs()),
    ensures
        name_ok_spec(n),
{
}

} // verus!

/// The key of a base's sidecar, as a performer's licence: minted only by [`sidecar_key`], for an admitted name. A private field, no derive.
pub struct SidecarKey {
    rel: String,
}

impl SidecarKey {
    /// The key relative to the store's base path: `manifests/bases/{name}{suffix}`.
    pub fn rel(&self) -> &str {
        &self.rel
    }
}

/// The one mint: `Some` only for a name [`sidecar_admitted`] passes. The format is the spec's `sidecar_key_spec` under `manifests/`
/// (`kernels/tests/manifest_names.rs` pins it against [`manifest_sidecar`] for every kind).
pub fn sidecar_key(name: &str, kind: Sidecar) -> Option<SidecarKey> {
    let suffix = match kind {
        Sidecar::BootSet => ".boot-set",
        Sidecar::BootSetMeta => ".boot-set.meta",
        Sidecar::Runspec => ".runspec",
    };
    if sidecar_admitted(name.as_bytes()) { Some(SidecarKey { rel: format!("manifests/bases/{name}{suffix}") }) } else { None }
}
