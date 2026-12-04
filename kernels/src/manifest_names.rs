//! Which names a disk, a base or a snapshot may take, and which keys under `manifests/` are manifests, as one decision proven with Verus.
//! A base's boot set, boot-set metadata and run spec live beside its manifest as `bases/{name}.boot-set`, `.boot-set.meta` and `.runspec`
//! (and a legacy `.hot-set`); every lister of manifests (the collector's scan, `ContentStore::list_all_manifests`) skips a key that ends in one
//! of those suffixes. A manifest named `x.boot-set` would be skipped as a root, so the collector would reclaim the packs it names.
//!
//! * [`export_name_admitted`]: `true` exactly when the name is 1 to 128 ASCII letters, digits, `-`, `_` or `.`, starting with a letter or
//!   digit, and does not end in a sidecar suffix. `validate_export_name` and the CLI bless call it for every name that becomes a manifest.
//! * [`manifest_sidecar`]: `true` exactly when the key (relative to `manifests/`) ends in a sidecar suffix. The collector and the lister both
//!   call it, so they cannot disagree about a root.
//! * [`lemma_an_admitted_name_is_never_skipped_as_a_root`]: an admitted name, bare or under a directory (`bases/`), is not a sidecar.
//!
//! Mutation (`scripts/verify-kernels.sh --features mut_oci5_today` must go red): the name check does not look at the suffixes (today's
//! `validate_export_name`), so a name that ends in a sidecar suffix is admitted and skipped as a root.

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

/// A name that may become a manifest key: the character rules, and (not today) not a sidecar's shape.
#[cfg(not(feature = "mut_oci5_today"))]
pub open spec fn name_ok_spec(n: Seq<u8>) -> bool {
    1 <= n.len() <= 128 && alnum(n[0]) && (forall|i: int| 0 <= i < n.len() ==> name_char(#[trigger] n[i])) && !sidecar_spec(n)
}

/// Today (`router.rs:619-633`): the character rules only.
#[cfg(feature = "mut_oci5_today")]
pub open spec fn name_ok_spec(n: Seq<u8>) -> bool {
    1 <= n.len() <= 128 && alnum(n[0]) && (forall|i: int| 0 <= i < n.len() ==> name_char(#[trigger] n[i]))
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
    if cfg!(feature = "mut_oci5_today") {
        return true;
    }
    !manifest_sidecar(n)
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
    ensures
        name_ok_spec(n),
{
}

} // verus!
