//! What the OCI profile run may delete when it unpacks a layer, as pure functions proven with Verus. A layer is untrusted: its entry
//! names, whiteouts included, are bytes a registry chose. `oci::boot_capture::extract_merged_rootfs` classifies every entry with
//! [`layer_entry`] and removes only what a `Whiteout` or `Opaque` verdict names, below the scratch root, after [`confined`] accepts the
//! resolved parent. The scratch root's own removal (before and after a run) asks [`tree_removable`] over the mount table: a tree with a
//! mount at or under it (a `/dev`, `/proc` or `/sys` bind a killed run left) is detached first, never removed through.
//!
//! * [`layer_entry`]: `Opaque` and `Whiteout` only for a path with no `..` component, a relative directory part, and (a whiteout) a
//!   plain, non-empty, slash-free name that is neither `.` nor `..`. Every other whiteout shape is `Refuse`d, as is a reserved
//!   `.wh..wh.*` name. A path no such rule touches is `Extract`.
//! * [`confined`]: the resolved parent is the root or below it on a component boundary.
//! * [`tree_removable`] / [`must_detach`]: `true` exactly when no mount point of the table is the tree or below it.
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red): `mut_oci6_today` (the whiteout path is joined to the root as
//! given), `mut_oci7_today` (a tree is removable whatever the mount table holds).

use vstd::prelude::*;

verus! {

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// Not a whiteout: unpack it (the tar library still confines the unpack).
    Extract,
    /// `.wh..wh..opq`: empty the directory part.
    Opaque,
    /// `.wh.{name}`: remove `{dir}/{name}`.
    Whiteout,
    /// Unsafe or reserved: do nothing with this entry.
    Refuse,
}

/// A classified entry: `p[dir_start..dir_end]` is the directory part (relative to the root), `p[file_start..]` the last component.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Layer {
    pub kind: Kind,
    pub dir_start: usize,
    pub dir_end: usize,
    pub file_start: usize,
}

/// A `..` component starts at `a`: bounded by the start or a `/` before and the end or a `/` after.
pub open spec fn is_parent_at(s: Seq<u8>, a: int) -> bool {
    0 <= a && a + 2 <= s.len() && s[a] == 46u8 && s[a + 1] == 46u8 && (a == 0 || s[a - 1] == 47u8) && (a + 2 == s.len() || s[a + 2] == 47u8)
}

pub open spec fn has_parent_component(s: Seq<u8>) -> bool {
    exists|a: int| is_parent_at(s, a)
}

/// `.wh.` at `a`.
pub open spec fn wh_at(s: Seq<u8>, a: int) -> bool {
    0 <= a && a + 4 <= s.len() && s[a] == 46u8 && s[a + 1] == 119u8 && s[a + 2] == 104u8 && s[a + 3] == 46u8
}

/// `.wh..wh.` at `a`: the reserved whiteout namespace.
pub open spec fn reserved_at(s: Seq<u8>, a: int) -> bool {
    wh_at(s, a) && a + 8 <= s.len() && s[a + 4] == 46u8 && s[a + 5] == 119u8 && s[a + 6] == 104u8 && s[a + 7] == 46u8
}

/// `.wh..wh..opq` is the whole last component, starting at `a`.
pub open spec fn opq_at(s: Seq<u8>, a: int) -> bool {
    reserved_at(s, a) && a + 12 == s.len() && s[a + 8] == 46u8 && s[a + 9] == 111u8 && s[a + 10] == 112u8 && s[a + 11] == 113u8
}

pub open spec fn no_slash_from(s: Seq<u8>, a: int) -> bool {
    forall|j: int| a <= j < s.len() ==> #[trigger] s[j] != 47u8
}

/// The name of a whiteout, starting at `b`: non-empty, `.` and `..` excluded.
pub open spec fn plain_name_at(s: Seq<u8>, b: int) -> bool {
    b < s.len() && !(b + 1 == s.len() && s[b] == 46u8) && !(b + 2 == s.len() && s[b] == 46u8 && s[b + 1] == 46u8)
}

fn parent_component_exec(p: &[u8]) -> (r: bool)
    ensures
        r == has_parent_component(p@),
{
    let n = p.len();
    let mut i: usize = 0;
    while i < n
        invariant
            n == p@.len(),
            0 <= i <= n,
            forall|a: int| 0 <= a < i ==> !is_parent_at(p@, a),
        decreases n - i,
    {
        if n - i >= 2 && p[i] == 46 && p[i + 1] == 46 && (i == 0 || p[i - 1] == 47) && (n - i == 2 || p[i + 2] == 47) {
            proof {
                assert(is_parent_at(p@, i as int));
            }
            return true;
        }
        i += 1;
    }
    false
}

/// First index past the leading `/` and `./` runs (`trim_start_matches` on both).
fn norm_start(p: &[u8]) -> (start: usize)
    ensures
        start <= p@.len(),
        start < p@.len() ==> p@[start as int] != 47u8,
{
    let n = p.len();
    let mut i: usize = 0;
    while i < n
        invariant
            n == p@.len(),
            0 <= i <= n,
        decreases n - i,
    {
        if p[i] == 47 {
            i += 1;
        } else if i + 1 < n && p[i] == 46 && p[i + 1] == 47 {
            i += 2;
        } else {
            return i;
        }
    }
    i
}

/// The last `/` at or after `lo`.
fn last_slash(p: &[u8], lo: usize) -> (r: Option<usize>)
    requires
        lo <= p@.len(),
    ensures
        match r {
            Some(k) => lo <= k < p@.len() && p@[k as int] == 47u8 && no_slash_from(p@, k + 1),
            None => forall|j: int| lo <= j < p@.len() ==> #[trigger] p@[j] != 47u8,
        },
{
    let n = p.len();
    let mut i: usize = n;
    while i > lo
        invariant
            lo <= i <= n,
            n == p@.len(),
            no_slash_from(p@, i as int),
        decreases i,
    {
        if p[i - 1] == 47 {
            return Some(i - 1);
        }
        i -= 1;
    }
    None
}

fn wh_exec(p: &[u8], a: usize) -> (r: bool)
    requires
        a <= p@.len(),
    ensures
        r == wh_at(p@, a as int),
{
    p.len() - a >= 4 && p[a] == 46 && p[a + 1] == 119 && p[a + 2] == 104 && p[a + 3] == 46
}

fn reserved_exec(p: &[u8], a: usize) -> (r: bool)
    requires
        a <= p@.len(),
    ensures
        r == reserved_at(p@, a as int),
{
    wh_exec(p, a) && p.len() - a >= 8 && p[a + 4] == 46 && p[a + 5] == 119 && p[a + 6] == 104 && p[a + 7] == 46
}

fn opq_exec(p: &[u8], a: usize) -> (r: bool)
    requires
        a <= p@.len(),
    ensures
        r == opq_at(p@, a as int),
{
    reserved_exec(p, a) && p.len() - a == 12 && p[a + 8] == 46 && p[a + 9] == 111 && p[a + 10] == 112 && p[a + 11] == 113
}

/// Classify one layer entry's path (the tar entry name, raw bytes).
///
/// Ensures: `Opaque` and `Whiteout` name a path with no `..` component whose directory part is empty or does not start with `/` (so
/// joining it to the root stays below the root), and a `Whiteout`'s name is plain; a `Refuse` is one of the unsafe shapes, so a path
/// outside them is `Extract` (the liveness side: nothing safe is refused).
#[cfg(not(feature = "mut_oci6_today"))]
pub fn layer_entry(p: &[u8]) -> (l: Layer)
    ensures
        l.dir_start <= l.dir_end <= l.file_start <= p@.len(),
        l.dir_start == l.dir_end || p@[l.dir_start as int] != 47u8,
        l.file_start == l.dir_start || (l.file_start == l.dir_end + 1 && p@[l.dir_end as int] == 47u8),
        no_slash_from(p@, l.file_start as int),
        l.kind == Kind::Opaque || l.kind == Kind::Whiteout ==> !has_parent_component(p@),
        l.kind == Kind::Opaque ==> opq_at(p@, l.file_start as int),
        l.kind == Kind::Whiteout ==> wh_at(p@, l.file_start as int) && !reserved_at(p@, l.file_start as int)
            && plain_name_at(p@, l.file_start as int + 4),
        l.kind == Kind::Refuse ==> has_parent_component(p@) || l.file_start == p@.len() && l.dir_start == l.dir_end
            || reserved_at(p@, l.file_start as int) && !opq_at(p@, l.file_start as int)
            || wh_at(p@, l.file_start as int) && !reserved_at(p@, l.file_start as int) && !plain_name_at(p@, l.file_start as int + 4),
        l.kind == Kind::Extract ==> !wh_at(p@, l.file_start as int),
{
    let n = p.len();
    let none = Layer { kind: Kind::Refuse, dir_start: n, dir_end: n, file_start: n };
    if parent_component_exec(p) {
        return none;
    }
    let start = norm_start(p);
    let (dir_end, fstart) = match last_slash(p, start) {
        Some(k) => (k, k + 1),
        None => (start, start),
    };
    let l = Layer { kind: Kind::Extract, dir_start: start, dir_end, file_start: fstart };
    if fstart == n && dir_end == start {
        return Layer { kind: Kind::Refuse, ..l };
    }
    if opq_exec(p, fstart) {
        return Layer { kind: Kind::Opaque, ..l };
    }
    if wh_exec(p, fstart) {
        if reserved_exec(p, fstart) {
            return Layer { kind: Kind::Refuse, ..l };
        }
        let b = fstart + 4;
        if b < n && !(n - b == 1 && p[b] == 46) && !(n - b == 2 && p[b] == 46 && p[b + 1] == 46) {
            return Layer { kind: Kind::Whiteout, ..l };
        }
        return Layer { kind: Kind::Refuse, ..l };
    }
    l
}

/// Today (`boot_capture.rs:104-125`): only `./` and `/` are stripped; `rsplit_once('/')` splits the rest and `root.join(dir)` is removed. A
/// `..` component, an absolute remainder, an empty or `.`/`..` name all pass as a whiteout.
#[cfg(feature = "mut_oci6_today")]
pub fn layer_entry(p: &[u8]) -> (l: Layer)
    ensures
        l.dir_start <= l.dir_end <= l.file_start <= p@.len(),
        l.dir_start == l.dir_end || p@[l.dir_start as int] != 47u8,
        l.file_start == l.dir_start || (l.file_start == l.dir_end + 1 && p@[l.dir_end as int] == 47u8),
        no_slash_from(p@, l.file_start as int),
        l.kind == Kind::Opaque || l.kind == Kind::Whiteout ==> !has_parent_component(p@),
        l.kind == Kind::Opaque ==> opq_at(p@, l.file_start as int),
        l.kind == Kind::Whiteout ==> wh_at(p@, l.file_start as int) && !reserved_at(p@, l.file_start as int)
            && plain_name_at(p@, l.file_start as int + 4),
        l.kind == Kind::Refuse ==> has_parent_component(p@) || l.file_start == p@.len() && l.dir_start == l.dir_end
            || reserved_at(p@, l.file_start as int) && !opq_at(p@, l.file_start as int)
            || wh_at(p@, l.file_start as int) && !reserved_at(p@, l.file_start as int) && !plain_name_at(p@, l.file_start as int + 4),
        l.kind == Kind::Extract ==> !wh_at(p@, l.file_start as int),
{
    let n = p.len();
    let start = norm_start(p);
    let (dir_end, fstart) = match last_slash(p, start) {
        Some(k) => (k, k + 1),
        None => (start, start),
    };
    let l = Layer { kind: Kind::Extract, dir_start: start, dir_end, file_start: fstart };
    if fstart == n && dir_end == start {
        return Layer { kind: Kind::Refuse, ..l };
    }
    if opq_exec(p, fstart) {
        return Layer { kind: Kind::Opaque, ..l };
    }
    if wh_exec(p, fstart) {
        return Layer { kind: Kind::Whiteout, ..l };
    }
    l
}

/// `target` is `root` itself or below it on a component boundary; `root` is not empty and not `/`.
pub open spec fn under_spec(root: Seq<u8>, target: Seq<u8>) -> bool {
    root.len() >= 2 && target.len() >= root.len() && target.subrange(0, root.len() as int) == root
        && (target.len() == root.len() || target[root.len() as int] == 47u8)
}

/// Whether the resolved (symlink-free) parent of a removal is inside the scratch root. The caller resolves both with `canonicalize`.
pub fn confined(root: &[u8], target: &[u8]) -> (ok: bool)
    ensures
        ok == under_spec(root@, target@),
{
    if cfg!(feature = "mut_oci6_today") {
        return true;
    }
    let n = root.len();
    if n < 2 || target.len() < n {
        return false;
    }
    let mut i: usize = 0;
    while i < n
        invariant
            n == root@.len(),
            n <= target@.len(),
            0 <= i <= n,
            forall|j: int| 0 <= j < i ==> target@[j] == root@[j],
        decreases n - i,
    {
        if target[i] != root[i] {
            proof {
                assert(target@.subrange(0, n as int)[i as int] != root@[i as int]);
            }
            return false;
        }
        i += 1;
    }
    proof {
        assert(target@.subrange(0, n as int) =~= root@);
    }
    target.len() == n || target[n] == 47
}

/// A mount point `m` is the tree `t` or below it on a component boundary: removing `t` recursively would reach through it.
pub open spec fn mount_in_tree(t: Seq<u8>, m: Seq<u8>) -> bool {
    t.len() >= 1 && m.len() >= t.len() && m.subrange(0, t.len() as int) == t && (m.len() == t.len() || m[t.len() as int] == 47u8 || t == seq![47u8])
}

pub fn must_detach(t: &[u8], m: &[u8]) -> (r: bool)
    ensures
        r == mount_in_tree(t@, m@),
{
    let n = t.len();
    if n < 1 || m.len() < n {
        return false;
    }
    let mut i: usize = 0;
    while i < n
        invariant
            n == t@.len(),
            n <= m@.len(),
            0 <= i <= n,
            forall|j: int| 0 <= j < i ==> m@[j] == t@[j],
        decreases n - i,
    {
        if m[i] != t[i] {
            proof {
                assert(m@.subrange(0, n as int)[i as int] != t@[i as int]);
            }
            return false;
        }
        i += 1;
    }
    proof {
        assert(m@.subrange(0, n as int) =~= t@);
    }
    if n == 1 && t[0] == 47 {
        proof {
            assert(t@ =~= seq![47u8]);
        }
        return true;
    }
    m.len() == n || m[n] == 47
}

/// No mount of the table is the tree or below it.
#[cfg(not(feature = "mut_oci7_today"))]
pub open spec fn removable_spec(t: Seq<u8>, mounts: Seq<Seq<u8>>) -> bool {
    forall|k: int| 0 <= k < mounts.len() ==> !mount_in_tree(t, #[trigger] mounts[k])
}

/// Today (`boot_capture.rs:75`, `:85`): `remove_dir_all` runs whatever is mounted below.
#[cfg(feature = "mut_oci7_today")]
pub open spec fn removable_spec(t: Seq<u8>, mounts: Seq<Seq<u8>>) -> bool {
    true
}

/// Whether the tree `t` may be removed recursively given the mount points of the host (`/proc/self/mountinfo`, field 5, decoded).
pub fn tree_removable(t: &[u8], mounts: &[Vec<u8>]) -> (ok: bool)
    ensures
        ok == removable_spec(t@, mounts@.map_values(|v: Vec<u8>| v@)),
{
    if cfg!(feature = "mut_oci7_today") {
        return true;
    }
    let mut k: usize = 0;
    while k < mounts.len()
        invariant
            0 <= k <= mounts.len(),
            forall|j: int| 0 <= j < k ==> !mount_in_tree(t@, #[trigger] mounts@[j]@),
        decreases mounts.len() - k,
    {
        if must_detach(t, mounts[k].as_slice()) {
            proof {
                let ms = mounts@.map_values(|v: Vec<u8>| v@);
                assert(ms[k as int] == mounts@[k as int]@);
                assert(mount_in_tree(t@, ms[k as int]));
            }
            return false;
        }
        k += 1;
    }
    proof {
        let ms = mounts@.map_values(|v: Vec<u8>| v@);
        assert forall|j: int| 0 <= j < ms.len() implies !mount_in_tree(t@, #[trigger] ms[j]) by {
            assert(ms[j] == mounts@[j]@);
        }
    }
    true
}

/// Liveness: a tree whose every mount was detached (the table holds none at or under it) is removable, so the refusal ends once each
/// `must_detach` mount is unmounted (each unmount lowers the count of mounts at or under the tree by one, and a detached mount does
/// not return: ranking = that count, no fairness needed).
#[cfg(not(feature = "mut_oci7_today"))]
pub proof fn lemma_a_tree_with_no_mount_below_is_removable(t: Seq<u8>, mounts: Seq<Seq<u8>>)
    requires
        forall|k: int| 0 <= k < mounts.len() ==> !mount_in_tree(t, #[trigger] mounts[k]),
    ensures
        removable_spec(t, mounts),
{
}

/// Liveness (the ranking): the mounts to detach, counted.
pub open spec fn mounts_below(t: Seq<u8>, mounts: Seq<Seq<u8>>) -> nat
    decreases mounts.len(),
{
    if mounts.len() == 0 {
        0
    } else {
        let rest = mounts_below(t, mounts.drop_last());
        if mount_in_tree(t, mounts.last()) { rest + 1 } else { rest }
    }
}

/// Zero mounts below is exactly removable, so the count is the refusal's ranking.
#[cfg(not(feature = "mut_oci7_today"))]
pub proof fn lemma_removable_iff_no_mount_below(t: Seq<u8>, mounts: Seq<Seq<u8>>)
    ensures
        removable_spec(t, mounts) <==> mounts_below(t, mounts) == 0,
    decreases mounts.len(),
{
    if mounts.len() > 0 {
        let d = mounts.drop_last();
        lemma_removable_iff_no_mount_below(t, d);
        if removable_spec(t, mounts) {
            assert forall|k: int| 0 <= k < d.len() implies !mount_in_tree(t, #[trigger] d[k]) by {
                assert(d[k] == mounts[k]);
            }
        }
        if mounts_below(t, mounts) == 0 {
            assert forall|k: int| 0 <= k < mounts.len() implies !mount_in_tree(t, #[trigger] mounts[k]) by {
                if k < d.len() {
                    assert(d[k] == mounts[k]);
                }
            }
        }
    }
}

} // verus!

/// A path the kernel licensed for removal, and the only thing the profile run's remover takes. It has no public constructor but the two
/// below, each of which asks the proven decision: [`Removal::entry`] ([`confined`]: the path is the scratch root or below it, on a component
/// boundary) and [`Removal::tree`] ([`tree_removable`]: no mount of the table is at or under the tree).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Removal {
    path: Vec<u8>,
}

impl Removal {
    /// `parent/name` for a whiteout or an opaque directory's entry, where `parent` is the resolved (canonical) directory part and `name` one
    /// plain component (non-empty, no `/`, not `.` or `..`). `None` unless the joined path is below `root`.
    pub fn entry(root: &[u8], parent: &[u8], name: &[u8]) -> Option<Removal> {
        if name.is_empty() || name == b"." || name == b".." || name.contains(&b'/') {
            return None;
        }
        let mut path = parent.to_vec();
        path.push(b'/');
        path.extend_from_slice(name);
        if confined(root, &path) { Some(Removal { path }) } else { None }
    }

    /// The scratch tree `t` itself, once no mount of `mounts` is at or under it.
    pub fn tree(t: &[u8], mounts: &[Vec<u8>]) -> Option<Removal> {
        if tree_removable(t, mounts) { Some(Removal { path: t.to_vec() }) } else { None }
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.path
    }
}
