//! The OCI layer kernels (`glidefs_kernels::oci_layer`) as `oci::boot_capture` calls them. Each test is red under the `mut_*` feature in its doc
//! (`cargo test -p glidefs-kernels --features mut_x --test oci_layer`).

use glidefs_kernels::oci_layer::{Kind, confined, layer_entry, must_detach, tree_removable};

fn kind(p: &str) -> Kind {
    layer_entry(p.as_bytes()).kind
}

/// OCI-6 (`mut_oci6_today`): a whiteout or opaque marker whose path leaves the root, or names the directory itself, is refused.
#[test]
fn a_whiteout_cannot_name_a_path_outside_the_root() {
    for p in [
        "../../etc/.wh.passwd",
        "a/../../.wh.x",
        "../.wh..wh..opq",
        "a/b/../.wh.c",
        "./../.wh.x",
        "..",
        "x/..",
    ] {
        assert_eq!(kind(p), Kind::Refuse, "{p}");
    }
    for p in [
        ".wh.",
        "a/.wh.",
        "a/.wh..",
        "a/.wh...",
        ".wh..",
        ".wh...",
        "a/.wh..wh.plnk",
        ".wh..wh.orph",
    ] {
        assert_eq!(
            kind(p),
            Kind::Refuse,
            "{p}: empty, dot, dotdot and reserved names are not whiteouts"
        );
    }
}

/// OCI-6 (`mut_oci6_today`): the directory part never starts at `/` (an absolute `join` would discard the root).
#[test]
fn a_whiteout_directory_is_relative() {
    for p in [
        "/etc/.wh.passwd",
        "//etc/.wh.x",
        "./etc/.wh.x",
        "/.wh.x",
        "/./etc/.wh..wh..opq",
    ] {
        let l = layer_entry(p.as_bytes());
        assert!(matches!(l.kind, Kind::Whiteout | Kind::Opaque), "{p}");
        let dir = &p.as_bytes()[l.dir_start..l.dir_end];
        assert!(
            dir.first() != Some(&b'/'),
            "{p}: dir {:?}",
            String::from_utf8_lossy(dir)
        );
    }
    let l = layer_entry(b"/etc/.wh.passwd");
    assert_eq!(&b"/etc/.wh.passwd"[l.dir_start..l.dir_end], b"etc");
    assert_eq!(&b"/etc/.wh.passwd"[l.file_start + 4..], b"passwd");
}

/// Liveness side: ordinary and well-formed whiteout entries are never refused.
#[test]
fn a_safe_entry_is_not_refused() {
    assert_eq!(kind("etc/passwd"), Kind::Extract);
    assert_eq!(kind("./usr/bin/"), Kind::Extract);
    assert_eq!(
        kind("a..b/c"),
        Kind::Extract,
        "a name that contains dots is not a parent component"
    );
    assert_eq!(kind("a/..b"), Kind::Extract);
    assert_eq!(kind("etc/.wh.passwd"), Kind::Whiteout);
    assert_eq!(kind("etc/.wh..wh..opq"), Kind::Opaque);
    assert_eq!(kind(".wh..wh..opq"), Kind::Opaque);
    assert_eq!(kind(".wh.x"), Kind::Whiteout);
}

/// OCI-6: a resolved parent outside the root, or a sibling that shares its prefix, is not confined.
#[test]
fn a_resolved_parent_must_be_inside_the_root() {
    let root = b"/scratch/boot-profile-root";
    assert!(confined(root, root));
    assert!(confined(root, b"/scratch/boot-profile-root/etc"));
    assert!(!confined(root, b"/scratch/boot-profile-root2"));
    assert!(!confined(root, b"/scratch"));
    assert!(!confined(root, b"/etc"));
    assert!(!confined(b"/", b"/etc"), "a root of / confines nothing");
    assert!(!confined(b"", b"/etc"));
}

/// OCI-7 (`mut_oci7_today`): a tree with a mount at or under it is not removable; a sibling mount does not stop it.
#[test]
fn a_tree_with_a_mount_below_is_not_removed() {
    let t = b"/scratch/boot-profile-root";
    let mnt = |s: &str| s.as_bytes().to_vec();
    assert!(!tree_removable(
        t,
        &[mnt("/"), mnt("/scratch/boot-profile-root/proc")]
    ));
    assert!(
        !tree_removable(t, &[mnt("/scratch/boot-profile-root")]),
        "the tree itself bound onto itself"
    );
    assert!(!tree_removable(
        t,
        &[mnt("/scratch/boot-profile-root/dev/pts")]
    ));
    assert!(tree_removable(
        t,
        &[
            mnt("/"),
            mnt("/scratch"),
            mnt("/scratch/boot-profile-root2/proc"),
            mnt("/proc")
        ]
    ));
    assert!(tree_removable(t, &[]));
    assert!(must_detach(t, b"/scratch/boot-profile-root/sys"));
    assert!(!must_detach(t, b"/scratch/boot-profile-rootx"));
    assert!(!must_detach(t, b"/scratch"));
    assert!(
        must_detach(b"/", b"/proc"),
        "a tree rooted at / has every mount below it"
    );
}
