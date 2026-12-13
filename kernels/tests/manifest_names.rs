//! `glidefs_kernels::manifest_names` as `validate_export_name`, the CLI bless, the collector and the lister call it. Red under `mut_oci5_today`
//! (`cargo test -p glidefs-kernels --features mut_oci5_today --test manifest_names`).

use glidefs_kernels::manifest_names::{export_name_admitted, manifest_sidecar};

/// OCI-5 (`mut_oci5_today`): a name that ends in a sidecar suffix is refused, because the collector would skip its manifest as a root.
#[test]
fn a_name_shaped_like_a_sidecar_is_refused() {
    for n in [
        "x.boot-set",
        "x.boot-set.meta",
        "x.runspec",
        "x.hot-set",
        "a.b.runspec",
        "ubuntu.boot-set",
    ] {
        assert!(!export_name_admitted(n.as_bytes()), "{n}");
        assert!(
            manifest_sidecar(format!("bases/{n}").as_bytes()),
            "{n} would be skipped as a root"
        );
    }
}

/// An admitted name is never skipped by the filter, bare or under `bases/`; names near the suffixes are admitted.
#[test]
fn an_admitted_name_is_a_manifest() {
    for n in [
        "ubuntu-22.04",
        "x",
        "boot-set",
        "runspec",
        "x.boot-sets",
        "x.runspecs",
        "set",
        "meta",
        "x.boot",
        "A_b-1.2",
    ] {
        assert!(export_name_admitted(n.as_bytes()), "{n}");
        assert!(!manifest_sidecar(n.as_bytes()), "{n}");
        assert!(
            !manifest_sidecar(format!("bases/{n}").as_bytes()),
            "bases/{n}"
        );
    }
}

/// The character rules `validate_export_name` had.
#[test]
fn the_character_rules_hold() {
    for n in ["", "-x", ".x", "_x", "a/b", "a b", "é", "a\0b"] {
        assert!(!export_name_admitted(n.as_bytes()), "{n:?}");
    }
    assert!(export_name_admitted("a".repeat(128).as_bytes()));
    assert!(!export_name_admitted("a".repeat(129).as_bytes()));
}

/// OCI-3 (`mut_oci5_today`, the one name check): the keys a bless's scratch cache owns (`bless-oci-{x}`, `bless-erofs-{x}`) are not admitted names, so a disk cannot
/// be named like the manifest the bless deletes on exit.
#[test]
fn a_bless_scratch_key_is_not_a_name() {
    for n in [
        "bless-oci-ubuntu",
        "bless-erofs-x",
        "bless-oci-",
        "bless-erofs-a.b",
    ] {
        assert!(!export_name_admitted(n.as_bytes()), "{n}");
    }
    for n in [
        "bless",
        "bless-",
        "bless-oc",
        "bless-ocix",
        "my-bless-oci-x",
        "bless-erof-x",
    ] {
        assert!(export_name_admitted(n.as_bytes()), "{n}");
    }
}
