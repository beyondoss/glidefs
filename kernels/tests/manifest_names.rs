//! `glidefs_kernels::manifest_names` as `validate_export_name`, the CLI bless, the collector and the lister call it. Red under `mut_oci5_today`
//! (`cargo test -p glidefs-kernels --features mut_oci5_today --test manifest_names`).

use glidefs_kernels::manifest_names::{export_name_admitted, manifest_sidecar};

/// OCI-5 (`mut_oci5_today`): a name that ends in a sidecar suffix is refused, because the collector would skip its manifest as a root.
#[test]
fn a_name_shaped_like_a_sidecar_is_refused() {
    for n in ["x.boot-set", "x.boot-set.meta", "x.runspec", "x.hot-set", "a.b.runspec", "ubuntu.boot-set"] {
        assert!(!export_name_admitted(n.as_bytes()), "{n}");
        assert!(manifest_sidecar(format!("bases/{n}").as_bytes()), "{n} would be skipped as a root");
    }
}

/// An admitted name is never skipped by the filter, bare or under `bases/`; names near the suffixes are admitted.
#[test]
fn an_admitted_name_is_a_manifest() {
    for n in ["ubuntu-22.04", "x", "boot-set", "runspec", "x.boot-sets", "x.runspecs", "set", "meta", "x.boot", "A_b-1.2"] {
        assert!(export_name_admitted(n.as_bytes()), "{n}");
        assert!(!manifest_sidecar(n.as_bytes()), "{n}");
        assert!(!manifest_sidecar(format!("bases/{n}").as_bytes()), "bases/{n}");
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
