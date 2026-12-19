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

/// OCI-3 (`mut_oci5_today`, the one name check): the keys a bless's scratch cache owns (`bless-oci-{x}`, `bless-erofs-{x}`) are not admitted names, so a disk cannot
/// be named like the manifest the bless deletes on exit.
#[test]
fn a_bless_scratch_key_is_not_a_name() {
    for n in ["bless-oci-ubuntu", "bless-erofs-x", "bless-oci-", "bless-erofs-a.b"] {
        assert!(!export_name_admitted(n.as_bytes()), "{n}");
    }
    for n in ["bless", "bless-", "bless-oc", "bless-ocix", "my-bless-oci-x", "bless-erof-x"] {
        assert!(export_name_admitted(n.as_bytes()), "{n}");
    }
}

/// Red under `mut_sidecar_key_any_name`: a base's sidecar key is minted only for an admitted name, and the key it names is a sidecar the collector and
/// the lister skip as a non-root, for every kind. A name that is itself a sidecar, a path, empty or a scratch key gets none.
#[test]
fn a_sidecar_key_is_minted_only_for_an_admitted_name_and_is_skipped_as_a_root() {
    use glidefs_kernels::manifest_names::{sidecar_key, Sidecar};
    for kind in [Sidecar::BootSet, Sidecar::BootSetMeta, Sidecar::Runspec] {
        for n in ["ubuntu-22.04", "a", "sha256.abc_1"] {
            let key = sidecar_key(n, kind).unwrap_or_else(|| panic!("{n} is admitted"));
            let rel = key.rel().strip_prefix("manifests/").expect("under manifests/");
            assert!(rel.starts_with(&format!("bases/{n}.")), "{rel}");
            assert!(manifest_sidecar(rel.as_bytes()), "{rel} is skipped as a root");
            assert!(!manifest_sidecar(format!("bases/{n}").as_bytes()), "the base itself is a root");
        }
        for n in ["", "../x", "a/b", "x.boot-set", "x.runspec", "x.boot-set.meta", "x.hot-set", "bless-oci-x", ".hidden", "x y"] {
            assert!(sidecar_key(n, kind).is_none(), "{n:?} gets no sidecar key");
        }
    }
    let suffixes: Vec<String> = [Sidecar::BootSet, Sidecar::BootSetMeta, Sidecar::Runspec].map(|k| sidecar_key("b", k).unwrap().rel().to_string()).to_vec();
    assert_eq!(suffixes, ["manifests/bases/b.boot-set", "manifests/bases/b.boot-set.meta", "manifests/bases/b.runspec"]);
}
