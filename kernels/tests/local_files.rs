//! `glidefs_kernels::local_files`: the files the router removes or writes in its cache directory. Each test is red under the mutant its doc names
//! (`cargo test -p glidefs-kernels --features mut_x --test local_files`).
use glidefs_kernels::local_files::{LIVE_PACK_INDEX_DIR, LOCAL_FILE_EXTS, own_file, probe_file, retired_dirs};

/// Red under `mut_local_file_any`: only an export's own files are named; another export's file (a longer name that begins with this one's) and a
/// near miss are not. Liveness partner: every file the code creates for the export is named.
#[test]
fn an_export_owns_its_files_and_no_others() {
    for ext in LOCAL_FILE_EXTS {
        assert!(own_file("vol", &format!("vol.{ext}")).is_some(), "vol.{ext} is the export's");
        assert!(own_file("vol", &format!("vol2.{ext}")).is_none(), "vol2.{ext} is another export's");
        assert!(own_file("vol", &format!("vol.x.{ext}")).is_none(), "vol.x.{ext} is another export's");
        assert!(own_file("vol", &format!("other.{ext}")).is_none());
    }
    assert!(own_file("vol", "vol.meta.tmp.17").is_some(), "a checkpoint temporary");
    assert!(own_file("vol", "vol.meta.tmp.").is_none() && own_file("vol", "vol.meta.tmp.1x").is_none(), "an id is digits");
    assert!(own_file("vol", "vol").is_none() && own_file("vol", "vol.").is_none() && own_file("vol", "vol.unknown").is_none());
    assert!(own_file("vol", "vol.wal.lock").unwrap().is_wal_lock() && own_file("vol", "vol.wal.handoff.lock").unwrap().is_wal_lock(), "the lockfiles go last, under the purge lock");
    assert!(!own_file("vol", "vol.wal").unwrap().is_wal_lock() && !own_file("vol", "vol.meta.tmp.1").unwrap().is_wal_lock());
    assert!(own_file("vol", "../vol.cache").is_none() && own_file("vol", "vol.cache/../x").is_none());
}

/// Red under `mut_retired_dirs_include_live`: the live tier's directory is never retired. Liveness partner: the v2 directory is.
#[test]
fn the_live_tier_is_never_retired() {
    let names: Vec<&str> = retired_dirs().iter().map(|d| d.dir_name()).collect();
    assert!(!names.contains(&LIVE_PACK_INDEX_DIR), "retired: {names:?}");
    assert!(names.contains(&"foyer_pack_index_v2"));
}

/// Red under `mut_readiness_shared_probe`: two probes never share a file, and no probe file is an export's file (an export's name starts alphanumeric).
#[test]
fn probes_are_distinct_scratch_files() {
    let (a, b, c) = (probe_file(7, 0), probe_file(7, 1), probe_file(8, 0));
    assert!(a.file_name() != b.file_name() && a.file_name() != c.file_name() && b.file_name() != c.file_name());
    assert!(a.file_name().starts_with('.'), "a dot file is never an export's file");
    assert!(own_file("", a.file_name()).is_none());
}
