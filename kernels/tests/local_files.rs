//! `glidefs_kernels::local_files`: the files the router removes or writes in its cache directory. Each test is red under the mutant its doc names
//! (`cargo test -p glidefs-kernels --features mut_x --test local_files`).
use glidefs_kernels::local_files::{DirClass, LIVE_PACK_INDEX_DIR, LOCAL_FILE_EXTS, known_dir, own_file, probe_file, probe_name, retired_dir, retired_names, Seen};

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

/// Red under `mut_retired_dirs_include_live`: the live tier's directory is never retired, whatever a stat found. Liveness partner: the v2 directory is,
/// when it is there.
#[test]
fn the_live_tier_is_never_retired() {
    for seen in [Seen::Absent, Seen::Present, Seen::Unknown] {
        assert!(retired_dir(LIVE_PACK_INDEX_DIR, seen).is_none(), "the live tier licensed on {seen:?}");
    }
    assert!(!retired_names().contains(&LIVE_PACK_INDEX_DIR));
    assert!(retired_dir("foyer_pack_index_v2", Seen::Present).is_some());
    assert!(retired_dir("another_dir", Seen::Present).is_none(), "only a retired name is licensed");
}

/// The directory name is read into its class by plain parsing: the live tier, a retired directory, or neither.
#[test]
fn a_directory_name_is_read_into_its_class() {
    assert_eq!(known_dir(LIVE_PACK_INDEX_DIR), Some((LIVE_PACK_INDEX_DIR, DirClass::Live)));
    assert_eq!(known_dir("foyer_pack_index_v2"), Some(("foyer_pack_index_v2", DirClass::Retired)));
    for other in ["", "foyer_pack_index_v2/", "foyer_pack_index", "x.cache", "../foyer_pack_index_v2"] {
        assert_eq!(known_dir(other), None, "{other}");
    }
    for n in retired_names() {
        assert_eq!(known_dir(n).map(|(_, c)| c), Some(DirClass::Retired), "{n}");
    }
}

/// Red under `mut_retired_dir_unseen`: a directory a stat did not find, or could not examine, is not licensed for removal.
#[test]
fn a_retired_dir_is_licensed_only_when_it_is_there() {
    assert!(retired_dir("foyer_pack_index_v2", Seen::Absent).is_none());
    assert!(retired_dir("foyer_pack_index_v2", Seen::Unknown).is_none());
    assert!(retired_dir("foyer_pack_index_v2", Seen::Present).is_some());
}

/// Red under `mut_readiness_shared_probe`: two probes never share a file, and no probe file is an export's file (an export's name starts alphanumeric).
#[test]
fn probes_are_distinct_scratch_files() {
    let (a, b, c) = (probe_name(7, 0), probe_name(7, 1), probe_name(8, 0));
    assert!(a != b && a != c && b != c);
    assert!(a.starts_with('.'), "a dot file is never an export's file");
    assert!(own_file("", &a).is_none());
}

/// Red under `mut_probe_overwrites`: a probe is licensed only for a name nothing is at (it never writes over, then removes, a file it did not
/// create). Liveness partner: an absent name is licensed.
#[test]
fn a_probe_is_licensed_only_where_nothing_is() {
    assert!(probe_file(probe_name(7, 0), Seen::Absent).is_some());
    assert!(probe_file(probe_name(7, 0), Seen::Present).is_none());
    assert!(probe_file(probe_name(7, 0), Seen::Unknown).is_none());
}
