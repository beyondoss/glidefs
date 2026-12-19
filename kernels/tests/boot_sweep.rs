//! `glidefs_kernels::boot_sweep` and `local_files::stray_tmp`: the open's sweep of the temporaries a crash left. Each test is red under the mutant its doc
//! names (`cargo test -p glidefs-kernels --features mut_x --test boot_sweep`).
use glidefs_kernels::boot_sweep::Held;
use glidefs_kernels::local_files::{LOCAL_FILE_EXTS, own_file, stray_tmp};

const STRAYS: [&str; 4] = ["vol.meta.tmp.0", "vol.meta.tmp.4711", "vol.wal.tmp", "vol.wal.v2tmp"];

/// Red under `mut_sweep_ignores_lease`: a passive open (the predecessor may be mid-write) sweeps nothing. Liveness partner: a cold open sweeps every
/// stray temporary.
#[test]
fn a_passive_open_sweeps_nothing_and_a_cold_one_every_stray() {
    for f in STRAYS {
        assert!(stray_tmp("vol", f, Held::Shared).is_none(), "{f} swept under a shared lease");
        assert_eq!(stray_tmp("vol", f, Held::Exclusive).map(|o| o.file_name().to_string()).as_deref(), Some(f), "{f} kept under an exclusive lease");
    }
}

/// Red under `mut_local_file_any`: the sweep names only the export's own stray temporaries, never a file a restart needs or another export's temporary.
#[test]
fn the_sweep_names_only_the_exports_stray_temporaries() {
    for ext in LOCAL_FILE_EXTS {
        let f = format!("vol.{ext}");
        let swept = stray_tmp("vol", &f, Held::Exclusive).is_some();
        assert_eq!(swept, ext == "wal.tmp" || ext == "wal.v2tmp", "{f}");
    }
    for other in ["vol2.wal.tmp", "vol2.meta.tmp.1", "vol.meta.tmp.1x", "vol.meta.tmp.", "vol.x.wal.tmp", "xvol.wal.v2tmp", "vol"] {
        assert!(stray_tmp("vol", other, Held::Exclusive).is_none(), "{other}");
    }
    assert!(own_file("vol", "vol.meta.tmp.3").is_some());
}
