//! The temporaries an export's writes leave in its cache directory (`{name}.meta.tmp.{id}`, `{name}.wal.tmp`, `{name}.wal.v2tmp`), and the sweep
//! that removes what a crash left of them. Every fn that touches the disk takes an [`OwnFile`], minted by `glidefs_kernels::local_files` for a
//! name the export owns; the sweep's tokens come from `local_files::stray_tmp`, which refuses unless the opener holds the export's WAL lease
//! exclusively (`boot_sweep::removes`).
use glidefs_kernels::boot_sweep::Held;
use glidefs_kernels::local_files::{OwnFile, stray_tmp};
use std::io;
use std::path::Path;

/// Rename the export's temporary `tmp` (in `dir`) over `to`: the atomic replace of a file the writer just wrote and synced.
pub(crate) fn commit(dir: &Path, tmp: &OwnFile, to: &Path) -> io::Result<()> {
    std::fs::rename(dir.join(tmp.file_name()), to)
}

/// Remove the export's temporary `tmp` (in `dir`). A file that is not there is gone already (`Ok`); any other failure is returned.
pub(crate) fn discard(dir: &Path, tmp: &OwnFile) -> io::Result<()> {
    match std::fs::remove_file(dir.join(tmp.file_name())) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// Remove the stray temporaries a crash left for `export` in `dir`, when the opener holds the WAL lease as `held` says (a passive open removes
/// nothing). Returns how many were removed; a directory that cannot be listed or a stray that cannot be removed is the open's error, never skipped.
pub(crate) fn sweep_strays(dir: &Path, export: &str, held: Held) -> io::Result<usize> {
    let mut removed = 0;
    for entry in std::fs::read_dir(dir)? {
        let name = entry?.file_name();
        let Some(stray) = name.to_str().and_then(|n| stray_tmp(export, n, held)) else { continue };
        discard(dir, &stray)?;
        removed += 1;
    }
    if removed > 0 {
        tracing::warn!(export, removed, "removed the temporaries a crashed write left in the cache directory");
    }
    Ok(removed)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(dir: &Path) -> Vec<String> {
        let mut v: Vec<String> = std::fs::read_dir(dir).unwrap().map(|e| e.unwrap().file_name().to_string_lossy().into_owned()).collect();
        v.sort();
        v
    }

    /// `mut_sweep_ignores_lease`: a passive open (the predecessor may be mid-write) removes nothing; a cold open removes every stray temporary and
    /// returns the count. `mut_local_file_any`: only the export's own temporaries go.
    #[test]
    fn only_a_cold_open_sweeps_and_only_strays() {
        let dir = tempfile::tempdir().unwrap();
        let strays = ["v.meta.tmp.2", "v.wal.tmp", "v.wal.v2tmp"];
        let kept = ["v.meta", "v.wal", "v.cache", "w.wal.tmp", "v.meta.tmp.q"];
        for f in strays.iter().chain(kept.iter()) {
            std::fs::write(dir.path().join(f), b"x").unwrap();
        }
        let all = names(dir.path());
        assert_eq!(sweep_strays(dir.path(), "v", Held::Shared).unwrap(), 0);
        assert_eq!(names(dir.path()), all, "a passive open removed a file");
        assert_eq!(sweep_strays(dir.path(), "v", Held::Exclusive).unwrap(), 3);
        let mut want: Vec<String> = kept.iter().map(|s| s.to_string()).collect();
        want.sort();
        assert_eq!(names(dir.path()), want);
        assert_eq!(sweep_strays(dir.path(), "v", Held::Exclusive).unwrap(), 0, "idempotent");
    }

    /// A stray that cannot be removed fails the sweep (and so the open), named by the io error: never skipped.
    #[test]
    fn a_stray_that_cannot_be_removed_fails_the_sweep() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("v.wal.tmp")).unwrap();
        assert!(sweep_strays(dir.path(), "v", Held::Exclusive).is_err());
    }
}
