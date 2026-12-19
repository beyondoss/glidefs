//! The files GlideFS removes or writes in its cache directory, named by a decision and not by a path a caller built. Each is a token with a
//! private field and no derive, minted by one fn here, and the performer that touches the disk takes the token (`scripts/gates/performer-types.txt`):
//! a local remove or write that has no token cannot be written, so it cannot name another export's file, the live pack-index tier or an
//! export's own file as a scratch.
//!
//! * [`own_file`]: `{export}.{ext}` for an `ext` an export owns ([`LOCAL_FILE_EXTS`]), or the checkpoint temporary `{export}.meta.tmp.{digits}`.
//!   Another export's file (`{x}.cache` for an export `x` that merely begins with this one's name) is not matched.
//! * [`retired_dirs`]: the directories a past layout left, which a later release removes once. The live tier's directory is never one.
//! * [`probe_file`]: the scratch file a readiness probe writes and removes, unique per call. Its name starts with a `.`, and an export's name starts
//!   alphanumeric (`manifest_names::export_name_admitted`), so no probe file is ever an export's file.
//!
//! Mutations (`cargo test -p glidefs-kernels --features mut_x --test local_files` must go red): `mut_local_file_any` ([`own_file`] names any
//! file), `mut_retired_dirs_include_live` (the live tier's directory is retired), `mut_readiness_shared_probe` ([`probe_file`] ignores its
//! sequence: every probe is the same file, so one's remove fails the other's write).

/// The extensions of the files an export owns in `cache_dir` as `{name}.{ext}`: the cache, the flushing file, metadata, the WAL and its lockfiles, the WAL's
/// two rewrite temporaries (`init.rs`, `wal.rs`), the rotation marker, the token with its temporary, the pool record with its temporary and the attach id (bug 22) with its temporary.
pub const LOCAL_FILE_EXTS: [&str; 15] = [
    "cache", "flushing", "meta", "wal", "wal.lock", "wal.handoff.lock", "wal.tmp", "wal.v2tmp", "rotation", "token", "token.tmp", "pool", "pool.tmp", "attach", "attach.tmp",
];

/// The extensions of the two WAL lockfiles. A purge removes them last, under the WAL's purge lock (`WalPurge::finish`), never as a file of the sweep:
/// [`OwnFile::is_wal_lock`].
pub const WAL_LOCK_EXTS: [&str; 2] = ["wal.lock", "wal.handoff.lock"];

/// The directory of the pack-index cache's live tier (`PackIndexCache::open_with_sizes`); never retired.
pub const LIVE_PACK_INDEX_DIR: &str = "foyer_pack_index_v3";

/// Directories an earlier layout left under `cache_dir`. The v2 layout kept one file per 16 MiB block (128 fds per cache); the tier is one file now.
const RETIRED: [&str; 1] = ["foyer_pack_index_v2"];

/// A file an export owns in its cache directory: minted only by [`own_file`].
pub struct OwnFile {
    name: String,
    wal_lock: bool,
}

impl OwnFile {
    /// Whether this is one of the two WAL lockfiles ([`WAL_LOCK_EXTS`]): removed last, under the purge lock, not by the sweep.
    pub fn is_wal_lock(&self) -> bool {
        self.wal_lock
    }

    /// The file's name in the cache directory.
    pub fn file_name(&self) -> &str {
        &self.name
    }
}

/// `Some` for a file `export` owns: `{export}.{ext}` with `ext` in [`LOCAL_FILE_EXTS`], or `{export}.meta.tmp.{id}` with `id` all digits (one per
/// checkpoint, left by a failed or crashed one). `None` for any other name, another export's file included.
///
/// Mutation: `mut_local_file_any` names every file.
pub fn own_file(export: &str, file: &str) -> Option<OwnFile> {
    if cfg!(feature = "mut_local_file_any") {
        return Some(OwnFile { name: file.to_string(), wal_lock: WAL_LOCK_EXTS.iter().any(|e| file.ends_with(&format!(".{e}"))) });
    }
    let rest = file.strip_prefix(export)?.strip_prefix('.')?;
    let tmp_id = rest.strip_prefix("meta.tmp.").is_some_and(|id| !id.is_empty() && id.bytes().all(|b| b.is_ascii_digit()));
    if LOCAL_FILE_EXTS.contains(&rest) || tmp_id { Some(OwnFile { name: file.to_string(), wal_lock: WAL_LOCK_EXTS.contains(&rest) }) } else { None }
}

/// A directory an earlier layout left: minted only by [`retired_dirs`].
pub struct RetiredDir {
    name: &'static str,
}

impl RetiredDir {
    /// The directory's name under the cache directory.
    pub fn dir_name(&self) -> &'static str {
        self.name
    }
}

/// The retired directories, each as a token. The live tier ([`LIVE_PACK_INDEX_DIR`]) is never among them.
///
/// Mutation: `mut_retired_dirs_include_live` retires the live tier too.
pub fn retired_dirs() -> Vec<RetiredDir> {
    let mut v: Vec<RetiredDir> = RETIRED.iter().map(|name| RetiredDir { name }).collect();
    if cfg!(feature = "mut_retired_dirs_include_live") {
        v.push(RetiredDir { name: LIVE_PACK_INDEX_DIR });
    }
    v
}

/// The scratch file a readiness probe writes and removes: minted only by [`probe_file`].
pub struct ProbeFile {
    name: String,
}

impl ProbeFile {
    /// The file's name in the cache directory.
    pub fn file_name(&self) -> &str {
        &self.name
    }
}

/// The probe file of process `pid`'s `seq`th probe: distinct for every `(pid, seq)`, so two probes never share a file (one's remove would fail the
/// other's write and report a healthy node's cache as unwritable).
///
/// Mutation: `mut_readiness_shared_probe` ignores both: every probe is `.health-probe`.
pub fn probe_file(pid: u32, seq: u64) -> ProbeFile {
    if cfg!(feature = "mut_readiness_shared_probe") {
        return ProbeFile { name: ".health-probe".to_string() };
    }
    ProbeFile { name: format!(".health-probe.{pid}.{seq}") }
}
