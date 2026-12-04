//! The one door for durable effects.
//!
//! A kernel decides (`glidefs_kernels::*`); production does what it says. This module is where "does what it says" is a type fact for
//! the effects it covers. Three kinds of method, and no other:
//!
//! * takes the kernel's verdict value (`FlushPlan`, `DataPlan`, `RecoverPlan`, `Unlink`, `Mode`, `PutAction`, `PurgeTarget`, `FinalAction`,
//!   `UploadVerdict`, `WalFormat`, `SwapGate`) and does nothing (local) or refuses (store) when the variant does not permit the effect;
//! * takes the facts of a pure kernel function and asks the kernel itself, so the verdict cannot be forged by the caller
//!   (`delete_claim`: `claim_removable`; `delete_closed_marker`: `closed_marker_removable`; `delete_reclaimable_marker`:
//!   `marker_reclaimable`);
//! * `put_create`, which takes no verdict: a create-only PUT cannot replace an object, so there is no decision to make about what it keeps.
//!
//! The raw calls (`File::sync_all`, `std::fs::rename`, `std::fs::remove_file`, `ObjectStore::{put, put_opts, delete, delete_stream}`,
//! `libc::fdatasync`) are denied everywhere else by `clippy.toml` (`disallowed-methods`, deny, a CI step; it resolves calls through
//! `dyn ObjectStore` too), so a new durable effect cannot skip a verdict without an `#[allow(clippy::disallowed_methods, reason = "...")]`
//! that names why, which review reads.
//!
//! What this is not: a proof. The proof stays in the kernels; this shows nothing in the product bypasses them. The verdict types are
//! the kernels' own plain enums and plans, so a caller can still build one by hand; the effect then checks the variant, so a hand-built
//! verdict that does not permit the effect still performs nothing. A call site that has no verdict value to pass is not moved here: it
//! keeps an `#[allow]` whose reason starts with `FINDING` (a durable decision no kernel makes yet): `grep -rn 'reason = "FINDING'`
//! lists them.
//!
//! The capabilities are zero-sized: [`local()`] and [`store()`] hand out the only instances, and their fields are private, so a
//! `LocalFx(())` written elsewhere does not compile (the `compile_fail` tests below).

use std::io;
use std::path::Path;

use glidefs_kernels::durability::{DataPlan, FlushPlan, RecoverPlan};
use glidefs_kernels::flushing_file::Unlink;
use glidefs_kernels::gc_liveness::{FinalAction, UploadVerdict};
use glidefs_kernels::manifest_publish::Mode;
use glidefs_kernels::purge_gate::PurgeTarget;
use glidefs_kernels::snapshot_put::PutAction;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, PutMode, PutOptions, PutPayload, PutResult, UpdateVersion};

use crate::block::write_cache::inner::SyncFile;

/// Local-file effects: fsync, fdatasync, rename, unlink.
///
/// ```compile_fail
/// // The capability cannot be built outside `effects`.
/// let _fx = glidefs::effects::LocalFx(());
/// ```
///
/// ```compile_fail,E0308
/// // The effect wants the kernel's `RecoverPlan`; a unit value is not one.
/// let _ = glidefs::effects::local().recover_unlink(&(), std::path::Path::new("x"));
/// ```
#[derive(Debug)]
pub struct LocalFx(());

/// Object-store effects: PUT and DELETE.
///
/// ```compile_fail
/// // The capability cannot be built outside `effects`.
/// let _fx = glidefs::effects::StoreFx(());
/// ```
///
/// ```compile_fail,E0308
/// // The effect wants the purge gate's `PurgeTarget`; a bare path is not one.
/// async fn f(s: &dyn object_store::ObjectStore, p: &object_store::path::Path) {
///     let _ = glidefs::effects::store().delete_purged(s, p).await;
/// }
/// ```
#[derive(Debug)]
pub struct StoreFx(());

static LOCAL: LocalFx = LocalFx(());
static STORE: StoreFx = StoreFx(());

/// The local-file capability.
pub fn local() -> &'static LocalFx {
    &LOCAL
}

/// The object-store capability.
pub fn store() -> &'static StoreFx {
    &STORE
}

fn refused(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::PermissionDenied, format!("the kernel verdict does not permit {what}"))
}

fn store_refused(what: &str) -> object_store::Error {
    object_store::Error::Generic { store: "effects", source: format!("the kernel verdict does not permit {what}").into() }
}

fn remove_each(files: &[std::path::PathBuf]) {
    for path in files {
        #[allow(clippy::disallowed_methods, reason = "the effect: the callers above are gated by their verdicts")]
        if let Err(e) = std::fs::remove_file(path)
            && e.kind() != io::ErrorKind::NotFound
        {
            tracing::warn!(path = %path.display(), error = %e, "failed to remove file");
        }
    }
}

impl LocalFx {
    /// fsync the active data file if the flush plan says so (`durability::flush_plan`). `Ok(true)`: it was synced.
    pub fn flush_active(&self, plan: &FlushPlan, file: &SyncFile) -> io::Result<bool> {
        if !plan.sync_active {
            return Ok(false);
        }
        #[allow(clippy::disallowed_methods, reason = "the effect: gated by FlushPlan::sync_active above")]
        file.sync_all()?;
        Ok(true)
    }

    /// fsync the rotated data file if the flush plan says so. `Ok(true)`: it was synced.
    pub fn flush_rotated(&self, plan: &FlushPlan, file: &SyncFile) -> io::Result<bool> {
        if !plan.sync_rotated {
            return Ok(false);
        }
        #[allow(clippy::disallowed_methods, reason = "the effect: gated by FlushPlan::sync_rotated above")]
        file.sync_all()?;
        Ok(true)
    }

    /// fsync the cache directory if the flush plan says so. `Ok(true)`: it was synced.
    pub fn flush_dir(&self, plan: &FlushPlan, dir: &Path) -> io::Result<bool> {
        if !plan.sync_dir {
            return Ok(false);
        }
        #[allow(clippy::disallowed_methods, reason = "the effect: gated by FlushPlan::sync_dir above")]
        std::fs::File::open(dir)?.sync_all()?;
        Ok(true)
    }

    /// fdatasync the WAL descriptor if the flush plan says so (`FlushPlan::sync_wal`). `Ok(true)`: it was synced.
    pub fn flush_wal(&self, plan: &FlushPlan, fd: std::os::fd::RawFd) -> io::Result<bool> {
        if !plan.sync_wal {
            return Ok(false);
        }
        // SAFETY: the caller owns `fd` and keeps it open for the call; fdatasync/fsync take no userspace buffer.
        #[allow(unsafe_code, clippy::disallowed_methods, reason = "the effect: gated by FlushPlan::sync_wal above")]
        let ret = unsafe {
            #[cfg(target_os = "linux")]
            let r = libc::fdatasync(fd);
            #[cfg(not(target_os = "linux"))]
            let r = libc::fsync(fd);
            r
        };
        if ret != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(true)
    }

    /// fsync the active data file for a metadata snapshot if the checkpoint plan says so (`durability::checkpoint_data_plan`).
    pub fn checkpoint_active(&self, plan: &DataPlan, file: &SyncFile) -> io::Result<bool> {
        if !plan.active {
            return Ok(false);
        }
        #[allow(clippy::disallowed_methods, reason = "the effect: gated by DataPlan::active above")]
        file.sync_all()?;
        Ok(true)
    }

    /// fsync the rotated data file for a metadata snapshot if the checkpoint plan says so.
    pub fn checkpoint_rotated(&self, plan: &DataPlan, file: &SyncFile) -> io::Result<bool> {
        if !plan.rotated {
            return Ok(false);
        }
        #[allow(clippy::disallowed_methods, reason = "the effect: gated by DataPlan::rotated above")]
        file.sync_all()?;
        Ok(true)
    }

    /// The copy-back's fsync of the active file before the flushing file goes (`RecoverPlan::sync_data_before_unlink`).
    pub fn recover_sync_data(&self, plan: &RecoverPlan, file: &SyncFile) -> io::Result<()> {
        if plan.sync_data_before_unlink {
            #[allow(clippy::disallowed_methods, reason = "the effect: gated by RecoverPlan::sync_data_before_unlink above")]
            file.sync_all()?;
        }
        Ok(())
    }

    /// The copy-back's fsync of the directory before the flushing file goes (`RecoverPlan::sync_dir_before_unlink`).
    pub fn recover_sync_dir(&self, plan: &RecoverPlan, dir: &Path) -> io::Result<()> {
        if plan.sync_dir_before_unlink {
            #[allow(clippy::disallowed_methods, reason = "the effect: gated by RecoverPlan::sync_dir_before_unlink above")]
            std::fs::File::open(dir)?.sync_all()?;
        }
        Ok(())
    }

    /// The copy-back's unlink of the flushing file (`RecoverPlan::unlink`); a file already gone is fine.
    pub fn recover_unlink(&self, plan: &RecoverPlan, flushing: &Path) -> io::Result<()> {
        if !plan.unlink {
            return Ok(());
        }
        #[allow(clippy::disallowed_methods, reason = "the effect: gated by RecoverPlan::unlink above")]
        match std::fs::remove_file(flushing) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
            _ => Ok(()),
        }
    }

    /// Recovery's fsync of the active file before it writes a marker over entries it keeps (a step of `RecoverPlan::rewrite_wal`).
    pub fn rewrite_wal_sync_data(&self, plan: &RecoverPlan, file: &SyncFile) -> io::Result<()> {
        if plan.rewrite_wal {
            #[allow(clippy::disallowed_methods, reason = "the effect: gated by RecoverPlan::rewrite_wal above")]
            file.sync_all()?;
        }
        Ok(())
    }

    /// Recovery's WAL rewrite (`RecoverPlan::rewrite_wal`): `bytes` to `tmp`, fsync, rename over `wal`, fsync of the directory (a failed
    /// directory fsync is logged: the rewrite is already in place and the WAL it replaces held the same entries).
    pub fn rewrite_wal(&self, plan: &RecoverPlan, tmp: &Path, wal: &Path, bytes: &[u8]) -> io::Result<()> {
        use std::io::Write;
        if !plan.rewrite_wal {
            return Ok(());
        }
        let mut f = std::fs::File::create(tmp)?;
        f.write_all(bytes)?;
        #[allow(clippy::disallowed_methods, reason = "the effect: gated by RecoverPlan::rewrite_wal above")]
        f.sync_all()?;
        drop(f);
        #[allow(clippy::disallowed_methods, reason = "the effect: gated by RecoverPlan::rewrite_wal above")]
        std::fs::rename(tmp, wal)?;
        // Fsync the parent directory so the rename is durable across power loss.
        if let Some(parent) = wal.parent() {
            match std::fs::File::open(parent) {
                Ok(dir) => {
                    #[allow(clippy::disallowed_methods, reason = "the effect: gated by RecoverPlan::rewrite_wal above")]
                    if let Err(e) = dir.sync_all() {
                        tracing::warn!(error = %e, "dir fsync after WAL rename failed — durability weakened");
                    }
                }
                Err(e) => tracing::warn!(error = %e, "failed to open parent dir for WAL fsync — durability weakened"),
            }
        }
        Ok(())
    }

    /// Retire the flushing file: only `Unlink::Unlink` removes it (`flushing_file::unlink_verdict`; a file already gone is fine), then the
    /// directory fsync that makes the removal durable (a failed one resurrects a file nothing needs, harmless). `Ok(true)`: removed.
    pub async fn retire_flushing_file(&self, verdict: Unlink, flushing: &Path, cache_dir: &Path) -> io::Result<bool> {
        if !matches!(verdict, Unlink::Unlink) {
            return Ok(false);
        }
        // tokio::fs: an ext4 unlink can wait on a journal commit.
        #[allow(clippy::disallowed_methods, reason = "the effect: gated by Unlink::Unlink above")]
        match tokio::fs::remove_file(flushing).await {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        if let Ok(d) = std::fs::File::open(cache_dir) {
            #[allow(clippy::disallowed_methods, reason = "the effect: gated by Unlink::Unlink above")]
            let _ = d.sync_all();
        }
        Ok(true)
    }

    /// The V1-to-V2 WAL rewrite: `bytes` to `tmp`, fsync, rename over `wal`; only for the `WalFormat::V1` verdict (`durability::wal_format`).
    pub fn upgrade_wal_to_v2(&self, verdict: glidefs_kernels::durability::WalFormat, tmp: &Path, wal: &Path, bytes: &[u8]) -> io::Result<()> {
        use std::io::Write;
        if verdict != glidefs_kernels::durability::WalFormat::V1 {
            return Err(refused("rewriting a V2 WAL"));
        }
        let mut f = std::fs::File::create(tmp)?;
        f.write_all(bytes)?;
        #[allow(clippy::disallowed_methods, reason = "the effect: gated by WalFormat::V1 above")]
        f.sync_all()?;
        drop(f);
        #[allow(clippy::disallowed_methods, reason = "the effect: gated by WalFormat::V1 above")]
        std::fs::rename(tmp, wal)?;
        Ok(())
    }

    /// The directory fsync that makes the WAL rewrite's rename durable: only for `SwapGate::SyncDirFirst` (`durability::wal_append_gate`).
    pub fn sync_wal_dir(&self, gate: glidefs_kernels::durability::SwapGate, dir: &Path) -> io::Result<()> {
        if gate != glidefs_kernels::durability::SwapGate::SyncDirFirst {
            return Ok(());
        }
        #[allow(clippy::disallowed_methods, reason = "the effect: gated by SwapGate::SyncDirFirst above")]
        std::fs::File::open(dir)?.sync_all()
    }

    /// Remove an exported volume's local files (cache, flushing, metadata, WAL) on a purge, only under the verdict that admitted it
    /// (`export_lifecycle::lifecycle_gate`: `Admit`, `Claim` or `Resume`). A file already gone is fine; other errors are logged.
    pub fn purge_files(&self, gate: glidefs_kernels::export_lifecycle::Gate, files: &[std::path::PathBuf]) {
        use glidefs_kernels::export_lifecycle::Gate;
        if matches!(gate, Gate::Admit | Gate::Claim | Gate::Resume) {
            remove_each(files);
        }
    }

    /// Remove an export's local files when a failed create unwinds, only when `export_lifecycle::unwind_removes_local_files(dirty, syncing)`
    /// says the cache owes the store nothing (the effect asks the kernel itself).
    pub fn unwind_files(&self, dirty: u64, syncing: u64, files: &[std::path::PathBuf]) {
        if glidefs_kernels::export_lifecycle::unwind_removes_local_files(dirty, syncing) {
            remove_each(files);
        }
    }

    /// fsync the active file so a copy made from the flushing file is on disk: only for the verdict that asks for it
    /// (`Unlink::KeepUnsynced`: a copy is in the page cache only).
    pub fn sync_copies(&self, verdict: Unlink, file: &SyncFile) -> io::Result<()> {
        if !matches!(verdict, Unlink::KeepUnsynced) {
            return Err(refused("an fsync of the copies"));
        }
        #[allow(clippy::disallowed_methods, reason = "the effect: gated by Unlink::KeepUnsynced above")]
        file.sync_all()
    }
}

impl StoreFx {
    /// PUT as `manifest_publish::publish_mode` says: create-only, `If-Match` at `etag`, or an unconditional overwrite. `Mode::Refuse` is an error.
    pub async fn put_by_mode(
        &self,
        store: &dyn ObjectStore,
        path: &ObjectPath,
        payload: PutPayload,
        mode: Mode,
        etag: Option<&str>,
    ) -> object_store::Result<PutResult> {
        let opts = match mode {
            Mode::Refuse => return Err(store_refused("a PUT over an object with no version")),
            Mode::CreateOnly => PutOptions::from(PutMode::Create),
            Mode::Conditional => PutOptions::from(PutMode::Update(UpdateVersion { e_tag: etag.map(str::to_string), version: None })),
            Mode::Overwrite => PutOptions::default(),
        };
        #[allow(clippy::disallowed_methods, reason = "the effect: its options come from the publish mode above")]
        store.put_opts(path, payload, opts).await
    }

    /// The create-only PUT of a snapshot, when `snapshot_put::put_step` says `PutCreate`. Any other action is an error.
    pub async fn put_snapshot(&self, store: &dyn ObjectStore, path: &ObjectPath, payload: PutPayload, action: PutAction) -> object_store::Result<PutResult> {
        if !matches!(action, PutAction::PutCreate) {
            return Err(store_refused("a snapshot PUT"));
        }
        self.put_create(store, path, payload).await
    }

    /// A create-only PUT. It takes no verdict: it cannot replace an object, so it has no decision to make about what is there (a fresh pack key).
    pub async fn put_create(&self, store: &dyn ObjectStore, path: &ObjectPath, payload: PutPayload) -> object_store::Result<PutResult> {
        #[allow(clippy::disallowed_methods, reason = "the effect: create-only, replaces nothing")]
        store.put_opts(path, payload, PutOptions::from(PutMode::Create)).await
    }

    /// DELETE the key a purge gate admitted (`purge_gate::purge_gate`: never a pack's key).
    pub async fn delete_purged(&self, store: &dyn ObjectStore, target: &PurgeTarget) -> object_store::Result<()> {
        #[allow(clippy::disallowed_methods, reason = "the effect: the key is the purge gate's target")]
        store.delete(&ObjectPath::from(target.key())).await
    }

    /// DELETE an object a collector's final decision released for deletion (`gc_liveness::delete_decision`: `FinalAction::Delete`).
    pub async fn delete_collected(&self, store: &dyn ObjectStore, path: &ObjectPath, decision: FinalAction) -> object_store::Result<()> {
        if decision != FinalAction::Delete {
            return Err(store_refused("a delete the collector released"));
        }
        #[allow(clippy::disallowed_methods, reason = "the effect: gated by FinalAction::Delete above")]
        store.delete(path).await
    }

    /// DELETE a collector's own claim when `gc_liveness::claim_removable(owner, who, after_own_delete)` says it may go (only the owner
    /// removes a claim; the effect asks the kernel itself). `Ok(false)`: kept.
    pub async fn delete_claim(&self, store: &dyn ObjectStore, path: &ObjectPath, owner: u64, who: u64, after_own_delete: bool) -> object_store::Result<bool> {
        if !glidefs_kernels::gc_liveness::claim_removable(owner, who, after_own_delete) {
            return Ok(false);
        }
        #[allow(clippy::disallowed_methods, reason = "the effect: gated by claim_removable above")]
        store.delete(path).await.map(|()| true)
    }

    /// DELETE a closed-owner marker when `snapshot_owner::closed_marker_removable(age_secs, bound_secs)` says no cut can still meet it
    /// (the effect asks the kernel itself). `Ok(false)`: kept.
    pub async fn delete_closed_marker(&self, store: &dyn ObjectStore, path: &ObjectPath, age_secs: u64, bound_secs: u64) -> object_store::Result<bool> {
        if !glidefs_kernels::snapshot_owner::closed_marker_removable(age_secs, bound_secs) {
            return Ok(false);
        }
        #[allow(clippy::disallowed_methods, reason = "the effect: gated by closed_marker_removable above")]
        store.delete(path).await.map(|()| true)
    }

    /// DELETE the pending-publish marker of a holder that cannot publish any more, when `gc_liveness::marker_reclaimable(stamp,
    /// definition_found, token)` says so (the effect asks the kernel itself). `Ok(false)`: kept. `NotFound` is fine.
    pub async fn delete_reclaimable_marker(
        &self,
        store: &dyn ObjectStore,
        key: &ObjectPath,
        stamp: Option<(u64, u64)>,
        definition_found: bool,
        token: (u64, u64),
    ) -> object_store::Result<bool> {
        if !glidefs_kernels::gc_liveness::marker_reclaimable(stamp, definition_found, token) {
            return Ok(false);
        }
        #[allow(clippy::disallowed_methods, reason = "the effect: gated by marker_reclaimable above")]
        match store.delete(key).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(true),
            Err(e) => Err(e),
        }
    }

    /// DELETE the markers `snapshot_owner::markers_to_delete` picked (`picked`: indexes into `found`). `NotFound` is fine.
    pub async fn delete_picked_markers(&self, store: &dyn ObjectStore, found: &[ObjectPath], picked: &[usize]) -> object_store::Result<()> {
        for &i in picked {
            #[allow(clippy::disallowed_methods, reason = "the effect: `picked` is the kernel's list")]
            match store.delete(&found[i]).await {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    /// DELETE the pending-publish marker of an upload the verdict turned away (`UploadVerdict::FreshId` or `GiveUp`).
    pub async fn delete_turned_away_marker(&self, store: &dyn ObjectStore, marker: &ObjectPath, verdict: UploadVerdict) -> object_store::Result<()> {
        if matches!(verdict, UploadVerdict::Proceed) {
            return Err(store_refused("removing the marker of an upload that proceeds"));
        }
        #[allow(clippy::disallowed_methods, reason = "the effect: gated by UploadVerdict above")]
        store.delete(marker).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use glidefs_kernels::gc_liveness::{claim_removable, delete_decision};
    use object_store::memory::InMemory;

    fn key(k: &str) -> ObjectPath {
        ObjectPath::from(k)
    }

    async fn seeded() -> InMemory {
        let m = InMemory::new();
        m.put(&key("a"), PutPayload::from_static(b"x")).await.unwrap();
        m
    }

    fn recover_plan(unlink: bool) -> RecoverPlan {
        RecoverPlan {
            copy_back: unlink,
            sync_data_before_unlink: unlink,
            sync_dir_before_unlink: unlink,
            unlink,
            rewrite_wal: false,
            initial_seq: 0,
        }
    }

    #[test]
    fn recovery_unlinks_the_flushing_file_only_when_the_plan_says_so() {
        let dir = tempfile::tempdir().unwrap();
        let f = dir.path().join("x.flushing");
        std::fs::write(&f, b"1").unwrap();
        local().recover_unlink(&recover_plan(false), &f).unwrap();
        assert!(f.exists(), "a plan that does not unlink leaves the file");
        local().recover_unlink(&recover_plan(true), &f).unwrap();
        assert!(!f.exists());
        local().recover_unlink(&recover_plan(true), &f).unwrap();
    }

    #[tokio::test]
    async fn only_the_unlink_verdict_retires_the_flushing_file() {
        let dir = tempfile::tempdir().unwrap();
        let f = dir.path().join("x.flushing");
        for v in [Unlink::KeepStranded, Unlink::KeepUncheckpointed, Unlink::KeepUnsynced] {
            std::fs::write(&f, b"1").unwrap();
            assert!(!local().retire_flushing_file(v, &f, dir.path()).await.unwrap());
            assert!(f.exists(), "{v:?} keeps the file");
        }
        assert!(local().retire_flushing_file(Unlink::Unlink, &f, dir.path()).await.unwrap());
        assert!(!f.exists());
    }

    #[test]
    fn a_plan_that_syncs_nothing_syncs_nothing() {
        let plan = glidefs_kernels::durability::FlushPlan { sync_active: false, sync_rotated: false, sync_wal: false, sync_dir: false };
        let dir = tempfile::tempdir().unwrap();
        assert!(!local().flush_dir(&plan, dir.path()).unwrap());
        // A descriptor that is not open: a sync would fail, so Ok(false) shows none ran.
        assert!(!local().flush_wal(&plan, -1).unwrap());
        let on = glidefs_kernels::durability::FlushPlan { sync_wal: true, ..plan };
        assert!(local().flush_wal(&on, -1).is_err());
    }

    #[tokio::test]
    async fn a_delete_the_collector_did_not_release_is_refused() {
        let m = seeded().await;
        let release = delete_decision(true, true, false, false, true);
        assert_eq!(release, FinalAction::Release);
        assert!(store().delete_collected(&m, &key("a"), release).await.is_err());
        assert!(m.head(&key("a")).await.is_ok(), "the object stays");
        let delete = delete_decision(true, false, false, false, true);
        store().delete_collected(&m, &key("a"), delete).await.unwrap();
        assert!(m.head(&key("a")).await.is_err());
    }

    #[tokio::test]
    async fn a_claim_goes_only_to_its_owner() {
        let m = seeded().await;
        assert!(!claim_removable(7, 8, false));
        assert!(!store().delete_claim(&m, &key("a"), 7, 8, false).await.unwrap());
        assert!(m.head(&key("a")).await.is_ok());
        assert!(store().delete_claim(&m, &key("a"), 7, 7, false).await.unwrap());
        assert!(m.head(&key("a")).await.is_err());
    }

    #[tokio::test]
    async fn an_upload_that_proceeds_keeps_its_marker() {
        let m = seeded().await;
        assert!(store().delete_turned_away_marker(&m, &key("a"), UploadVerdict::Proceed).await.is_err());
        assert!(m.head(&key("a")).await.is_ok());
        store().delete_turned_away_marker(&m, &key("a"), UploadVerdict::GiveUp).await.unwrap();
        assert!(m.head(&key("a")).await.is_err());
    }

    #[tokio::test]
    async fn a_put_follows_its_verdict() {
        let m = seeded().await;
        let body = || PutPayload::from_static(b"y");
        // No version to name: refused, nothing written.
        assert!(store().put_by_mode(&m, &key("a"), body(), Mode::Refuse, None).await.is_err());
        // Create-only over an object: refused by the store.
        assert!(store().put_by_mode(&m, &key("a"), body(), Mode::CreateOnly, None).await.is_err());
        assert!(store().put_snapshot(&m, &key("a"), body(), PutAction::PutCreate).await.is_err());
        // Any other snapshot action is not a PUT.
        assert!(store().put_snapshot(&m, &key("b"), body(), PutAction::ReadExisting).await.is_err());
        assert!(m.head(&key("b")).await.is_err());
        store().put_snapshot(&m, &key("b"), body(), PutAction::PutCreate).await.unwrap();
        assert!(m.head(&key("b")).await.is_ok());
    }

    #[test]
    fn local_files_go_only_under_their_verdict() {
        use glidefs_kernels::export_lifecycle::Gate;
        let dir = tempfile::tempdir().unwrap();
        let f = dir.path().join("v.cache");
        std::fs::write(&f, b"1").unwrap();
        let files = vec![f.clone()];
        for g in [Gate::Stale, Gate::Unavailable, Gate::Resizing] {
            local().purge_files(g, &files);
            assert!(f.exists(), "{g:?} keeps the files");
        }
        // A cache that still owes the store blocks keeps its files.
        local().unwind_files(1, 0, &files);
        local().unwind_files(0, 1, &files);
        assert!(f.exists());
        local().unwind_files(0, 0, &files);
        assert!(!f.exists());
        std::fs::write(&f, b"1").unwrap();
        local().purge_files(Gate::Claim, &files);
        assert!(!f.exists());
    }

    #[test]
    fn a_v2_wal_is_never_rewritten_and_the_directory_syncs_only_for_its_gate() {
        use glidefs_kernels::durability::{SwapGate, WalFormat};
        let dir = tempfile::tempdir().unwrap();
        let wal = dir.path().join("w.wal");
        std::fs::write(&wal, b"old").unwrap();
        let tmp = dir.path().join("w.tmp");
        assert!(local().upgrade_wal_to_v2(WalFormat::V2, &tmp, &wal, b"new").is_err());
        assert_eq!(std::fs::read(&wal).unwrap(), b"old");
        local().upgrade_wal_to_v2(WalFormat::V1, &tmp, &wal, b"new").unwrap();
        assert_eq!(std::fs::read(&wal).unwrap(), b"new");
        // A directory that is not there: only the gate that syncs notices.
        let gone = dir.path().join("nope");
        local().sync_wal_dir(SwapGate::Append, &gone).unwrap();
        assert!(local().sync_wal_dir(SwapGate::SyncDirFirst, &gone).is_err());
    }
}
