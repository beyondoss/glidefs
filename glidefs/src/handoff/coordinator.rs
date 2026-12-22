//! `HandoffCoordinator` — the single struct that owns the handoff side
//! of every per-export operation.
//!
//! These methods used to hang off `ExportRouter`. They were moved here
//! to keep `router.rs` focused on the per-IO dispatch path it actually
//! exists for. The coordinator borrows the router via `Arc` and reaches
//! per-export state through a small set of `pub(crate)` accessors —
//! see `ExportRouter::exports_map`, `cache_dir`, and `ublk_server_mutex`.
//!
//! Construction happens in `cli/server.rs` next to the router build,
//! and the coordinator is threaded through `run_predecessor` /
//! `run_successor` and the `CutoverStrategy` contexts.

use std::marker::PhantomData;
use std::collections::HashMap;
use std::sync::Arc;

use tracing::{error, info, warn};

use crate::block::handler::BlockHandler;
use crate::block::router::{ExportRouter, RouterError};
use crate::block::state::Active;
use crate::block::fence::{Seed, adopt_seed};
use crate::block::write_cache::{HandoffPhase, WriteCache};
use crate::handoff::protocol::ExportSnapshot;
use glidefs_kernels::handoff_phase::{commit_wait, pred_reopens, serve_token, CommitGoAhead, Ended};

/// How long `freeze_all` waits for the writes admitted before the freeze to complete before it fails the handoff.
const CUT_WAIT: std::time::Duration = std::time::Duration::from_secs(30);

/// A successor's head read answers in this long or the export is refused by name. The store client's own bound (the configured request timeout,
/// 300 s by default, under its retry policy) is past every wait of the predecessor, so a silent store would end the handoff as a bare timeout.
const HEAD_READ_WAIT: std::time::Duration = std::time::Duration::from_secs(10);

/// `read` within [`HEAD_READ_WAIT`], its failure as the cause to report.
async fn head_read<T, E: std::fmt::Display>(read: impl std::future::Future<Output = Result<T, E>>) -> Result<T, String> {
    match tokio::time::timeout(HEAD_READ_WAIT, read).await {
        Ok(r) => r.map_err(|e| e.to_string()),
        Err(_) => Err(format!("the store did not answer within {}s", HEAD_READ_WAIT.as_secs())),
    }
}

/// All graceful-handoff entry points the predecessor/successor state
/// machines and `CutoverStrategy` impls need.
///
/// Construction is cheap (just an `Arc` clone of the router). Cloning
/// is encouraged when the coordinator needs to be shared across tasks.
pub struct HandoffCoordinator {
    router: Arc<ExportRouter>,
    /// This process holds a successor's gates ([`Self::hold_gates`] ran, [`Self::reopen_caches_after_commit`] has not): the predecessor path
    /// ([`Self::reopen_caches`]) must not reopen them (`handoff_phase::pred_reopens`).
    successor_gates_held: std::sync::atomic::AtomicBool,
    /// Test seam: the next `revive_after_failed_handoff` fails.
    #[cfg(test)]
    pub(crate) fail_revival: std::sync::atomic::AtomicBool,
    /// Test seam: `(expected, brought_back)` device names, in place of the snapshot's and the revived server's.
    #[cfg(test)]
    pub(crate) devices_seam: std::sync::Mutex<Option<(Vec<String>, Vec<String>)>>,
}

/// Proof that the successor's write gates are held (`handoff_phase::succ_hold`), minted only by [`HandoffCoordinator::hold_gates`].
pub struct GatesHeld(PhantomData<()>);

impl HandoffCoordinator {
    /// Wrap an existing router. The router stays the source of truth
    /// for per-export state; the coordinator just adds handoff-specific
    /// orchestration on top.
    pub fn new(router: Arc<ExportRouter>) -> Self {
        Self {
            router,
            successor_gates_held: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            fail_revival: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            devices_seam: std::sync::Mutex::new(None),
        }
    }

    /// Borrow the underlying router. Used where existing code paths
    /// still take `&Arc<ExportRouter>` (NBD/HTTP API, listener fd
    /// registry access, etc.) and we want to thread the coordinator
    /// without rewiring the world.
    pub fn router(&self) -> &Arc<ExportRouter> {
        &self.router
    }

    /// Sync handler lookup — needed by the `Fn` closure passed to
    /// `recover_devices_by_id`, which can't `.await`.
    pub fn get_handler_sync(&self, name: &str) -> Option<Arc<BlockHandler>> {
        self.router
            .exports_map()
            .get(name)
            .map(|e| Arc::clone(&e.value().handler))
    }

    /// True iff the kernel advertises `UBLK_F_PER_IO_DAEMON`. Used by
    /// the handoff strategy selector. Always false on non-ublk builds.
    pub fn is_per_io_daemon_supported(&self) -> bool {
        #[cfg(all(target_os = "linux", feature = "ublk"))]
        {
            match self.router.ublk_server_mutex().try_lock() {
                Ok(g) => g.kernel_features().per_io_daemon,
                Err(_) => false,
            }
        }
        #[cfg(not(all(target_os = "linux", feature = "ublk")))]
        {
            false
        }
    }

    /// Snapshot of exports for the predecessor to send in `HelloAck`.
    /// The exports whose ublk device the predecessor holds: what a revival must bring back (`handoff_phase::revival_complete`).
    pub fn expected_devices(&self, exports: &[ExportSnapshot]) -> Vec<String> {
        #[cfg(test)]
        if let Some((expected, _)) = self.devices_seam.lock().unwrap().as_ref() {
            return expected.clone();
        }
        exports.iter().filter(|e| e.ublk_dev_id.is_some()).map(|e| e.name.clone()).collect()
    }

    pub async fn snapshot(&self) -> Vec<ExportSnapshot> {
        let mut out: Vec<ExportSnapshot> = Vec::new();

        let names: Vec<String> = self
            .router
            .exports_map()
            .iter()
            .map(|e| e.key().clone())
            .collect();

        let dev_id_map: HashMap<String, i32> = {
            #[cfg(all(target_os = "linux", feature = "ublk"))]
            {
                let pairs = self.router.ublk_server_mutex().lock().await.snapshot_dev_ids();
                pairs.into_iter().map(|(id, name)| (name, id)).collect()
            }
            #[cfg(not(all(target_os = "linux", feature = "ublk")))]
            {
                HashMap::new()
            }
        };

        for name in names {
            let Some(state) = self.router.exports_map().get(&name) else {
                continue;
            };
            let state = state.value();
            let last_wal_seq = state.cache.last_persisted_seq();
            let (generation, lease_revision) = state.cache.held_token();
            out.push(ExportSnapshot {
                name: name.clone(),
                pool: state.pool.clone(),
                size_bytes: state.handler.device_size(),
                readonly: state.readonly,
                last_wal_seq,
                ublk_dev_id: dev_id_map.get(&name).copied(),
                generation,
                lease_revision,
            });
        }

        out
    }

    /// Successor-side: make the warmed router hold exactly the exports the
    /// predecessor lists, no more and no fewer. Returns the names that could
    /// not be adopted, each with its cause (empty on success).
    ///
    /// The live successor starts with an empty router. Its first WAL
    /// opens must come after the predecessor fences the set at HELLO.
    /// Reconciliation also handles a router with previously loaded exports.
    pub async fn adopt_snapshot(&self, snapshot: &[ExportSnapshot]) -> Vec<(String, String)> {
        use futures::stream::{self, StreamExt};
        use std::collections::HashMap;

        let listed: HashMap<&str, &ExportSnapshot> =
            snapshot.iter().map(|e| (e.name.as_str(), e)).collect();

        let warmed: Vec<(String, String, u64)> = self
            .router
            .exports_map()
            .iter()
            .map(|e| (e.key().clone(), e.value().pool.clone(), e.value().handler.device_size()))
            .collect();
        let mut stale = Vec::new();
        for (name, pool, size) in warmed {
            match listed.get(name.as_str()) {
                None => {
                    info!(export = %name, "handoff: export removed on predecessor during warming");
                    // No head at its pool means a purge: the local files go too.
                    // "Can't tell" keeps them.
                    let purged = matches!(self.router.head_incarnation(&name, &pool).await, Ok(None));
                    self.router.forget_export(&name, purged).await;
                }
                Some(snap) if snap.size_bytes != size => {
                    info!(export = %name, warmed = size, listed = snap.size_bytes,
                        "handoff: export resized on predecessor during warming");
                    self.router.forget_export(&name, false).await;
                    stale.push(name);
                }
                Some(_) => {}
            }
        }

        let to_warm: Vec<&ExportSnapshot> = snapshot
            .iter()
            .filter(|e| self.router.exports_map().get(&e.name).is_none())
            .collect();
        if !to_warm.is_empty() {
            info!(count = to_warm.len(), resized = stale.len(),
                "handoff: opening exports in the fenced snapshot");
        }

        let router = &self.router;
        let failed: Vec<(String, String)> = stream::iter(to_warm)
            .map(|snap| async move {
                let attach = async {
                    let config = match head_read(router.read_definition(&snap.name, &snap.pool)).await {
                        Ok(Some(config)) if config.name == snap.name && config.s3_prefix() == snap.pool => config,
                        Ok(Some(_)) => return Err("its head's definition points to another export or pool".to_string()),
                        Ok(None) => return Err("it has no head".to_string()),
                        Err(e) => return Err(format!("its head could not be read: {e}")),
                    };
                    router.create_export(config, snap.readonly, None, None).await.map_err(|e| format!("it could not be attached: {e}"))
                };
                attach.await.err().map(|cause| (snap.name.clone(), cause))
            })
            .buffer_unordered(16)
            .filter_map(|failed| async move { failed })
            .collect()
            .await;

        // The successor is the same writer as the predecessor: it holds the token the predecessor held, so its commits are admitted. The head is the
        // one place that holds a volume's token, so the successor reads it from the store and `fence_kernel::adopt_seed` decides. A head it cannot
        // read refuses the export: the handoff aborts and the predecessor keeps serving.
        let refused: Vec<(String, String)> = stream::iter(snapshot.iter().filter(|e| !failed.iter().any(|(name, _)| *name == e.name)))
            .map(|snap| async move { self.seed_export(snap).await.err().map(|cause| (snap.name.clone(), cause)) })
            .buffer_unordered(16)
            .filter_map(|refused| async move { refused })
            .collect()
            .await;
        let mut failed = failed;
        failed.extend(refused);
        for (name, cause) in &failed {
            warn!(export = %name, %cause, "handoff: a listed export cannot be adopted");
        }
        failed
    }

    /// Give the warmed export of `snap` the predecessor's token. `Err`: the cause it cannot be adopted.
    async fn seed_export(&self, snap: &ExportSnapshot) -> Result<(), String> {
        let Some(state) = self.router.exports_map().get(&snap.name) else {
            return Err("it is not in the successor's router".to_string());
        };
        // The persisted definition and the loaded manifest can differ. Check the device the successor would actually serve.
        if state.pool != snap.pool || state.handler.device_size() != snap.size_bytes || state.readonly != snap.readonly {
            return Err(format!(
                "the warmed device (pool {}, {} bytes, readonly {}) is not the listed one (pool {}, {} bytes, readonly {})",
                state.pool, state.handler.device_size(), state.readonly, snap.pool, snap.size_bytes, snap.readonly
            ));
        }
        let cache = Arc::clone(&state.cache);
        let content_store = Arc::clone(&state.content_store);
        // `mut_handoff_reads_the_body_token`: the manifest body, where no commit writes a token.
        let body = {
            let m = state.volume_manifest.read();
            crate::block::fence::compose_token(m.generation, m.lease_revision)
        };
        drop(state);
        let head = match content_store.heads() {
            Ok(heads) => head_read(heads.read_raw(&snap.name)).await,
            Err(e) => Err(e.to_string()),
        };
        let token = match head {
            Ok(Some(_)) if cfg!(feature = "mut_handoff_reads_the_body_token") => body,
            Ok(Some(read)) => read.head().tok,
            Ok(None) => return Err("it has no head".to_string()),
            Err(e) => return Err(format!("its head could not be read: {e}")),
        };
        match adopt_seed(token, snap.generation, snap.lease_revision) {
            Seed::Adopt => cache.seed_held_token(snap.generation, snap.lease_revision).map_err(|e| format!("its token could not be persisted: {e}")),
            Seed::Fenced => {
                warn!(export = %snap.name, "handoff: a newer holder owns this volume; it is served fenced (writes refused)");
                cache.latch_fenced_by_newer_owner();
                Ok(())
            }
            Seed::Refuse => Err(format!("its head's token {token} is below the predecessor's")),
        }
    }

    /// The export set is fenced, but clients may still write. Stop new
    /// rotations and let each admitted flush finish *before* HELLO_ACK.
    /// Otherwise the successor can open the new active file with a bitmap
    /// that still points at blocks in the predecessor's flushing file.
    /// That file can disappear before takeover when the flush commits.
    pub(crate) async fn prepare_snapshot(&self) -> Result<(), RouterError> {
        let mut pending: Vec<_> = self.router.exports_map().iter().filter_map(|entry| {
            let cache = &entry.value().cache;
            cache.freeze_flushes();
            (!cache.cut_flushes()).then(|| (entry.key().clone(), Arc::clone(cache)))
        }).collect();

        // One deadline for the whole set. No map guard crosses an await.
        let deadline = tokio::time::Instant::now() + CUT_WAIT;
        while let Some((name, _)) = pending.first() {
            if tokio::time::Instant::now() >= deadline {
                return Err(RouterError::ShutdownIncomplete {
                    incomplete_count: pending.len(),
                    details: format!("flush on '{name}' still active after {}s, refusing successor open", CUT_WAIT.as_secs()),
                });
            }
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            pending.retain(|(_, cache)| !cache.cut_flushes());
        }
        // Take the checkpoint lock after the last rotation and before the
        // successor can read metadata. A later checkpoint must keep the WAL.
        self.set_all_caches_phase(HandoffPhase::Warming).await;
        Ok(())
    }

    /// Set the per-export handoff phase on every WriteCache and freeze its flush gate (any phase but `Idle`: [`Self::reopen_caches`]).
    pub async fn set_all_caches_phase(&self, phase: HandoffPhase) {
        debug_assert!(!matches!(phase, HandoffPhase::Idle), "Idle goes through reopen_caches");
        let caches: Vec<Arc<WriteCache<Active>>> = self
            .router
            .exports_map()
            .iter()
            .map(|e| Arc::clone(&e.value().cache))
            .collect();
        for c in caches {
            c.set_handoff_phase(phase).await;
            c.freeze_flushes();
        }
    }

    /// The predecessor's handoff ended as `ended`: every cache goes back to `Idle` and its flush gate reopens (a checkpoint may truncate the WAL, a
    /// PUT may go out) only where `handoff_phase::pred_reopens` says: never after a successor took over or may be replaying, and never while this
    /// process holds a successor's gates. The successor's caches reopen only through [`Self::reopen_caches_after_commit`], the one path that takes the
    /// `CommitGoAhead`: no bool and no `Ended` verdict reaches a successor's flush gate. A predecessor-path call that the held gates alone refuse
    /// (`Ended` said reopen) is a bug of the caller and is logged at error.
    pub async fn reopen_caches(&self, ended: Ended) {
        let held = self.successor_gates_held.load(std::sync::atomic::Ordering::Acquire);
        if pred_reopens(ended, held) {
            self.reopen_all_caches().await;
        } else if held && pred_reopens(ended, false) {
            error!(?ended, "the predecessor path asked to reopen caches while a successor's gates are held: they stay held until COMMIT's go-ahead");
        }
    }

    /// The successor's caches reopen (its flush gates, so a checkpoint may truncate the WAL and a PUT may go out) once COMMIT arrived: only
    /// with the go-ahead [`Self::release_gates`] returns. Then, the WALs being this process's alone, it takes up what the predecessor did not
    /// list (`ExportRouter::take_up_unlisted`).
    pub async fn reopen_caches_after_commit(&self, _go: &CommitGoAhead) {
        self.reopen_all_caches().await;
        self.successor_gates_held.store(false, std::sync::atomic::Ordering::Release);
        // Caches opened from now on are born Idle, or they never flush.
        crate::block::write_cache::set_successor_passive(false);
        self.router.take_up_unlisted().await;
    }

    async fn reopen_all_caches(&self) {
        let caches: Vec<Arc<WriteCache<Active>>> = self
            .router
            .exports_map()
            .iter()
            .map(|e| Arc::clone(&e.value().cache))
            .collect();
        for c in caches {
            c.set_handoff_phase(HandoffPhase::Idle).await;
            c.unfreeze_flushes(true);
        }
    }

    /// Quiesce every export for handoff: mark BlockHandlers as frozen,
    /// wait for any in-flight atomic flush to complete, then
    /// `cache.flush()` to fsync each WAL. See `ARCHITECTURE.md`.
    ///
    /// The flush gates have already drained before HELLO_ACK. Recheck
    /// them at the write cut so PREDS_DEAD requires both cuts.
    pub async fn freeze_all(&self) -> Result<(), RouterError> {
        let states: Vec<(String, Arc<BlockHandler>, Arc<WriteCache<Active>>)> = self
            .router
            .exports_map()
            .iter()
            .map(|e| {
                let name = e.key().clone();
                let state = e.value();
                (name, Arc::clone(&state.handler), Arc::clone(&state.cache))
            })
            .collect();

        if states.is_empty() {
            return Ok(());
        }

        info!(count = states.len(), "handoff: freezing all handlers");
        for (_, handler, cache) in &states {
            handler.freeze();
            // Pause the per-export checkpoint truncate so the WAL
            // stays intact for the successor's tail-replay window.
            cache.set_handoff_phase(HandoffPhase::Freezing).await;
            // No flush, snapshot, drain or manifest sync starts from here; the cut below waits for the ones running.
            cache.freeze_flushes();
        }

        use futures::stream::{self, StreamExt};

        // CUT: every write admitted before the freeze completes before the WAL is fsynced and the successor replays it (the proven
        // `handoff_phase::cut`). A write that does not finish in time fails the freeze (the caller aborts and reopens the gates): the successor
        // never replays under a predecessor that can still append.
        let cut_errs: Vec<_> = stream::iter(states.iter().map(|(name, handler, cache)| (name.clone(), Arc::clone(handler), Arc::clone(cache))))
            .map(|(name, handler, cache)| async move {
                let deadline = tokio::time::Instant::now() + CUT_WAIT;
                loop {
                    // Both gates, every pass: the writes (WAL appends) and the flushes (every PUT) admitted before the freeze are done.
                    let writes_cut = handler.cut_for_handoff();
                    let flushes_cut = cache.cut_flushes();
                    if writes_cut && flushes_cut {
                        return None;
                    }
                    if tokio::time::Instant::now() >= deadline {
                        return Some(name);
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                }
            })
            .buffer_unordered(16)
            .filter_map(|r| async move { r })
            .collect()
            .await;
        let cut_done = cut_errs.is_empty();
        let cut_err = cut_errs.into_iter().next();

        // The FLUSH runs only after a cut: it syncs the data, appends a marker over every write acknowledged before the freeze and syncs the WAL
        // (`WriteCache::flush`), so the successor's replay and a crash of it right after find every one.
        let errs: Vec<(String, String)> = if cut_done {
            stream::iter(states.into_iter())
                .map(|(name, _handler, cache)| async move {
                    tokio::task::spawn_blocking(move || cache.flush())
                        .await
                        .map_err(|e| (name.clone(), format!("join: {e}")))
                        .and_then(|r| r.map_err(|e| (name, format!("flush: {e}"))))
                })
                .buffer_unordered(16)
                .filter_map(|r| async move { r.err() })
                .collect()
                .await
        } else {
            Vec::new()
        };

        // The predecessor reports frozen only when the cut and the flush both completed (`durability::freeze_verdict`); a cut that timed out
        // never reaches the flush and is refused by the same verdict.
        let flush_done = cut_done && errs.is_empty();
        if glidefs_kernels::durability::freeze_verdict(cut_done, flush_done) == glidefs_kernels::durability::Freeze::Abort {
            if let Some(name) = cut_err {
                return Err(RouterError::ShutdownIncomplete {
                    incomplete_count: 1,
                    details: format!("writes or flushes still in flight on '{name}' after {}s; handoff not cut (nothing proceeds past a flush in flight)", CUT_WAIT.as_secs()),
                });
            }
            let (name, detail) = errs.into_iter().next().unwrap_or_else(|| (String::new(), "the cut or the flush did not complete".to_string()));
            return Err(RouterError::ShutdownIncomplete {
                incomplete_count: 1,
                details: format!("freeze fsync failed for '{name}': {detail}"),
            });
        }

        Ok(())
    }

    /// Reverse [`Self::freeze_all`]. Called on the predecessor's
    /// revival path if the successor crashes between PREDS_DEAD and
    /// ALIVE.
    /// Reopen every gate: a cut gate reopens only when `successor_quiet` (the kernel's `abort_quiet`: PREDS_DEAD was not sent, or the successor
    /// was reaped). Called only when `handoff_phase::gate_after` says to open them.
    ///
    /// A successor's held gates (`hold_gates`) are never reopened here, whatever the predecessor path says (`handoff_phase::pred_reopens`, the same
    /// decision as [`Self::reopen_caches`]): they reopen only through [`Self::reopen_caches_after_commit`]. A call that finds them held is a bug of the
    /// caller and is logged at error.
    pub async fn unfreeze_all(&self, successor_quiet: bool) {
        let held = self.successor_gates_held.load(std::sync::atomic::Ordering::Acquire);
        if !pred_reopens(Ended::Aborted, held) && !cfg!(feature = "mut_unfreeze_all_ignores_held") {
            error!("the predecessor path asked to unfreeze while a successor's gates are held: they stay held until COMMIT's go-ahead");
            return;
        }
        let states: Vec<(Arc<BlockHandler>, Arc<WriteCache<Active>>)> = self
            .router
            .exports_map()
            .iter()
            .map(|e| {
                let s = e.value();
                (Arc::clone(&s.handler), Arc::clone(&s.cache))
            })
            .collect();
        for (h, c) in states {
            h.unfreeze(successor_quiet);
            c.set_handoff_phase(HandoffPhase::Idle).await;
            c.unfreeze_flushes(successor_quiet);
        }
        info!("handoff: handlers unfrozen (handoff aborted)");
    }

    /// Successor-side, before the devices are recovered: every handler holds its write gate until the predecessor's COMMIT, so no guest write
    /// is admitted (and acknowledged) before the predecessor can no longer revive (`handoff_phase::succ_hold`).
    ///
    /// Returns the proof the gates are held. [`Self::recover_handoff_devices`], the step that makes a device reach the guest, takes it, so a
    /// strategy (CRH, a future per-I/O daemon) cannot recover a device without the hold: the writes it would serve need the gate, and the gate
    /// opens only through [`Self::release_gates`] (`handoff_phase::succ_release`).
    /// `GatesHeld`'s field is private, so no strategy can name one without calling this.
    #[must_use = "recovering a device needs the proof the gates are held"]
    pub fn hold_gates(&self) -> GatesHeld {
        self.successor_gates_held.store(true, std::sync::atomic::Ordering::Release);
        for e in self.router.exports_map().iter() {
            e.value().handler.hold_for_commit();
        }
        GatesHeld(PhantomData)
    }

    /// Successor-side, after ALIVE: the wait for COMMIT ended. The verdict (`handoff_phase::commit_wait`) mints the go-ahead first
    /// (`handoff_phase::serve_token`: `Some` only when COMMIT arrived); every handler's gate opens only with it (`handoff_phase::succ_open`, the
    /// only fn that opens a held gate; no bool reaches it). Without it they stay held and the successor exits.
    ///
    /// Returns the go-ahead. The successor's serving path ([`Self::reopen_caches_after_commit`]) takes it, so nothing serves before COMMIT.
    #[must_use = "the successor serves only with the go-ahead"]
    pub fn release_gates(&self, committed: bool) -> Option<CommitGoAhead> {
        let go = serve_token(commit_wait(committed));
        for e in self.router.exports_map().iter() {
            e.value().handler.release_after_commit(go.as_ref());
        }
        go
    }

    /// Take the UblkServer out of the router and drop it. This is the
    /// kernel-level CRH cutover: dropping closes io_uring fds, which
    /// causes the kernel to transition every device to QUIESCED.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    pub async fn take_ublk_server(&self) -> Result<(), RouterError> {
        let old = self.router.take_ublk_server_idle().await?;
        if let Err(e) = old.shutdown().await {
            return Err(RouterError::ShutdownIncomplete {
                incomplete_count: 1,
                details: format!("ublk server shutdown failed during handoff cutover: {e}"),
            });
        }
        info!("handoff: ublk server dropped; kernel devices QUIESCED");
        Ok(())
    }

    /// Successor-side, every exported volume whatever its transport (ublk or NBD): replay the WAL tail, resolve the flushing file, reload the
    /// manifest from the store, and adopt the export only when the proven verdict says the cache and manifest are current
    /// (`handoff_phase::takeover_verdict`: the replay reached the predecessor's `last_wal_seq`, the manifest is the store's). Any export refused,
    /// or any step failing, fails the takeover: the successor sends Abort and the predecessor revives, so nothing stale is served.
    ///
    /// The WAL replay and flush-file recovery were deferred in `WriteCache::open` (passive mode): touching the active data file or the flushing
    /// file while the predecessor was still uploading would race writes and corrupt blocks.
    pub async fn takeover_exports(&self, exports: &[ExportSnapshot]) -> Result<(), RouterError> {
        use glidefs_kernels::handoff_phase::{Fetch, Takeover, takeover_verdict};
        let incomplete = |details: String| RouterError::ShutdownIncomplete { incomplete_count: 1, details };
        for snap in exports {
            let Some(state) = self.router.exports_map().get(&snap.name) else {
                return Err(incomplete(format!("takeover: '{}' is not in the successor's router", snap.name)));
            };
            let cache = Arc::clone(&state.value().cache);
            let cs = Arc::clone(&state.value().content_store);
            let vm = Arc::clone(&state.value().volume_manifest);
            drop(state);

            let replay_cache = Arc::clone(&cache);
            match tokio::task::spawn_blocking(move || replay_cache.replay_wal_tail()).await {
                Ok(Ok(n)) => {
                    if n > 0 {
                        info!(export = %snap.name, replayed = n, "handoff: tail-replayed WAL entries");
                    }
                }
                Ok(Err(e)) => return Err(incomplete(format!("WAL tail replay failed for '{}': {e}", snap.name))),
                Err(e) => return Err(incomplete(format!("spawn_blocking failed: {e}"))),
            }
            let flush_cache = Arc::clone(&cache);
            match tokio::task::spawn_blocking(move || flush_cache.recover_pending_flush_file()).await {
                Ok(Ok(n)) => {
                    if n > 0 {
                        info!(export = %snap.name, acted_on = n, "handoff: post-takeover flush-file recovery");
                    }
                }
                Ok(Err(e)) => {
                    return Err(incomplete(format!("post-takeover flush-file recovery failed for '{}': {e}", snap.name)));
                }
                Err(e) => return Err(incomplete(format!("spawn_blocking failed: {e}"))),
            }

            // The manifest loaded at WARMING predates the predecessor's freeze: it may have synced packs since. Reload it, and read the verdict
            // from what the reload found.
            // The successor holds the head the predecessor's last commit left: attached again at the token it took over (equal to the head's:
            // nothing is written), so V_own and V_a are that commit's and the next commit is conditioned on it (`HeadRegister::attach`).
            let held = {
                let (g, l) = cache.held_token();
                crate::block::fence::compose_token(g, l)
            };
            let (fetch, fetched) = match cs.heads() {
                Ok(heads) => match head_read(heads.read(&snap.name)).await {
                    // No head: the verdict reads `Absent`, as a head fetch that finds nothing always has.
                    Ok(None) => (Fetch::Absent, None),
                    // The successor's attach decides through the cache-loss verdict like every writer's: the head's mark is the predecessor's id, which
                    // this directory (the one the predecessor wrote) owns, so the verdict is `Replay` and the mark stays the directory's; a head that
                    // carries a mark this directory does not own refuses the takeover (the successor sends Abort and the predecessor revives).
                    // Superseded before the handoff (another node attached since this node held it): nothing of it is reloaded or seized. It stays
                    // fenced until a re-attach or a detach closes it, and the takeover goes on for the rest.
                    Ok(Some(read)) if self.router.successor_superseded(&cache, *read.head())? => {
                        cache.latch_fenced_by_newer_owner();
                        self.router.report_stranded(&snap.name, &cache);
                        continue;
                    }
                    // A newer holder took the volume since it was adopted: nothing is seized. The store's manifest is loaded and the export is served
                    // fenced, as a restart of a superseded node serves it; the takeover goes on for the rest.
                    Ok(Some(read)) if adopt_seed(read.head().tok, snap.generation, snap.lease_revision) == Seed::Fenced => {
                        cache.latch_fenced_by_newer_owner();
                        self.router.report_stranded(&snap.name, &cache);
                        match crate::block::volume_manifest::VolumeManifest::deserialize(&read.body.manifest) {
                            Ok(new_vm) => (Fetch::Fetched, Some((new_vm, None))),
                            Err(e) => {
                                tracing::warn!(export = %snap.name, error = %e, "handoff: the reloaded manifest does not parse");
                                (Fetch::Failed, None)
                            }
                        }
                    }
                    Ok(Some(read)) => match cache.seize_marked(&heads, read, Some(held), None).await {
                        Ok(handle) => {
                            let (_, body) = handle.current().await;
                            match crate::block::volume_manifest::VolumeManifest::deserialize(&body.manifest) {
                                Ok(new_vm) => (Fetch::Fetched, Some((new_vm, Some(handle)))),
                                Err(e) => {
                                    tracing::warn!(export = %snap.name, error = %e, "handoff: the reloaded manifest does not parse");
                                    (Fetch::Failed, None)
                                }
                            }
                        }
                        // The head was written between the read and the seize: nothing was seized; fenced until a re-attach judges it.
                        Err(crate::block::write_cache::CacheError::HeadMoved) => {
                            cache.inner().fenced.store(true, std::sync::atomic::Ordering::Release);
                            tracing::warn!(export = %snap.name, "handoff: another writer wrote the head; the export stays fenced");
                            self.router.report_stranded(&snap.name, &cache);
                            continue;
                        }
                        Err(e) => {
                            tracing::warn!(export = %snap.name, error = %e, "handoff: the head fetch failed");
                            (Fetch::Failed, None)
                        }
                    },
                    Err(e) => {
                        tracing::warn!(export = %snap.name, error = %e, "handoff: the head fetch failed");
                        (Fetch::Failed, None)
                    }
                },
                Err(e) => {
                    tracing::warn!(export = %snap.name, error = %e, "handoff: no head register");
                    (Fetch::Failed, None)
                }
            };
            let local_manifest_empty = vm.read().all_pack_ids().is_empty();
            match takeover_verdict(cache.last_persisted_seq(), snap.last_wal_seq, fetch, local_manifest_empty) {
                Takeover::Adopt => {
                    if let Some((new_vm, handle)) = fetched {
                        *vm.write() = new_vm;
                        if let Some(handle) = handle {
                            cache.set_head(Arc::new(handle)).await;
                        }
                        info!(export = %snap.name, "handoff: reloaded volume manifest from the store");
                    }
                }
                Takeover::Refuse => {
                    return Err(incomplete(format!(
                        "takeover refused for '{}': replayed seq {} of {}, manifest {:?}",
                        snap.name,
                        cache.last_persisted_seq(),
                        snap.last_wal_seq,
                        fetch
                    )));
                }
            }
        }
        Ok(())
    }

    /// Successor-side: recover the QUIESCED devices the predecessor left behind. Called from `CrhStrategy::successor_takeover`, after
    /// [`Self::takeover_exports`] adopted every export.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    pub async fn recover_handoff_devices(
        &self,
        ids: &[(i32, String)],
        _held: &GatesHeld,
    ) -> Result<usize, RouterError> {
        let mut server = self.router.ublk_server_mutex().lock().await;
        let exports = self.router.exports_map();
        let get_handler = |name: &str| -> Option<Arc<BlockHandler>> {
            exports.get(name).map(|e| Arc::clone(&e.value().handler))
        };
        let done = server.recover_devices_by_id(ids, get_handler).await;
        self.router.withhold_parked(done.parked);
        Ok(done.recovered)
    }

    /// Predecessor-side revival: the successor crashed after we already
    /// dropped our UblkServer. Spin up a fresh UblkServer and recover
    /// our own QUIESCED devices via the standard crash-recovery path.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    pub async fn revive_after_failed_handoff(&self) -> Result<Vec<String>, RouterError> {
        info!("handoff: reviving after failed handoff");
        #[cfg(test)]
        if let Some(r) = self.revival_seam() {
            return r;
        }
        // Swapped once no register is running (`ublk_reserve_kernel::wait_step`); a register or teardown that reserved in the previous server would otherwise
        // be dropped with it, stranding its delete and leaving its device unnamed.
        let fresh = crate::block::ublk::UblkServer::new().with_cache_dir(self.router.cache_dir_path().to_path_buf());
        drop(self.router.replace_ublk_server_idle(fresh).await?);
        let mut server = self.router.ublk_server_mutex().lock().await;
        let exports = self.router.exports_map();
        let get_handler = |name: &str| -> Option<Arc<BlockHandler>> {
            exports.get(name).map(|e| Arc::clone(&e.value().handler))
        };
        let done = server.recover_quiesced_devices(get_handler, |name| self.router.owes_export(name)).await;
        let recovered = done.recovered;
        self.router.withhold_parked(done.parked);
        let back: Vec<String> = server.snapshot_dev_ids().into_iter().map(|(_, name)| name).collect();
        info!(recovered, "handoff: revival complete");
        Ok(back)
    }

    /// The test seam of a revival: an injected failure, or the injected set of devices brought back.
    #[cfg(all(test, target_os = "linux", feature = "ublk"))]
    fn revival_seam(&self) -> Option<Result<Vec<String>, RouterError>> {
        if self.fail_revival.load(std::sync::atomic::Ordering::SeqCst) {
            return Some(Err(RouterError::ShutdownIncomplete { incomplete_count: 1, details: "injected revival failure".into() }));
        }
        self.devices_seam.lock().unwrap().as_ref().map(|(_, back)| Ok(back.clone()))
    }

    // --- Stubs for non-ublk builds ---
    #[cfg(not(all(target_os = "linux", feature = "ublk")))]
    pub async fn take_ublk_server(&self) -> Result<(), RouterError> {
        Ok(())
    }
    #[cfg(not(all(target_os = "linux", feature = "ublk")))]
    pub async fn recover_handoff_devices(
        &self,
        _ids: &[(i32, String)],
        _held: &GatesHeld,
    ) -> Result<usize, RouterError> {
        Ok(0)
    }
    #[cfg(not(all(target_os = "linux", feature = "ublk")))]
    pub async fn revive_after_failed_handoff(&self) -> Result<Vec<String>, RouterError> {
        #[cfg(test)]
        if let Some(r) = self.revival_seam() {
            return r;
        }
        Ok(Vec::new())
    }

    /// The test seam of a revival: an injected failure, or the injected set of devices brought back.
    #[cfg(all(test, not(all(target_os = "linux", feature = "ublk"))))]
    fn revival_seam(&self) -> Option<Result<Vec<String>, RouterError>> {
        if self.fail_revival.load(std::sync::atomic::Ordering::SeqCst) {
            return Some(Err(RouterError::ShutdownIncomplete { incomplete_count: 1, details: "injected revival failure".into() }));
        }
        self.devices_seam.lock().unwrap().as_ref().map(|(_, back)| Ok(back.clone()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ExportConfig;

    fn config(name: &str, size_gb: f64) -> ExportConfig {
        ExportConfig {
            name: name.to_string(),
            size_gb,
            s3_prefix: None,
            block_size: None,
            flush_threshold: None,
            flush_mode: None,
            transport: None,
            compaction_cooldown: None,
            source: None,
            kind: None,
            ublk_queues: None,
        }
    }

    fn listed(name: &str, size_gb: f64) -> ExportSnapshot {
        ExportSnapshot {
            name: name.to_string(),
            pool: name.to_string(),
            size_bytes: (size_gb * 1_073_741_824.0) as u64,
            readonly: false,
            last_wal_seq: 0,
            ublk_dev_id: None,
            generation: 1,
            lease_revision: 1,
        }
    }

    #[tokio::test]
    async fn empty_successor_adopts_only_listed_exports_and_requires_their_actual_size() {
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let pred = ExportRouter::new_for_test_with_store(Arc::clone(&store)).await;
        for name in ["kept", "removed", "wrong-size"] {
            pred.create_attached_for_test(config(name, 0.01)).await;
            // The predecessor's node is gone and its cache with it: a clean drain left no writer mark, so the successor's attach proceeds (bug 22).
            pred.detach_export(name).await.unwrap();
        }
        let router = Arc::new(ExportRouter::new_for_test_beside(store, &pred).await);
        let coord = HandoffCoordinator::new(Arc::clone(&router));
        let failed = coord.adopt_snapshot(&[listed("kept", 0.01), listed("wrong-size", 0.02)]).await;
        assert_eq!(failed.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>(), ["wrong-size"]);
        assert!(router.get_handler("kept").await.is_some());
        assert!(router.get_handler("removed").await.is_none());
    }

    /// A successor's held flush gates are reopened only through the go-ahead: the predecessor path (`reopen_caches`), whatever its `Ended` verdict, leaves
    /// them held while `hold_gates` stands, and `reopen_caches_after_commit` (taking the `CommitGoAhead`) reopens them. Red under
    /// `mut_h_held_pred_reopens` (the held flag is ignored).
    #[tokio::test]
    async fn a_predecessor_reopen_leaves_a_held_successor_gate_held() {
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let router = Arc::new(ExportRouter::new_for_test_with_store(store).await);
        router.create_attached_for_test(config("vol", 0.01)).await;
        let coord = HandoffCoordinator::new(Arc::clone(&router));
        let cache = Arc::clone(&router.exports_map().get("vol").unwrap().value().cache);
        let _held = coord.hold_gates();
        coord.set_all_caches_phase(HandoffPhase::Cutover).await;
        for ended in [Ended::Aborted, Ended::Revived, Ended::Succeeded, Ended::NotServed] {
            coord.reopen_caches(ended).await;
            assert_eq!(cache.handoff_phase(), HandoffPhase::Cutover, "{ended:?}: the predecessor path left the successor's held gate held");
        }
        let go = coord.release_gates(true).expect("COMMIT arrived");
        coord.reopen_caches_after_commit(&go).await;
        assert_eq!(cache.handoff_phase(), HandoffPhase::Idle, "the go-ahead reopens it");
        // With nothing held, the predecessor's aborted handoff reopens as before.
        coord.set_all_caches_phase(HandoffPhase::Cutover).await;
        coord.reopen_caches(Ended::Aborted).await;
        assert_eq!(cache.handoff_phase(), HandoffPhase::Idle, "no held successor gate: an aborted handoff reopens");
    }

    /// `unfreeze_all` (every predecessor abort path: `predecessor.rs` freeze failure, serve and revive) reopens nothing while a successor's gates are held,
    /// for either `successor_quiet`; once COMMIT's go-ahead reopens them and nothing is held it reopens again. Red under `mut_unfreeze_all_ignores_held`.
    #[tokio::test]
    async fn unfreeze_all_leaves_a_held_successor_gate_held() {
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let router = Arc::new(ExportRouter::new_for_test_with_store(store).await);
        router.create_attached_for_test(config("vol", 0.01)).await;
        let coord = HandoffCoordinator::new(Arc::clone(&router));
        let cache = Arc::clone(&router.exports_map().get("vol").unwrap().value().cache);
        let _held = coord.hold_gates();
        coord.set_all_caches_phase(HandoffPhase::Cutover).await;
        for quiet in [true, false] {
            coord.unfreeze_all(quiet).await;
            assert_eq!(cache.handoff_phase(), HandoffPhase::Cutover, "quiet={quiet}: unfreeze_all left the successor's held gate held");
        }
        let go = coord.release_gates(true).expect("COMMIT arrived");
        coord.reopen_caches_after_commit(&go).await;
        assert_eq!(cache.handoff_phase(), HandoffPhase::Idle, "the go-ahead reopens it");
        coord.set_all_caches_phase(HandoffPhase::Cutover).await;
        coord.unfreeze_all(true).await;
        assert_eq!(cache.handoff_phase(), HandoffPhase::Idle, "nothing held: the abort path reopens");
    }

    /// The successor warmed {kept, gone, grown@0.01}; the predecessor now lists
    /// {kept, grown@0.02, born}. Adopting must leave exactly that set, at those
    /// sizes, and report an export it cannot warm instead of skipping it.
    #[tokio::test]
    async fn adopt_snapshot_matches_the_listed_set() {
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let router = Arc::new(ExportRouter::new_for_test_with_store(Arc::clone(&store)).await);
        for (n, gb) in [("kept", 0.01), ("gone", 0.01)] {
            router.create_attached_for_test(config(n, gb)).await;
        }
        // Unfenced: `resize_export` of a volume attached with a token fails today (its fork into the same name forgets the held token).
        router.create_export(config("grown", 0.01), false, None, None).await.unwrap();
        // The predecessor (another node of the same bucket) created `born` after we warmed, and grew `grown`: both definitions are in their
        // heads (T4.1), which the successor reads at the pool the predecessor lists.
        let pred = ExportRouter::new_for_test_beside(Arc::clone(&store), &router).await;
        pred.create_attached_for_test(config("born", 0.01)).await;
        pred.detach_export("born").await.unwrap(); // drained: no writer mark, so another node's attach proceeds (bug 22)
        router.resize_export("grown", 0.02).await.unwrap();
        router.forget_export("grown", false).await;
        let coord = HandoffCoordinator::new(Arc::clone(&router));

        let failed = coord
            .adopt_snapshot(&[
                listed("kept", 0.01),
                ExportSnapshot { generation: 0, lease_revision: 0, ..listed("grown", 0.02) },
                listed("born", 0.01),
                listed("undefined", 0.01), // no head anywhere
            ])
            .await;

        assert_eq!(failed, vec![("undefined".to_string(), "it has no head".to_string())]);
        let mut names = router.list_export_names().await;
        names.sort();
        assert_eq!(names, ["born", "grown", "kept"]);
        let grown = router.get_handler("grown").await.unwrap();
        assert_eq!(grown.device_size(), listed("grown", 0.02).size_bytes);
    }

    /// The successor's head attach decides through the cache-loss verdict like every writer's (bug 22): a successor whose cache directory does not own the
    /// head's writer mark (an empty cache over an undrained foreign mark) is refused, so the takeover fails and the predecessor revives, and the head's
    /// mark is untouched. Red under `mut_cache_loss_today` (main attaches it with no verdict).
    #[tokio::test]
    async fn a_successor_with_an_empty_cache_over_a_foreign_mark_fails_the_takeover() {
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let origin = ExportRouter::new_for_test_with_store(Arc::clone(&store)).await;
        origin.create_attached_for_test(config("vol", 0.01)).await;
        origin.detach_export("vol").await.unwrap();
        let router = Arc::new(ExportRouter::new_for_test_beside(Arc::clone(&store), &origin).await);
        let coord = HandoffCoordinator::new(Arc::clone(&router));
        assert!(coord.adopt_snapshot(&[listed("vol", 0.01)]).await.is_empty(), "the successor warms the volume");
        // The warm attach set the head's mark; the successor's directory is then lost (its id file goes), so it does not own the mark it must take over.
        let heads = origin.content_store_for_prefix("vol").heads().unwrap();
        let mark = heads.read("vol").await.unwrap().unwrap().head().mark;
        assert_ne!(mark, 0, "the warm attach set the writer mark");
        std::fs::remove_file(router.cache_dir_path().join("vol.attach")).unwrap();
        let before = crate::failloud::count(crate::failloud::Leak::CacheLost);
        let err = coord.takeover_exports(&[listed("vol", 0.01)]).await.unwrap_err();
        assert!(err.to_string().contains("head fetch failed") || matches!(err, RouterError::ShutdownIncomplete { .. }), "{err}");
        assert_eq!(crate::failloud::count(crate::failloud::Leak::CacheLost), before + 1, "the refusal is counted (paged)");
        assert_eq!(heads.read("vol").await.unwrap().unwrap().head().mark, mark, "the refused takeover left the head's mark");
    }
}
