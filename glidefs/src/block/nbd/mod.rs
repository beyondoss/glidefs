#![allow(clippy::cast_possible_wrap, clippy::cast_sign_loss, clippy::cast_possible_truncation)]
//! NBD kernel device management via generic netlink (`NBD_GENL`).
//!
//! Creates `/dev/nbdN` block devices backed by `BlockHandler` instances. Each
//! device is wired up internally: a Unix socketpair connects the kernel NBD
//! module to the existing NBD session handler, and netlink registers the device.
//!
//! # Architecture
//!
//! ```text
//! Kernel (/dev/nbdN)
//!   ↕ NBD commands over socketpair
//! NBD session (handle_client_stream)
//!   ↕ BlockHandler
//! WriteCache + ContentStore + S3
//! ```
//!
//! The orchestrator never touches the socket. It creates an export via the
//! HTTP API and gets back a device path.

pub(crate) mod netlink;

use crate::block::protocol::TRANSMISSION_FLAGS;
use glidefs_kernels::attempts::{next_try, Next, Site};
use glidefs_kernels::device_map_kernel::{map_removal, removal_verdict, MapRemoval};
use glidefs_kernels::nbd_queue::{param_file, queue_tuning, QueueParam};
use crate::block::router::ExportRouter;
use crate::block::server::handle_client_stream;
use crate::task;
use std::collections::HashMap;
use std::os::fd::{AsRawFd, IntoRawFd};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::net::UnixStream;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

/// Default dead connection timeout in seconds.
/// Enables kernel-side I/O queueing during restarts (zero-downtime upgrades).
const DEFAULT_DEAD_CONN_TIMEOUT: u32 = 30;

/// Kernel NBD disconnects that failed for a reason other than "the device is already gone" (`glidefs_nbd_disconnect_failures_total`).
pub static DISCONNECT_FAILURES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Block-queue tuning writes (`wbt_lat_usec`, `scheduler`) the kernel refused (`glidefs_nbd_queue_param_failures_total`): the device works, slower.
pub static QUEUE_PARAM_FAILURES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Writes one parameter of the kernel's tuning set (`glidefs_kernels::nbd_queue::queue_tuning`; the [`QueueParam`] is built only there, so only a
/// parameter the kernel named is written) under `queue` (`/sys/block/<dev>/queue`).
fn write_queue_param(param: &QueueParam, queue: &Path) -> std::io::Result<()> {
    let (file, value) = param_file(param);
    std::fs::write(queue.join(file), value)
}

/// Tune the kernel block queue under `queue`: every parameter of the kernel's tuning set, `write` performing each; a refused write is counted in
/// `failures` and logged, never silent.
fn tune_queue(queue: &Path, failures: &std::sync::atomic::AtomicU64, write: impl Fn(&QueueParam, &Path) -> std::io::Result<()>) {
    for param in queue_tuning() {
        if let Err(e) = write(&param, queue) {
            if !cfg!(feature = "mut_nbd_queue_param_failure_silent") {
                failures.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            warn!(path = %queue.join(param_file(&param).0).display(), error = %e, "failed to set block queue param");
        }
    }
}

/// Removes the persisted device map: the kernel's `map_removal` go-ahead ([`MapRemoval`], a listed performer type) is the parameter.
fn remove_map(path: &Path, _go: MapRemoval) -> std::io::Result<()> {
    std::fs::remove_file(path)
}

/// A netlink disconnect error that means there is nothing left to disconnect: no such index (`ENOENT`, `ENODEV`) or no device at it
/// (the kernel answers `EINVAL` for an index it does not hold).
fn disconnect_means_gone(e: &std::io::Error) -> bool {
    matches!(e.raw_os_error(), Some(libc::ENOENT | libc::ENODEV | libc::EINVAL))
}

/// Persisted device mapping filename.
const DEVICE_MAP_FILE: &str = "nbd_devices.json";

/// Manages kernel NBD devices created via netlink.
///
/// Each export gets its own `/dev/nbdN` device. The device is backed by an
/// internal Unix socketpair: one end goes to the kernel, the other runs
/// the standard NBD session handler.
///
/// On hot reload, the manager detects existing devices via a persisted mapping
/// and uses `NBD_CMD_RECONFIGURE` to swap socket fds without removing the
/// device. The kernel queues I/O during the restart window.
pub struct NbdDeviceManager {
    devices: HashMap<String, NbdDevice>,
    /// The kernel disconnect (`netlink::disconnect`; replaced by tests).
    disconnect: fn(i32) -> std::io::Result<()>,
    /// Where this manager counts a disconnect that failed. Production: the process-wide [`DISCONNECT_FAILURES`] (exported); tests give each manager
    /// its own, so parallel tests cannot move each other's count.
    failures: &'static std::sync::atomic::AtomicU64,
    dead_conn_timeout: u32,
    /// Directory for persisting device index mapping (enables hot reload).
    cache_dir: Option<PathBuf>,
    /// Names the map keeps with no device of this process (the previous run's, and those [`Self::keep`] holds); only [`Self::forget`] drops
    /// one. `None` until the previous run's file was read.
    kept: Option<HashMap<String, i32>>,
}

struct NbdDevice {
    dev_index: i32,
    dev_path: PathBuf,
    /// The session task; `None` once it has been stopped by a teardown whose disconnect failed (the record stays so a retry disconnects again).
    session_handle: Option<JoinHandle<Result<(), task::Panicked>>>,
    shutdown: CancellationToken,
}

impl Default for NbdDeviceManager {
    fn default() -> Self {
        Self::new()
    }
}

impl NbdDeviceManager {
    pub fn new() -> Self {
        Self {
            devices: HashMap::new(),
            disconnect: netlink::disconnect,
            failures: &DISCONNECT_FAILURES,
            dead_conn_timeout: DEFAULT_DEAD_CONN_TIMEOUT,
            cache_dir: None,
            kept: None,
        }
    }

    /// Set the cache directory for persisting device mappings.
    /// Required for hot reload support (NBD_CMD_RECONFIGURE).
    pub fn with_cache_dir(mut self, dir: PathBuf) -> Self {
        self.cache_dir = Some(dir);
        self
    }

    /// Set the dead connection timeout (seconds). Controls how long the kernel
    /// queues I/O when the socket is disconnected (e.g., during binary upgrade).
    /// Set to 0 to disable.
    pub fn with_dead_conn_timeout(mut self, timeout: u32) -> Self {
        self.dead_conn_timeout = timeout;
        self
    }

    /// Load ALL persisted device indices from a previous run.
    ///
    /// Returns `{export_name → dev_index}` regardless of whether devices are
    /// still alive in the kernel. Callers check liveness separately to decide
    /// between reconfigure (alive) and fresh connect with preferred index (dead).
    fn load_persisted_indices(&self) -> std::io::Result<HashMap<String, i32>> {
        let Some(ref cache_dir) = self.cache_dir else {
            return Ok(HashMap::new());
        };
        let path = cache_dir.join(DEVICE_MAP_FILE);
        // The ublk map's load (`device_map::load`): sweeps the stray temporary files of a crashed write, and sets a map that exists and cannot be read or
        // parsed aside as `.corrupt`, counted (`glidefs_ublk_device_map_quarantined_total`) and logged at error; the ids are re-derived. When it cannot be set
        // aside the error is returned: the next write would destroy the evidence.
        #[cfg(feature = "mut_nbd_corrupt_map_ignored")]
        {
            // origin/main: `let Ok(map) = serde_json::from_str(..) else { warn!("corrupt {DEVICE_MAP_FILE}, ignoring"); return HashMap::new(); }`
            crate::block::device_map::remove_stray_tmps(&path, &crate::block::device_map::STRAY_TMP_FAILURES);
            let Ok(data) = std::fs::read_to_string(&path) else { return Ok(HashMap::new()) };
            let Ok(map): Result<HashMap<String, i32>, _> = serde_json::from_str(&data) else {
                warn!("corrupt {DEVICE_MAP_FILE}, ignoring");
                return Ok(HashMap::new());
            };
            return Ok(map);
        }
        #[cfg(not(feature = "mut_nbd_corrupt_map_ignored"))]
        {
            let map = crate::block::device_map::load(&path)?;
            for (name, index) in &map {
                debug!(export = %name, index, "loaded persisted nbd device index");
            }
            Ok(map)
        }
    }

    /// Persist current device mapping to disk: the same atomic write as the ublk map (`device_map::write_file`: a temporary file, fsync,
    /// rename, directory fsync), so a restart reads the old file or the new one, never a torn one. A failed write is counted
    /// (`glidefs_ublk_device_map_write_failures_total` shares the counter) and returned: the caller owns the failure.
    async fn persist_devices(&mut self) -> std::io::Result<()> {
        use crate::block::device_map::{note_failure, write_file};
        let Some(ref cache_dir) = self.cache_dir else {
            return Ok(());
        };
        let mut ids = self.kept()?.clone();
        ids.extend(self.devices.iter().map(|(name, dev)| (name.clone(), dev.dev_index)));
        let ids: Vec<(String, i32)> = ids.into_iter().collect();
        let Some(ref cache_dir) = self.cache_dir else {
            return Ok(());
        };
        let path = cache_dir.join(DEVICE_MAP_FILE);
        // Off the async worker: a write and two fsyncs.
        let p = path.clone();
        let wrote = tokio::task::spawn_blocking(move || write_file(&p, &ids)).await.map_err(std::io::Error::other).and_then(|r| r);
        wrote.inspect_err(|e| note_failure(&path, e))
    }

    fn kept(&mut self) -> std::io::Result<&mut HashMap<String, i32>> {
        if self.kept.is_none() {
            self.kept = Some(self.load_persisted_indices()?);
        }
        Ok(self.kept.get_or_insert_default())
    }

    /// Whether this process has a device for `name`.
    pub(crate) fn has(&self, name: &str) -> bool {
        self.devices.contains_key(name)
    }

    /// Keep `name` in the map while the node owes it, with or without a device. `false`: the map does not name it.
    pub(crate) async fn keep(&mut self, name: &str) -> anyhow::Result<bool> {
        let id = self.devices.get(name).map(|d| d.dev_index);
        let kept = self.kept()?;
        if let Some(id) = id {
            kept.insert(name.to_string(), id);
        }
        let named = kept.contains_key(name);
        if named {
            self.persist_devices().await?;
        }
        Ok(named)
    }

    /// Drop `name` from the map.
    pub(crate) async fn forget(&mut self, name: &str) -> std::io::Result<()> {
        if self.kept()?.remove(name).is_some() {
            self.persist_devices().await?;
        }
        Ok(())
    }

    /// Register an NBD kernel device for an export. Returns `/dev/nbdN`.
    ///
    /// If a device from a previous process is still alive (hot reload),
    /// uses `NBD_CMD_RECONFIGURE` to swap socket fds. The device keeps the
    /// same `/dev/nbdN` path and queued I/O resumes immediately.
    ///
    /// Otherwise creates a new device via `NBD_CMD_CONNECT`.
    pub async fn add_device(
        &mut self,
        export_name: &str,
        router: Arc<ExportRouter>,
        size_bytes: u64,
    ) -> anyhow::Result<PathBuf> {
        if self.devices.contains_key(export_name) {
            anyhow::bail!(
                "nbd device for export '{}' already registered",
                export_name
            );
        }

        // Read before this device is published, so a later removal of it drops its name.
        self.kept()?;

        // Check for a persisted device index from a previous run.
        let persisted = self.load_persisted_indices()?;
        let preferred_index = persisted.get(export_name).copied();

        // Create a Unix socketpair. One end for the server (NBD session),
        // one end for the kernel (via netlink).
        let (server_stream, client_stream) = UnixStream::pair()?;

        // Spawn the server-side NBD session handler. Supervised: a
        // panic in the session must not propagate to the device-setup
        // path. The session's CancellationToken is fired by the
        // CancelOnDrop guard inside handle_client_stream's response
        // writer, so dependent tasks tear down cleanly even on panic.
        let shutdown = CancellationToken::new();
        let session_shutdown = shutdown.clone();
        let session_export = export_name.to_string();
        let session_handle = task::spawn_supervised("nbd-kernel-session", async move {
            if let Err(e) =
                handle_client_stream(server_stream, router, session_shutdown).await
            {
                // ConnectionReset / BrokenPipe are normal on disconnect.
                let is_normal = matches!(&e, crate::block::error::NBDError::Io(io_err)
                    if io_err.kind() == std::io::ErrorKind::ConnectionReset
                    || io_err.kind() == std::io::ErrorKind::BrokenPipe
                    || io_err.kind() == std::io::ErrorKind::UnexpectedEof);
                if !is_normal {
                    warn!(
                        export = %session_export,
                        error = %e,
                        "nbd kernel device session ended with error"
                    );
                }
            }
        });

        // Run the client-side NBD handshake on the other end.
        // This negotiates with the server session we just spawned.
        let handshake_result = client_handshake(&client_stream, export_name).await;
        if let Err(e) = handshake_result {
            // No disconnect reached the session: no drain to wait for (budget 0).
            stop_session(shutdown, session_handle, false).await;
            return Err(anyhow::anyhow!(
                "nbd client handshake failed for '{}': {}",
                export_name,
                e
            ));
        }

        // Convert to std stream now so into_raw_fd() can't fail after the
        // kernel takes ownership. If the netlink call fails below, std_stream
        // drops normally and closes the fd (correct — kernel rejected it).
        let std_stream = client_stream.into_std()?;
        // tokio sets sockets to non-blocking mode. The kernel NBD driver uses
        // kernel_recvmsg/kernel_sendmsg which return -EAGAIN on non-blocking
        // sockets when data isn't immediately available — treated as fatal EIO.
        // Set back to blocking so the kernel can wait for our replies.
        std_stream.set_nonblocking(false)?;
        let client_fd = std_stream.as_raw_fd();

        // Retry loop: kernel NBD device teardown is asynchronous — if we're
        // reclaiming a device that was just disconnected, the kernel may still
        // be releasing it (EBUSY). Retry a few times with a short delay.
        // The bound, and whether a failure is worth another try, are the kernel's (`attempts::Site::NbdConnect`).
        const RETRY_DELAY: std::time::Duration = std::time::Duration::from_millis(100);

        let mut dev_index = None;
        let mut failed = 0u32;
        loop {
            let result = if let Some(index) = preferred_index {
                if is_nbd_device_alive(index) {
                    // Try hot reload first: reconfigure existing device with
                    // new socket fd. If the device was just disconnected but
                    // the pid file hasn't been cleaned up yet, reconfigure
                    // fails with EINVAL ("not configured") — fall through to
                    // connect in that case.
                    info!(
                        export = %export_name,
                        index,
                        "reconfiguring existing nbd device (hot reload)"
                    );
                    let reconf = tokio::task::spawn_blocking(move || {
                        netlink::reconfigure(index, client_fd)
                    })
                    .await?;
                    match reconf {
                        Ok(()) => Ok(index),
                        Err(e) => {
                            warn!(
                                export = %export_name,
                                index,
                                error = %e,
                                "reconfigure failed, falling back to connect"
                            );
                            let size = size_bytes;
                            let dead_conn_timeout = self.dead_conn_timeout;
                            let server_flags = u64::from(TRANSMISSION_FLAGS);
                            tokio::task::spawn_blocking(move || {
                                netlink::connect(client_fd, size, 512, server_flags, dead_conn_timeout, Some(index))
                            })
                            .await?
                        }
                    }
                } else {
                    // Dead device from previous run — reclaim the same index so
                    // the box manager's /dev/nbdN reference stays valid.
                    debug!(
                        export = %export_name,
                        index,
                        "reclaiming dead nbd device index"
                    );
                    let size = size_bytes;
                    let dead_conn_timeout = self.dead_conn_timeout;
                    let server_flags = u64::from(TRANSMISSION_FLAGS);
                    tokio::task::spawn_blocking(move || {
                        netlink::connect(client_fd, size, 512, server_flags, dead_conn_timeout, Some(index))
                    })
                    .await?
                }
            } else {
                // First time for this export — auto-assign.
                let size = size_bytes;
                let dead_conn_timeout = self.dead_conn_timeout;
                let server_flags = u64::from(TRANSMISSION_FLAGS);
                tokio::task::spawn_blocking(move || {
                    netlink::connect(client_fd, size, 512, server_flags, dead_conn_timeout, None)
                })
                .await?
            };

            match result {
                Ok(index) => {
                    dev_index = Some(index);
                    break;
                }
                Err(e) => {
                    let is_transient = e.to_string().contains("os error 16")
                        || e.to_string().contains("Device or resource busy")
                        || e.to_string().contains("os error 22")
                        || e.to_string().contains("Invalid argument");
                    failed += 1;
                    if next_try(Site::NbdConnect, failed, is_transient) == Next::Again {
                        debug!(
                            export = %export_name,
                            attempt = failed,
                            error = %e,
                            "nbd device not ready, retrying after {:?}",
                            RETRY_DELAY
                        );
                        tokio::time::sleep(RETRY_DELAY).await;
                        continue;
                    }
                    return Err(e.into());
                }
            }
        }
        let dev_index = dev_index.expect("retry loop exited without result");

        // The kernel now owns the client_fd. Release ownership so Drop
        // doesn't close it.
        let _ = std_stream.into_raw_fd();

        let dev_path = PathBuf::from(format!("/dev/nbd{dev_index}"));

        // After a crash, a lazy-unmounted filesystem may still be tearing
        // down (aborting journal, writing superblock) on this device. Wait
        // for the previous mount to fully release before returning —
        // otherwise callers like e2fsck will see "device in use".
        wait_for_device_exclusive(&dev_path).await;

        // Flush the kernel's buffer cache for this block device. After a
        // crash-disconnect, ext4's error-handling path creates dirty pages
        // (superblock error flags, journal abort) AFTER the disconnect's
        // set_capacity(0) truncated the page cache. These orphaned dirty
        // pages survive reconnection because set_capacity(N) only truncates
        // pages beyond N. Without this flush, subsequent readers (e2fsck,
        // mount) hit the stale buffer cache instead of reading fresh data
        // through the new NBD session, causing cumulative corruption.
        flush_block_device_buffers(&dev_path);

        // Tune kernel block queue — same rationale as ublk: wbt's default 2ms
        // target is too aggressive for a userspace block device, and mq-deadline
        // adds overhead we don't need since we handle I/O ordering ourselves.
        if let Some(dev_name) = dev_path.file_name().and_then(|n| n.to_str()) {
            tune_queue(&Path::new("/sys/block").join(dev_name).join("queue"), &QUEUE_PARAM_FAILURES, write_queue_param);
        }

        info!(
            export = %export_name,
            path = %dev_path.display(),
            index = dev_index,
            reclaimed = preferred_index.is_some(),
            "nbd kernel device registered"
        );

        self.kept()?.remove(export_name);
        self.devices.insert(
            export_name.to_string(),
            NbdDevice {
                dev_index,
                dev_path: dev_path.clone(),
                session_handle: Some(session_handle),
                shutdown,
            },
        );
        // The map names every device a caller has been told exists: when it cannot be written the device is taken down again, so the
        // caller's error is true (a restart would not find the export).
        if let Err(e) = self.persist_devices().await {
            tracing::error!(export = %export_name, error = %e, "nbd device map not written: taking the device down again");
            return Err(self.roll_back_registration(export_name, e, netlink::disconnect).await);
        }

        Ok(dev_path)
    }

    /// Get the device path for an export, if registered.
    pub fn get_device_path(&self, export_name: &str) -> Option<&Path> {
        self.devices.get(export_name).map(|d| d.dev_path.as_path())
    }

    /// Disconnect a kernel device without updating the persisted map.
    ///
    /// Simulates a crash: the device dies but `nbd_devices.json` still has the
    /// old index. Used in tests to prove device path stability across restarts.
    ///
    /// Ordering note: cancel and abort the userspace session BEFORE the
    /// netlink disconnect. The kernel's NBD driver sends `NBD_CMD_DISC` to
    /// userspace as part of the disconnect handshake, and our session's
    /// response writer treats `NBD_CMD_DISC` as a *graceful* close — it
    /// runs `router.drain_export()` which flushes pending packs and the
    /// volume manifest to S3. A real crash has no opportunity to drain.
    /// If we let DISC reach a live session here, the drain races with our
    /// `session_handle.abort()`; on the lose side the manifest upload is
    /// cancelled mid-flight and recovery sees an empty manifest, returning
    /// zeros for evicted blocks (root cause of the flaky
    /// `fs_crash_recovery` "Bad magic number in super-block" e2fsck
    /// failures: 2026-05-26 investigation).
    #[cfg(feature = "test-utils")]
    #[allow(dead_code)]
    pub async fn crash_disconnect(&mut self, export_name: &str) -> anyhow::Result<()> {
        let Some(device) = self.devices.remove(export_name) else {
            return Ok(());
        };
        let index = device.dev_index;
        info!(export = %export_name, index, "crash_disconnect: killing kernel device (map preserved)");
        // Kill the userspace session first so any DISC the kernel emits
        // during the netlink disconnect lands on a dead socket.
        // No disconnect has reached the session yet: no drain to wait for (budget 0).
        stop_session_of(device.shutdown, device.session_handle, false).await;
        // A disconnect that fails for a reason other than "already gone" is an error to the caller: the device is still connected.
        match tokio::task::spawn_blocking(move || netlink::disconnect(index)).await? {
            Err(e) if !disconnect_means_gone(&e) => {
                return Err(anyhow::anyhow!("crash_disconnect of '{export_name}': netlink disconnect of index {index} failed: {e}"));
            }
            Err(e) => info!(export = %export_name, index, error = %e, "crash_disconnect: nbd device already gone"),
            Ok(()) => {}
        }
        // Intentionally NOT calling persist_devices() — the map still has the old index.
        Ok(())
    }

    /// The map could not be written for a device just registered: take the device down again (no second map write: the file on disk never
    /// named it) and say what happened. A disconnect that failed for a reason other than "already gone" is counted and named in the error:
    /// the kernel device may still be connected.
    async fn roll_back_registration(&mut self, export_name: &str, write: std::io::Error, disconnect: fn(i32) -> std::io::Result<()>) -> anyhow::Error {
        match self.take_down(export_name, disconnect).await {
            Ok(()) => anyhow::anyhow!("nbd device map not written: {write}"),
            Err(down) => anyhow::anyhow!("nbd device map not written ({write}) and the rollback failed: {down}"),
        }
    }

    /// Disconnect the kernel device and join its session; the map is not touched. `Ok` when the device is gone (a disconnect that finds it
    /// already gone, [`disconnect_means_gone`], counts as done); any other failure is counted ([`DISCONNECT_FAILURES`]) and returned, after the
    /// session has been stopped.
    async fn take_down(&mut self, export_name: &str, disconnect: fn(i32) -> std::io::Result<()>) -> anyhow::Result<()> {
        let Some(device) = self.devices.remove(export_name) else {
            return Ok(());
        };

        info!(export = %export_name, index = device.dev_index, "removing nbd kernel device");

        // Disconnect via netlink (blocking).
        let index = device.dev_index;
        let (disconnected, failure) = match tokio::task::spawn_blocking(move || disconnect(index)).await? {
            Ok(()) => (true, None),
            Err(e) if disconnect_means_gone(&e) => {
                info!(export = %export_name, index, error = %e, "nbd device already gone");
                (false, None)
            }
            Err(e) => {
                self.failures.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                tracing::error!(export = %export_name, index, error = %e, "nbd netlink disconnect failed: the kernel device may still be connected");
                (false, Some(e))
            }
        };

        // Let the session finish the drain the disconnect started, then join it.
        stop_session_of(device.shutdown.clone(), device.session_handle, disconnected).await;
        match failure {
            None => Ok(()),
            Some(e) => {
                // The kernel device may still be connected: the record stays, its session ended, so the retry disconnects again instead of
                // finding nothing registered and reporting the device gone (`mut_nbd_forgets_failed_disconnect`).
                if !cfg!(feature = "mut_nbd_forgets_failed_disconnect") {
                    self.devices.insert(export_name.to_string(), NbdDevice { dev_index: index, dev_path: device.dev_path, session_handle: None, shutdown: device.shutdown });
                }
                Err(anyhow::anyhow!("nbd disconnect of index {index} failed: {e}"))
            }
        }
    }

    /// Remove an NBD device for an export.
    ///
    /// Disconnects via netlink, then cancels the session handler, then rewrites the map.
    /// Idempotent: returns `Ok(())` if no device is registered. A failed disconnect and a failed map write are both returned (counted).
    pub async fn remove_device(&mut self, export_name: &str) -> anyhow::Result<()> {
        let down = self.take_down(export_name, netlink::disconnect).await;
        // A stale map entry is skipped at the next start only for an export with no definition; a still-defined export is re-attached
        // there, so the write is attempted whatever the disconnect said, and its failure is the caller's to see too.
        let wrote = self.persist_devices().await.map_err(|e| anyhow::anyhow!("nbd device map not written after removing '{export_name}': {e}"));
        down.and(wrote)
    }

    /// Shutdown all NBD devices (full shutdown — disconnects kernel devices).
    ///
    /// Removes the persisted device mapping. A hot reload never calls this: it lets the process exit so the next one reclaims the devices through the map.
    ///
    /// Every device is tried; a disconnect that fails for a reason other than "already gone" ([`disconnect_means_gone`]) is counted
    /// ([`DISCONNECT_FAILURES`]) and named in the error, after its session is stopped.
    pub async fn shutdown(self) -> anyhow::Result<()> {
        let disconnect = self.disconnect;
        let mut failed: Vec<String> = Vec::new();

        // Devices whose disconnect is not confirmed (failed for a reason other than "already gone", or the task did not finish): the map is the only
        // record a restart can reclaim them by, so it stays while any is counted (`map_removal`).
        let mut unconfirmed: u64 = 0;

        for (name, device) in self.devices {
            info!(export = %name, index = device.dev_index, "shutting down nbd kernel device");

            let index = device.dev_index;
            let disconnected = match tokio::task::spawn_blocking(move || disconnect(index)).await {
                Err(e) => {
                    unconfirmed += 1;
                    failed.push(format!("{name}: task join failed: {e}"));
                    continue;
                }
                Ok(Err(e)) if disconnect_means_gone(&e) => false,
                Ok(Err(e)) => {
                    unconfirmed += 1;
                    self.failures.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    tracing::error!(export = %name, index, error = %e, "nbd netlink disconnect failed during shutdown: the kernel device may still be connected");
                    failed.push(format!("{name}: disconnect of index {index} failed: {e}"));
                    false
                }
                Ok(Ok(())) => true,
            };

            stop_session_of(device.shutdown, device.session_handle, disconnected).await;
        }

        // Remove the persisted mapping once every device is down. A map that cannot be removed is a failure of the shutdown (named in its error): a
        // restart would read a map of devices this process disconnected. `NotFound` is done.
        // The removal is licensed by a `stat` of the map taken here (`map_removal`), never by the fact that a cache directory is configured.
        if let Some(cache_dir) = &self.cache_dir {
            let map = cache_dir.join(DEVICE_MAP_FILE);
            if let Some(go) = map_removal(crate::block::local_seen(&map), unconfirmed) {
                let removed = remove_map(&map, go);
                let not_found = matches!(&removed, Err(e) if e.kind() == std::io::ErrorKind::NotFound);
                if let (Some(_failed), Err(e)) = (removal_verdict(removed.is_ok(), not_found), &removed) {
                    failed.push(format!("device map {}: {e}", map.display()));
                }
            }
        }

        if !failed.is_empty() {
            anyhow::bail!(
                "nbd shutdown incomplete — {} device(s) failed: {}",
                failed.len(),
                failed.join(", ")
            );
        }

        Ok(())
    }
}

/// How long the drain a kernel disconnect starts (the export's final flush and manifest upload) may take.
const DISCONNECT_DRAIN_BUDGET_MS: u64 = 60_000;

/// [`stop_session`] for a record whose session may already have been stopped (`None`).
async fn stop_session_of(shutdown: CancellationToken, session: Option<JoinHandle<Result<(), task::Panicked>>>, disconnected: bool) {
    if let Some(session) = session {
        stop_session(shutdown, session, disconnected).await;
    }
}

/// End a device's session after the kernel disconnect: a disconnect that reached it makes the session
/// drain the export (`Response::Disconnect`), so it is joined, and aborted only once it has outlived the
/// drain budget (`completion_kernel::session_stop`). Aborting at once would cancel that drain.
async fn stop_session(
    shutdown: CancellationToken,
    mut session: JoinHandle<Result<(), task::Panicked>>,
    disconnected: bool,
) {
    use glidefs_kernels::completion_kernel::{Stop, session_stop};
    let budget_ms = if disconnected { DISCONNECT_DRAIN_BUDGET_MS } else { 0 };
    let started = std::time::Instant::now();
    loop {
        let waited_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        match session_stop(session.is_finished(), waited_ms, budget_ms) {
            Stop::Joined => break,
            Stop::Again => tokio::time::sleep(std::time::Duration::from_millis(10)).await,
            Stop::Abort => {
                warn!(waited_ms, "nbd session outlived its disconnect drain budget; aborting it");
                shutdown.cancel();
                session.abort();
                break;
            }
        }
    }
    let _ = (&mut session).await;
}

/// Check if an NBD device at the given index is still alive in the kernel.
/// Looks for `/sys/block/nbdN/pid` which exists when a device is connected.
fn is_nbd_device_alive(index: i32) -> bool {
    let pid_path = format!("/sys/block/nbd{index}/pid");
    std::path::Path::new(&pid_path).exists()
}

/// Wait until no filesystem or other subsystem holds the block device exclusively.
///
/// After a crash, the kernel may still be tearing down a lazy-unmounted
/// filesystem (aborting journal, writing superblock) on this block device.
/// Tools like `e2fsck` and `mount` open the device with `O_EXCL` and fail
/// with "device in use" if the old teardown hasn't finished.
///
/// Lazy unmount (`umount -l`) removes the mountpoint from the namespace
/// immediately but the filesystem keeps an exclusive claim on the block
/// device until teardown completes. `/proc/mounts` won't show it, so we
/// probe with `O_EXCL` directly — the same check callers will perform.
async fn wait_for_device_exclusive(dev_path: &Path) {
    use std::os::unix::fs::OpenOptionsExt;

    const MAX_WAIT: std::time::Duration = std::time::Duration::from_secs(5);
    const POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(50);

    let start = std::time::Instant::now();
    loop {
        // O_EXCL on a block device claims exclusive access via the kernel's
        // bd_claim path. If another subsystem (ext4 teardown) still holds
        // it, open fails with EBUSY.
        match std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_EXCL)
            .open(dev_path)
        {
            Ok(_) => return, // got exclusive access — device is free
            Err(e) if e.raw_os_error() == Some(libc::EBUSY) => {}
            Err(_) => return, // unexpected error — skip wait
        }
        if start.elapsed() >= MAX_WAIT {
            warn!(
                dev = %dev_path.display(),
                "timed out waiting for previous filesystem teardown to finish"
            );
            return;
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

/// Flush the kernel's buffer cache for a block device.
///
/// Uses the `BLKFLSBUF` ioctl to discard all cached pages, forcing
/// subsequent reads to go through the block device (and thus through
/// the NBD session handler) instead of serving stale data.
fn flush_block_device_buffers(dev_path: &Path) {
    use std::os::unix::io::AsRawFd;

    // BLKFLSBUF = 0x1261
    const BLKFLSBUF: libc::c_ulong = 0x1261;

    let Ok(file) = std::fs::OpenOptions::new().read(true).open(dev_path) else {
        warn!(dev = %dev_path.display(), "could not open device to flush buffer cache");
        return;
    };
    // SAFETY: BLKFLSBUF takes no argument (third param ignored).
    let ret = unsafe { libc::ioctl(file.as_raw_fd(), BLKFLSBUF) };
    if ret != 0 {
        let err = std::io::Error::last_os_error();
        warn!(dev = %dev_path.display(), error = %err, "BLKFLSBUF ioctl failed");
    }
}

/// Client-side NBD handshake over a connected stream.
///
/// Performs the minimum handshake to get into transmission mode:
/// 1. Read server handshake (magic + flags)
/// 2. Send client flags (FIXED_NEWSTYLE | NO_ZEROES)
/// 3. Send NBD_OPT_GO with export name
/// 4. Read option replies until ACK
async fn client_handshake(
    stream: &UnixStream,
    export_name: &str,
) -> anyhow::Result<()> {
    // 1. Read server handshake: magic(8) + ihaveopt(8) + flags(2) = 18 bytes
    let mut handshake_buf = [0u8; 18];
    stream.readable().await?;
    // Use a loop since readable() may return before all data is available
    let mut offset = 0;
    while offset < 18 {
        stream.readable().await?;
        match stream.try_read(&mut handshake_buf[offset..]) {
            Ok(0) => return Err(anyhow::anyhow!("server closed during handshake")),
            Ok(n) => offset += n,
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
            Err(e) => return Err(e.into()),
        }
    }

    // Verify magic
    let magic = u64::from_be_bytes(handshake_buf[0..8].try_into().unwrap());
    let ihaveopt = u64::from_be_bytes(handshake_buf[8..16].try_into().unwrap());
    if magic != crate::block::protocol::NBD_MAGIC {
        return Err(anyhow::anyhow!("bad server magic: {magic:#x}"));
    }
    if ihaveopt != crate::block::protocol::NBD_IHAVEOPT {
        return Err(anyhow::anyhow!("bad ihaveopt: {ihaveopt:#x}"));
    }

    // 2. Send client flags
    let client_flags: u32 = crate::block::protocol::NBD_FLAG_C_FIXED_NEWSTYLE
        | crate::block::protocol::NBD_FLAG_C_NO_ZEROES;
    stream.writable().await?;
    loop {
        match stream.try_write(&client_flags.to_be_bytes()) {
            Ok(_) => break,
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                stream.writable().await?;
            }
            Err(e) => return Err(e.into()),
        }
    }

    // 3. Send NBD_OPT_GO with export name
    let name_bytes = export_name.as_bytes();
    // Option header: ihaveopt(8) + option(4) + length(4)
    // Option data: name_len(4) + name + info_requests_count(2)
    let data_len = 4 + name_bytes.len() + 2;
    let mut opt_msg = Vec::with_capacity(16 + data_len);
    opt_msg.extend_from_slice(&crate::block::protocol::NBD_IHAVEOPT.to_be_bytes());
    opt_msg.extend_from_slice(&crate::block::protocol::NBD_OPT_GO.to_be_bytes());
    opt_msg.extend_from_slice(&(data_len as u32).to_be_bytes());
    opt_msg.extend_from_slice(&(name_bytes.len() as u32).to_be_bytes());
    opt_msg.extend_from_slice(name_bytes);
    opt_msg.extend_from_slice(&0u16.to_be_bytes()); // 0 info requests

    stream.writable().await?;
    let mut written = 0;
    while written < opt_msg.len() {
        match stream.try_write(&opt_msg[written..]) {
            Ok(n) => written += n,
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                stream.writable().await?;
            }
            Err(e) => return Err(e.into()),
        }
    }

    // 4. Read option replies until ACK.
    // Reply header: magic(8) + option(4) + reply_type(4) + length(4) = 20 bytes
    loop {
        let mut reply_buf = [0u8; 20];
        let mut offset = 0;
        while offset < 20 {
            stream.readable().await?;
            match stream.try_read(&mut reply_buf[offset..]) {
                Ok(0) => return Err(anyhow::anyhow!("server closed during option reply")),
                Ok(n) => offset += n,
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
                Err(e) => return Err(e.into()),
            }
        }

        let reply_type = u32::from_be_bytes(reply_buf[12..16].try_into().unwrap());
        let reply_len = u32::from_be_bytes(reply_buf[16..20].try_into().unwrap());

        // Drain reply data
        if reply_len > 0 {
            let mut drain = vec![0u8; reply_len as usize];
            let mut offset = 0;
            while offset < drain.len() {
                stream.readable().await?;
                match stream.try_read(&mut drain[offset..]) {
                    Ok(0) => {
                        return Err(anyhow::anyhow!("server closed during reply data"))
                    }
                    Ok(n) => offset += n,
                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
                    Err(e) => return Err(e.into()),
                }
            }
        }

        // Check for errors
        if reply_type >= 0x80000000 {
            return Err(anyhow::anyhow!(
                "server rejected export '{}': reply type {reply_type:#x}",
                export_name
            ));
        }

        // ACK = handshake complete, we're in transmission mode
        if reply_type == crate::block::protocol::NBD_REP_ACK {
            return Ok(());
        }

        // NBD_REP_INFO = informational, keep reading
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::block::device_map::WRITE_FAILURES;
    use std::sync::atomic::Ordering;

    /// A manager with a counter of its own (parallel tests share no count).
    fn manager() -> NbdDeviceManager {
        let mut mgr = NbdDeviceManager::new();
        mgr.failures = Box::leak(Box::new(std::sync::atomic::AtomicU64::new(0)));
        mgr
    }

    /// A registered device with no kernel behind it: a session that has ended.
    fn fake(index: i32) -> NbdDevice {
        NbdDevice { dev_index: index, dev_path: PathBuf::from(format!("/dev/nbd{index}")), session_handle: Some(tokio::spawn(async { Ok(()) })), shutdown: CancellationToken::new() }
    }

    fn eio(_: i32) -> std::io::Result<()> {
        Err(std::io::Error::from_raw_os_error(libc::EIO))
    }
    fn gone(_: i32) -> std::io::Result<()> {
        Err(std::io::Error::from_raw_os_error(libc::ENODEV))
    }
    fn ok(_: i32) -> std::io::Result<()> {
        Ok(())
    }

    /// A name the previous run's map held stays in every later write until it is detached or purged, device or none: a restart still finds an
    /// export the node owes and could not open.
    #[tokio::test]
    async fn the_map_keeps_a_name_with_no_device_until_it_is_forgotten() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(DEVICE_MAP_FILE);
        std::fs::write(&path, r#"{"owed":3}"#).unwrap();
        let mut mgr = manager().with_cache_dir(dir.path().to_path_buf());
        assert!(mgr.keep("owed").await.unwrap());
        assert!(!mgr.keep("never-had-one").await.unwrap());
        mgr.devices.insert("other".into(), fake(1));
        mgr.persist_devices().await.unwrap();
        assert_eq!(crate::block::device_map::load(&path).unwrap().get("owed"), Some(&3));
        mgr.forget("owed").await.unwrap();
        assert_eq!(crate::block::device_map::load(&path).unwrap().into_keys().collect::<Vec<_>>(), ["other"]);
    }

    /// The nbd map is written by the atomic writer: the file holds every device, no temporary file is left, a stray one a crash left is swept
    /// at load, and a restart's loader reads the entries back.
    #[tokio::test]
    async fn the_nbd_map_round_trips_its_entries_and_leaves_no_temporary_file() {
        let dir = tempfile::tempdir().unwrap();
        let mut mgr = manager().with_cache_dir(dir.path().to_path_buf());
        mgr.devices.insert("a".into(), fake(3));
        mgr.devices.insert("b".into(), fake(7));
        mgr.persist_devices().await.unwrap();
        // A pid above the kernel's maximum (4194304): no process has it, so its file is a crash's leftover (pid 1 is alive, its file is kept).
        std::fs::write(dir.path().join(format!("{DEVICE_MAP_FILE}.4194305.0.tmp")), b"{\"torn").unwrap();
        let loaded = mgr.load_persisted_indices().unwrap();
        assert_eq!(loaded, HashMap::from([("a".to_string(), 3), ("b".to_string(), 7)]));
        let names: Vec<_> = std::fs::read_dir(dir.path()).unwrap().map(|e| e.unwrap().file_name().to_string_lossy().into_owned()).collect();
        assert_eq!(names, vec![DEVICE_MAP_FILE.to_string()], "the rename left only the map and the stray temporary file was swept");
    }

    /// A map that cannot be written is an error and a count, never `Ok` (it used to be a `warn!` and the device was reported registered).
    #[tokio::test]
    async fn an_nbd_map_that_cannot_be_written_is_an_error_and_counted() {
        let dir = tempfile::tempdir().unwrap();
        let mut mgr = manager().with_cache_dir(dir.path().join("no-such-dir"));
        let before = WRITE_FAILURES.load(Ordering::Relaxed);
        assert!(mgr.persist_devices().await.is_err());
        assert!(WRITE_FAILURES.load(Ordering::Relaxed) > before);
    }

    /// The registration rollback: the map write failed, the device is removed, the error says so, and the failure is counted.
    #[tokio::test]
    async fn a_failed_map_write_rolls_the_registration_back() {
        let dir = tempfile::tempdir().unwrap();
        let mut mgr = manager().with_cache_dir(dir.path().join("no-such-dir"));
        mgr.devices.insert("a".into(), fake(3));
        let before = WRITE_FAILURES.load(Ordering::Relaxed);
        let e = mgr.persist_devices().await.unwrap_err();
        assert!(WRITE_FAILURES.load(Ordering::Relaxed) > before, "the failed write is counted");
        let err = mgr.roll_back_registration("a", e, ok).await;
        assert!(mgr.devices.is_empty(), "the device is gone");
        let msg = err.to_string();
        assert!(msg.contains("map not written") && !msg.contains("rollback failed"), "{msg}");
    }

    /// A disconnect that fails for a reason other than "already gone" is counted and named in the rollback's error; "already gone" is done.
    #[tokio::test]
    async fn a_rollback_whose_disconnect_fails_says_so_and_a_gone_device_is_done() {
        let mut mgr = manager();
        mgr.devices.insert("a".into(), fake(3));
        let before = mgr.failures.load(Ordering::Relaxed);
        let err = mgr.roll_back_registration("a", std::io::Error::other("disk full"), eio).await;
        assert!(mgr.devices.contains_key("a"), "the kernel device may still be connected: the record stays (session ended) for the retry");
        assert!(mgr.devices["a"].session_handle.is_none());
        let msg = err.to_string();
        assert!(msg.contains("rollback failed") && msg.contains("disconnect of index 3"), "{msg}");
        assert_eq!(mgr.failures.load(Ordering::Relaxed), before + 1);

        mgr.devices.insert("b".into(), fake(4));
        let err = mgr.roll_back_registration("b", std::io::Error::other("disk full"), gone).await;
        assert!(!err.to_string().contains("rollback failed"), "{err}");
        assert_eq!(mgr.failures.load(Ordering::Relaxed), before + 1, "an already-gone device is not a failure");
    }

    /// `mut_nbd_forgets_failed_disconnect`: a take-down whose disconnect fails keeps the device findable, so the retry disconnects again and the
    /// device is reported gone only after a disconnect that worked (the router lets the export leave on that second answer, not on "nothing registered").
    #[tokio::test]
    async fn a_failed_nbd_disconnect_is_retried_and_the_device_is_gone_only_after_it_worked() {
        let mut mgr = manager();
        mgr.devices.insert("a".into(), fake(3));
        mgr.take_down("a", eio).await.expect_err("the disconnect failed");
        assert!(mgr.devices.contains_key("a"), "the record stays");
        mgr.take_down("a", eio).await.expect_err("a retry that fails again still fails: the device is not reported gone");
        assert!(mgr.devices.contains_key("a"));
        mgr.take_down("a", ok).await.expect("the retry's disconnect worked");
        assert!(mgr.devices.is_empty(), "the device is gone after the second call that worked");
        mgr.take_down("a", eio).await.expect("nothing registered: idempotent");
    }

    /// `mut_nbd_queue_param_failure_silent`: a refused queue-tuning write is counted.
    #[test]
    fn a_refused_queue_param_write_is_counted() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("wbt_lat_usec")).unwrap(); // a write to a directory fails
        let failures = std::sync::atomic::AtomicU64::new(0); // this test's own counter: no parallel test can move it
        tune_queue(dir.path(), &failures, write_queue_param);
        assert_eq!(failures.load(Ordering::Relaxed), 1);
        assert_eq!(std::fs::read_to_string(dir.path().join("scheduler")).unwrap(), "none", "the other param is still set");
    }

    /// `mut_nbd_tuning_set_drops_scheduler`: the device is tuned with the throttle off (`wbt_lat_usec` 0) and no scheduler (`none`).
    #[test]
    fn an_nbd_device_is_tuned_with_the_throttle_off_and_no_scheduler() {
        let dir = tempfile::tempdir().unwrap();
        tune_queue(dir.path(), &std::sync::atomic::AtomicU64::new(0), write_queue_param);
        assert_eq!(std::fs::read_to_string(dir.path().join("wbt_lat_usec")).unwrap(), "0");
        assert_eq!(std::fs::read_to_string(dir.path().join("scheduler")).unwrap(), "none");
    }

    /// `mut_nbd_corrupt_map_ignored`: a map that exists and does not parse is set aside as `.corrupt` (the evidence survives the next write), not ignored
    /// with a warning; the ids are re-derived (an empty map). One that cannot be set aside fails the load.
    #[test]
    fn a_corrupt_nbd_map_is_set_aside_not_ignored() {
        let dir = tempfile::tempdir().unwrap();
        let mgr = manager().with_cache_dir(dir.path().to_path_buf());
        std::fs::write(dir.path().join(DEVICE_MAP_FILE), "torn{").unwrap();
        assert!(mgr.load_persisted_indices().unwrap().is_empty(), "the ids are re-derived");
        assert!(!dir.path().join(DEVICE_MAP_FILE).exists(), "the unusable map is gone from its name");
        assert_eq!(std::fs::read_to_string(dir.path().join(format!("{DEVICE_MAP_FILE}.corrupt"))).unwrap(), "torn{", "and kept as evidence");
        // It cannot be set aside: the load fails and the map stays.
        std::fs::write(dir.path().join(DEVICE_MAP_FILE), "torn2{").unwrap();
        // A non-empty directory at the `.corrupt` name: the rename over it fails.
        std::fs::remove_file(dir.path().join(format!("{DEVICE_MAP_FILE}.corrupt"))).unwrap();
        std::fs::create_dir(dir.path().join(format!("{DEVICE_MAP_FILE}.corrupt"))).unwrap();
        std::fs::write(dir.path().join(format!("{DEVICE_MAP_FILE}.corrupt/x")), "y").unwrap();
        assert!(mgr.load_persisted_indices().is_err());
        assert_eq!(std::fs::read_to_string(dir.path().join(DEVICE_MAP_FILE)).unwrap(), "torn2{");
    }

    /// `mut_nbd_shutdown_forgives_map_removal`: a device map that cannot be removed fails the shutdown, named in the error.
    #[tokio::test]
    async fn an_nbd_shutdown_whose_device_map_cannot_be_removed_fails() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join(DEVICE_MAP_FILE)).unwrap(); // remove_file on a directory fails
        let err = manager().with_cache_dir(dir.path().to_path_buf()).shutdown().await.expect_err("the map could not be removed");
        assert!(err.to_string().contains("device map"), "{err}");
        let dir = tempfile::tempdir().unwrap();
        manager().with_cache_dir(dir.path().to_path_buf()).shutdown().await.expect("no map is done");
    }

    /// `mut_nbd_map_removed_with_devices_up`: a shutdown whose disconnect failed keeps the device map (it is the only record a restart reclaims the
    /// device by); one whose devices are all down removes it.
    #[tokio::test]
    async fn an_nbd_shutdown_keeps_the_map_of_a_device_that_may_be_up() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join(DEVICE_MAP_FILE), "{\"a\":3}").unwrap();
        let mut mgr = manager().with_cache_dir(dir.path().to_path_buf());
        mgr.devices.insert("a".into(), fake(3));
        mgr.disconnect = eio;
        mgr.shutdown().await.expect_err("a failed disconnect fails the shutdown");
        assert!(dir.path().join(DEVICE_MAP_FILE).exists(), "the map of a device that may still be connected stays");
        let mut mgr = manager().with_cache_dir(dir.path().to_path_buf());
        mgr.devices.insert("a".into(), fake(3));
        mgr.disconnect = ok;
        mgr.shutdown().await.expect("every device is down");
        assert!(!dir.path().join(DEVICE_MAP_FILE).exists(), "the map of confirmed-down devices is removed");
    }

    /// A shutdown whose disconnect fails for a reason other than "already gone" returns it, counted, and still stops every session.
    #[tokio::test]
    async fn an_nbd_shutdown_returns_a_failed_disconnect_and_counts_it() {
        let mut mgr = manager();
        mgr.devices.insert("a".into(), fake(3));
        let failures = mgr.failures;
        let before = failures.load(Ordering::Relaxed);
        let err = { mgr.disconnect = eio; mgr.shutdown().await }.expect_err("a failed disconnect fails the shutdown");
        assert!(err.to_string().contains("disconnect of index 3"), "{err}");
        assert_eq!(failures.load(Ordering::Relaxed), before + 1);
        let mut mgr = manager();
        mgr.devices.insert("b".into(), fake(4));
        { mgr.disconnect = gone; mgr.shutdown().await }.expect("an already-gone device is done");
        let mut mgr = manager();
        mgr.devices.insert("c".into(), fake(5));
        { mgr.disconnect = ok; mgr.shutdown().await }.expect("a clean shutdown is Ok");
    }
}
