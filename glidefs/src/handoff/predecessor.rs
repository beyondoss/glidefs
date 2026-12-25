#![allow(clippy::cast_possible_wrap, clippy::cast_sign_loss, clippy::cast_possible_truncation)]
//! Predecessor-side state machine for graceful daemon handoff.
//!
//! The predecessor is the *currently serving* daemon. When a handoff is
//! triggered (SIGHUP or `glidefs handoff` CLI), it:
//!
//! 1. Starts the successor with `--handoff-from <socket>`.
//! 2. Listens on the handoff socket for the successor's HELLO.
//! 3. Responds with HELLO_ACK carrying its export snapshot.
//! 4. Waits for READY (successor finished WARMING).
//! 5. Calls `freeze_all()` on its router (gates new writes, fsyncs WALs).
//! 6. Sends CUTOVER, runs strategy.predecessor_cutover (CRH: drops UblkServer).
//! 7. Sends PREDS_DEAD.
//! 8. Waits for ALIVE (successor finished takeover), then sends COMMIT: the successor serves nothing before it, so the predecessor may
//!    revive until COMMIT is delivered and never after.
//! 9. Drops everything and exits.
//!
//! **Revival invariant**: if the successor crashes between PREDS_DEAD and
//! ALIVE, the predecessor recovers its own QUIESCED devices via
//! `recover_quiesced_devices()` and resumes serving. The ExportRouter is
//! kept alive across the cutover specifically for this case.

use anyhow::{anyhow, Context, Result};
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;
use tokio::net::UnixDatagram;

use crate::handoff::protocol::{
    AbortReason, Capabilities, HandoffMessage, HandoffTimeouts, PROTOCOL_VERSION,
};
use crate::handoff::strategy::{self, CutoverStrategy, PredecessorCutoverCtx};
use crate::spawn_gate::TokioGated;
use crate::handoff::fdpass;
use glidefs_kernels::handoff_phase::{abort_quiet, abort_verdict, finish_not_served, gate_after, revival_ended, Abort, Ended, Failed};

/// Outcome of a handoff attempt from the predecessor's perspective.
#[derive(Debug)]
pub enum HandoffOutcome {
    /// Successor took over; predecessor is exiting.
    Succeeded { recovered_count: usize, duration: std::time::Duration },
    /// Dry run: the successor warmed and matched our export set. Nothing was
    /// cut over; still SERVING.
    DryRunPassed { duration: std::time::Duration },
    /// Predecessor aborted before any destructive action; still SERVING.
    Aborted { reason: String, duration: std::time::Duration },
    /// Successor crashed after CUTOVER; predecessor revived. Still SERVING.
    RevivedFromFailedHandoff { duration: std::time::Duration },
    /// The successor may still own WAL slots, or the devices could not be revived.
    /// The daemon exits non-zero with export changes fenced (see `ARCHITECTURE.md`).
    NotServed { reason: String, duration: std::time::Duration },
}

/// How long the predecessor waits for in-flight export creates and removes
/// before declining to start. They take seconds (S3 manifest fetch, device
/// registration); a minute of nothing finishing means something is stuck, and
/// a handoff behind it would hold every create for as long.
const EXPORT_SET_FENCE_WAIT: std::time::Duration = std::time::Duration::from_secs(30);

/// Run the predecessor state machine.
///
/// `router` is shared with the rest of the daemon (NBD/HTTP/API listeners).
/// `config_path` is forwarded to the spawned successor via `--config` so
/// it can re-read the same configuration during WARMING. The handoff
/// socket is bound here and removed on exit.
#[tracing::instrument(
    name = "handoff.predecessor",
    skip_all,
    fields(
        socket = %socket_path.display(),
        binary = %successor_binary.display(),
        config = %config_path.display(),
    ),
)]
pub async fn run_predecessor(
    coord: Arc<crate::handoff::HandoffCoordinator>,
    socket_path: &Path,
    successor_binary: &Path,
    config_path: &Path,
    timeouts: HandoffTimeouts,
    dry_run: bool,
) -> Result<HandoffOutcome> {
    let started = Instant::now();
    let _ = std::fs::remove_file(socket_path); // tolerate stale

    // Bind SEQPACKET listener. Tokio doesn't expose SEQPACKET directly
    // for UnixDatagram — we use the raw socket(2) and adopt it.
    let listener = bind_seqpacket(socket_path)
        .context("failed to bind handoff socket")?;

    tracing::info!(socket = %socket_path.display(), "handoff: socket bound, spawning successor");

    // During process startup, the successor opens no export WAL. The
    // predecessor can still checkpoint, resize and purge until HELLO.
    let result = run_with_successor(&coord, &listener, socket_path, successor_binary, config_path, timeouts, dry_run, started).await;
    let _ = std::fs::remove_file(socket_path);
    result
}

/// Spawn the successor, accept its connection and run the protocol. The successor is put down on every outcome except `Succeeded` (where it
/// keeps serving) and `NotServed` (where `abort_after_freeze` already tried to reap it): a successor that never connected, or that the
/// predecessor aborted on, must not outlive the attempt holding ublk devices or WAL handles.
#[allow(clippy::too_many_arguments)]
async fn run_with_successor(
    coord: &Arc<crate::handoff::HandoffCoordinator>,
    listener: &UnixDatagram,
    socket_path: &Path,
    successor_binary: &Path,
    config_path: &Path,
    timeouts: HandoffTimeouts,
    dry_run: bool,
    started: Instant,
) -> Result<HandoffOutcome> {
    // Detect kernel features for strategy selection.
    let per_io_daemon = coord.is_per_io_daemon_supported();
    let strategy = strategy::select(per_io_daemon);
    let strategy_name = strategy.name();
    tracing::info!(strategy = strategy_name, "handoff: selected cutover strategy");

    // Spawn the successor.
    let mut successor = spawn_successor(successor_binary, socket_path, config_path, dry_run)?;
    tracing::info!(pid = successor.id().unwrap_or(0), dry_run, "handoff: successor spawned");

    // Accept the successor's connection. SEQPACKET is connection-
    // oriented like SOCK_STREAM — recv on the listener fd directly
    // returns ENOTCONN. Accept gives us the actual connected socket.
    let connected = match tokio::time::timeout(
        timeouts.warming + timeouts.ready_wait,
        accept_seqpacket(listener),
    )
    .await
    {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => {
            successor.reap().await;
            return Err(anyhow!("handoff: accept failed: {e}"));
        }
        Err(_) => {
            successor.reap().await;
            return Ok(HandoffOutcome::Aborted {
                reason: "timeout waiting for successor to connect".into(),
                duration: started.elapsed(),
            });
        }
    };

    serve_successor(coord, &connected, &*strategy, timeouts, &mut successor, started).await
}

/// The protocol with a successor that has connected, and what ends it.
async fn serve_successor(
    coord: &Arc<crate::handoff::HandoffCoordinator>,
    connected: &UnixDatagram,
    strategy: &dyn CutoverStrategy,
    timeouts: HandoffTimeouts,
    successor: &mut dyn Successor,
    started: Instant,
) -> Result<HandoffOutcome> {
    // A successor may still hold a WAL slot until it is reaped. In
    // particular, an abort must not admit a resize between these steps.
    let mut fence = None;
    let result = run_protocol(connected, coord.clone(), strategy, timeouts, started, successor, &mut fence).await;

    finish_attempt(coord, successor, result, fence, started).await
}

/// [`run_predecessor`] once the successor has connected: for a caller that starts the successor and makes the socket itself.
#[cfg(feature = "test-utils")]
pub async fn run_predecessor_on(
    coord: Arc<crate::handoff::HandoffCoordinator>,
    connected: &UnixDatagram,
    successor: &mut dyn Successor,
    timeouts: HandoffTimeouts,
) -> Result<HandoffOutcome> {
    let strategy = strategy::select(coord.is_per_io_daemon_supported());
    serve_successor(&coord, connected, &*strategy, timeouts, successor, Instant::now()).await
}

type ExportFence = (tokio::sync::OwnedRwLockWriteGuard<()>, Instant);

/// Release lifecycle requests only after the child has dropped its WAL
/// handles and the predecessor can flush again. An unreaped child can
/// still own a slot even when cutover was never sent.
async fn finish_attempt(
    coord: &crate::handoff::HandoffCoordinator,
    successor: &mut dyn Successor,
    mut result: Result<HandoffOutcome>,
    fence: Option<ExportFence>,
    started: Instant,
) -> Result<HandoffOutcome> {
    match &result {
        // The new server stays alive. NotServed already tried to reap.
        Ok(HandoffOutcome::Succeeded { .. } | HandoffOutcome::NotServed { .. }) => {}
        _ => {
            let reaped = successor.reap().await;
            if finish_not_served(reaped, fence.is_some()) {
                let reason = format!("could not reap successor after {result:?}, WAL slots may still be held");
                tracing::error!(%reason, "handoff: cannot safely resume export changes");
                result = Ok(HandoffOutcome::NotServed { reason, duration: started.elapsed() });
            }
        }
    }
    end_handoff(coord, &result).await;
    if let Some((guard, since)) = fence {
        let exiting = matches!(&result, Ok(HandoffOutcome::Succeeded { .. } | HandoffOutcome::NotServed { .. }));
        tracing::info!(fence_held_ms = since.elapsed().as_millis() as u64, exiting, "handoff: export-set fence");
        if exiting {
            // Queued mutations must never resume on the retiring daemon.
            std::mem::forget(guard);
        }
    }
    result
}

/// The handoff ended with `result`: reopen the caches (checkpoint truncation, flush PUTs) only where `handoff_phase::end_reopens` says: not
/// after `Succeeded` (the successor owns the WAL and the store token; this process only exits) and not after `NotServed` (the successor
/// may be replaying).
async fn end_handoff(coord: &crate::handoff::HandoffCoordinator, result: &Result<HandoffOutcome>) {
    let ended = match result {
        Ok(HandoffOutcome::Succeeded { .. }) => Ended::Succeeded,
        Ok(HandoffOutcome::NotServed { .. }) => Ended::NotServed,
        Ok(HandoffOutcome::RevivedFromFailedHandoff { .. }) => Ended::Revived,
        Ok(HandoffOutcome::Aborted { .. } | HandoffOutcome::DryRunPassed { .. }) | Err(_) => Ended::Aborted,
    };
    coord.reopen_caches(ended).await;
}

async fn run_protocol(
    sock: &UnixDatagram,
    coord: Arc<crate::handoff::HandoffCoordinator>,
    strategy: &dyn CutoverStrategy,
    timeouts: HandoffTimeouts,
    started: Instant,
    successor: &mut dyn Successor,
    fence: &mut Option<ExportFence>,
) -> Result<HandoffOutcome> {
    // Wait for HELLO from successor over the accepted connection.
    let msg = match tokio::time::timeout(
        timeouts.warming + timeouts.ready_wait,
        recv_one(sock),
    )
    .await
    {
        Ok(Ok(m)) => m,
        Ok(Err(e)) => return Err(anyhow!("handoff: failed to receive HELLO: {e}")),
        Err(_) => return Ok(HandoffOutcome::Aborted {
            reason: "timeout waiting for successor HELLO".into(),
            duration: started.elapsed(),
        }),
    };

    let HandoffMessage::Hello { protocol_version, capabilities, successor_pid, dry_run } = msg else {
        return Ok(HandoffOutcome::Aborted {
            reason: format!("expected HELLO, got {msg:?}"),
            duration: started.elapsed(),
        });
    };

    tracing::info!(
        successor_pid,
        protocol_version,
        ?capabilities,
        "handoff: received HELLO"
    );

    // Tell systemd we're starting a reload. Under Type=notify-reload
    // this is required; under Type=notify it's a hint that lets
    // `systemctl reload glidefs` know the operation is in flight.
    crate::sd_notify::notify_reloading();

    // Verify version + capabilities.
    if protocol_version != PROTOCOL_VERSION {
        let reason = AbortReason::VersionMismatch {
            ours: PROTOCOL_VERSION,
            theirs: protocol_version,
        };
        send_one(sock, &HandoffMessage::Abort(reason.clone())).await.ok();
        return Ok(HandoffOutcome::Aborted {
            reason: format!("{:?}", reason),
            duration: started.elapsed(),
        });
    }

    let negotiated = capabilities.intersect(Capabilities::current());
    let strategy_name = strategy.name();
    if !negotiated.crh && strategy_name == "crh" {
        send_one(sock, &HandoffMessage::Abort(AbortReason::NoCommonStrategy)).await.ok();
        return Ok(HandoffOutcome::Aborted {
            reason: "no common cutover strategy".into(),
            duration: started.elapsed(),
        });
    }

    // Export-set fence: from here until we exit or abort, no export is
    // created or removed, so this snapshot is the final export set and the
    // successor's HELLO_ACK reconcile makes it match. Taken before the
    // snapshot; waits for creates and removes already in flight.
    let fence_started = Instant::now();
    let Some(set_fence) = coord.router().fence_export_set(EXPORT_SET_FENCE_WAIT).await else {
        let reason = AbortReason::Other(format!(
            "an export create or remove did not finish within {}s; handoff not started",
            EXPORT_SET_FENCE_WAIT.as_secs()
        ));
        send_one(sock, &HandoffMessage::Abort(reason.clone())).await.ok();
        return Ok(HandoffOutcome::Aborted {
            reason: format!("{reason:?}"),
            duration: started.elapsed(),
        });
    };
    *fence = Some((set_fence, Instant::now()));
    // HELLO_ACK lists serving exports only, and a withheld one is not lost by that: the successor finds it on the disk and withholds or serves
    // it. One it would not find stays here, with the retry that is under way.
    let lost = match coord.router().withheld_no_successor_finds() {
        Ok(names) if names.is_empty() => None,
        Ok(names) => Some(format!("export recovery still pending on predecessor: {}", names.join(", "))),
        Err(e) => Some(format!("cannot tell which withheld exports a successor would find: {e}")),
    };
    if let Some(reason) = lost {
        send_one(sock, &HandoffMessage::Abort(AbortReason::Other(reason.clone()))).await?;
        return Ok(HandoffOutcome::Aborted { reason, duration: started.elapsed() });
    }
    // A successor takes over writers that never stopped and owes no restamp, so one owed here would be forgotten, with the rollback it should
    // refuse still accepted and no gauge saying so (`ExportRouter::await_restamps`). Refused: this process keeps serving and keeps trying.
    if coord.router().restamps_owed() != 0 {
        let reason = "a re-opened writer's restamp has not landed on predecessor (the metadata store is not taking head writes)";
        send_one(sock, &HandoffMessage::Abort(AbortReason::Other(reason.into()))).await?;
        return Ok(HandoffOutcome::Aborted { reason: reason.into(), duration: started.elapsed() });
    }
    let fence_ms = fence_started.elapsed().as_millis() as u64;
    let cut_started = Instant::now();
    coord.prepare_snapshot().await?;
    // Both waits are bounded (EXPORT_SET_FENCE_WAIT, CUT_WAIT); a slow handoff shows which one it spent.
    tracing::info!(target: "glidefs.timing", fence_ms, cut_ms = cut_started.elapsed().as_millis() as u64, "handoff: export set fenced and flushes cut");

    // Build snapshot of our exports.
    let exports = coord.snapshot().await;
    // The devices a revival must bring back: the exports whose ublk device this process holds now.
    let expected = coord.expected_devices(&exports);
    tracing::info!(count = exports.len(), "handoff: built export snapshot");

    let predecessor_pid = std::process::id() as i32;

    // Snapshot listener fds + dup so the originals stay live for our
    // running NBD/HTTP API tasks. The dup'd copies travel via
    // SCM_RIGHTS and are owned by the kernel until the successor
    // claims them via `recvmsg`.
    let listener_snapshot = coord.router().listener_registry.snapshot();
    let mut dup_fds: Vec<std::os::fd::OwnedFd> = Vec::with_capacity(listener_snapshot.len());
    let mut listener_kinds = Vec::with_capacity(listener_snapshot.len());
    for (kind, fd) in &listener_snapshot {
        use std::os::fd::FromRawFd;
        // SAFETY: fd is a valid open listener fd registered by an
        // active NBD/HTTP server task; dup3 with O_CLOEXEC keeps the
        // duplicate from leaking into any future fork+exec on our
        // side, while still being valid to send via SCM_RIGHTS.
        let dup = unsafe {
            let dup = libc::fcntl(*fd, libc::F_DUPFD_CLOEXEC, 0);
            if dup < 0 {
                tracing::warn!(
                    error = %std::io::Error::last_os_error(),
                    ?kind,
                    "handoff: dup of listener fd failed; skipping inherit for this listener"
                );
                continue;
            }
            std::os::fd::OwnedFd::from_raw_fd(dup)
        };
        dup_fds.push(dup);
        listener_kinds.push(kind.clone());
    }
    if !listener_kinds.is_empty() {
        tracing::info!(
            count = listener_kinds.len(),
            "handoff: shipping listener fds via SCM_RIGHTS"
        );
    }

    let ack = HandoffMessage::HelloAck {
        protocol_version: PROTOCOL_VERSION,
        capabilities: negotiated,
        strategy: strategy_name.to_string(),
        export_count: exports.len() as u64,
        predecessor_pid,
        listener_kinds,
    };
    let raw_fds: Vec<i32> = dup_fds.iter().map(std::os::fd::AsRawFd::as_raw_fd).collect();
    // Bounded: a successor that stops reading leaves the list's send waiting for room.
    tokio::time::timeout(timeouts.ready_wait, async {
        fdpass::send_msg(sock, &ack, &raw_fds).await?;
        fdpass::send_exports(sock, &exports).await
    })
    .await
    .map_err(|_| anyhow!("timeout sending HELLO_ACK"))?
    .context("send HELLO_ACK")?;
    drop(dup_fds);

    #[cfg(feature = "test-fault-injection")]
    crate::handoff::fault::inject("p_crash_after_hello_ack");

    // Wait for READY.
    let msg = match tokio::time::timeout(timeouts.ready_wait, recv_one(sock)).await {
        Ok(Ok(m)) => m,
        Ok(Err(e)) => return Err(anyhow!("recv READY: {e}")),
        Err(_) => return Ok(HandoffOutcome::Aborted {
            reason: "timeout waiting for READY".into(),
            duration: started.elapsed(),
        }),
    };
    match msg {
        HandoffMessage::Ready => {
            // Dry-run successful: successor proved WARMING works.
            // Send Abort(Other("dry-run-complete")), do NOT initiate
            // cutover — predecessor stays SERVING, successor exits.
            if dry_run {
                tracing::info!("handoff: dry-run mode — WARMING succeeded, aborting before cutover");
                send_one(
                    sock,
                    &HandoffMessage::Abort(AbortReason::Other(
                        "dry-run-complete".to_string(),
                    )),
                )
                .await
                .ok();
                return Ok(HandoffOutcome::DryRunPassed { duration: started.elapsed() });
            }
        }
        HandoffMessage::Abort(r) => {
            return Ok(HandoffOutcome::Aborted {
                reason: format!("successor aborted: {r:?}"),
                duration: started.elapsed(),
            });
        }
        other => {
            return Ok(HandoffOutcome::Aborted {
                reason: format!("expected READY, got {other:?}"),
                duration: started.elapsed(),
            });
        }
    }

    tracing::info!("handoff: successor READY; freezing handlers");

    // FREEZE: block new writes, fsync WALs.
    if let Err(e) = coord.freeze_all().await {
        // On freeze failure we are still SERVING; abort the handoff.
        let reason = AbortReason::FreezeFailed { detail: format!("{e:#}") };
        send_one(sock, &HandoffMessage::Abort(reason.clone())).await.ok();
        // Unfreeze so we can keep serving. PREDS_DEAD was not sent, so the successor is quiet (`abort_quiet`).
        let verdict = abort_verdict(Failed::FreezeFailed, false);
        if gate_after(verdict, false) {
            coord.unfreeze_all(abort_quiet(Failed::FreezeFailed, false)).await;
        }
        return Ok(HandoffOutcome::Aborted {
            reason: format!("{:?}", reason),
            duration: started.elapsed(),
        });
    }

    #[cfg(feature = "test-fault-injection")]
    crate::handoff::fault::inject("p_crash_during_freeze");

    // CUTOVER: tell successor we're about to drop, then drop.
    if let Err(e) = send_one(sock, &HandoffMessage::Cutover).await {
        // The successor is gone (it exited after READY, so the socket is closed) or unreachable: CUTOVER was not delivered.
        tracing::error!(error = %e, "handoff: send CUTOVER failed; aborting");
        return abort_after_freeze(&coord, successor, Failed::CutoverSend, format!("send CUTOVER: {e}"), started, &expected).await;
    }
    tracing::info!("handoff: CUTOVER sent; running predecessor cutover step");

    let mut cutover_ctx = PredecessorCutoverCtx { coord: coord.clone() };
    if let Err(e) = strategy.predecessor_cutover(&mut cutover_ctx).await {
        // The cutover failed. We may already have dropped the UblkServer (kernel devices QUIESCED).
        tracing::error!(error = %e, "handoff: predecessor cutover failed; attempting revival");
        return abort_after_freeze(&coord, successor, Failed::CutoverStep, format!("predecessor cutover failed: {e:#}"), started, &expected).await;
    }

    #[cfg(feature = "test-fault-injection")]
    crate::handoff::fault::inject("p_crash_after_cutover");

    if let Err(e) = send_one(sock, &HandoffMessage::PredsDead).await {
        tracing::error!(error = %e, "handoff: send PREDS_DEAD failed");
        return abort_after_freeze(&coord, successor, Failed::PredsDeadSend, format!("send PREDS_DEAD: {e}"), started, &expected).await;
    }
    tracing::info!("handoff: PREDS_DEAD sent; awaiting ALIVE");

    // Wait for ALIVE — successor finished takeover.
    let msg = match tokio::time::timeout(timeouts.alive_wait, recv_one(sock)).await {
        Ok(Ok(m)) => m,
        Ok(Err(e)) => {
            // Socket EOF / error after PREDS_DEAD — successor likely crashed.
            tracing::error!(error = %e, "handoff: socket error after PREDS_DEAD");
            return abort_after_freeze(&coord, successor, Failed::AfterPredsDead, format!("socket error after PREDS_DEAD: {e}"), started, &expected).await;
        }
        Err(_) => {
            tracing::error!("handoff: timeout waiting for ALIVE");
            return abort_after_freeze(&coord, successor, Failed::AfterPredsDead, "timeout waiting for ALIVE".into(), started, &expected).await;
        }
    };

    let recovered_count = match msg {
        HandoffMessage::Alive { recovered_count } => recovered_count,
        HandoffMessage::Abort(r) => {
            tracing::error!(reason = ?r, "handoff: successor aborted after PREDS_DEAD");
            return abort_after_freeze(&coord, successor, Failed::AfterPredsDead, format!("successor aborted after PREDS_DEAD: {r:?}"), started, &expected).await;
        }
        other => {
            tracing::error!(?other, "handoff: unexpected message after PREDS_DEAD");
            return abort_after_freeze(&coord, successor, Failed::AfterPredsDead, format!("unexpected message after PREDS_DEAD: {other:?}"), started, &expected).await;
        }
    };

    // ALIVE received: tell the successor it may serve. Until COMMIT is delivered it holds every gate, so a failed send still has a
    // successor that acknowledged nothing: reap it and revive. After a delivered COMMIT the predecessor never revives (FINDING-1).
    if let Err(e) = send_one(sock, &HandoffMessage::Commit).await {
        tracing::error!(error = %e, "handoff: send COMMIT failed");
        return abort_after_freeze(&coord, successor, Failed::CommitSend, format!("send COMMIT: {e}"), started, &expected).await;
    }

    let duration = started.elapsed();
    let duration_ms = duration.as_millis() as u64;
    tracing::info!(
        recovered_count,
        duration_ms,
        "handoff: SUCCESS — successor serving, predecessor exiting"
    );

    // **Tell systemd MainPID has moved to the successor.** Without
    // this, KillMode=mixed/control-group SIGKILLs the entire cgroup
    // (including the successor) when the predecessor exits cleanly,
    // because systemd still treats the predecessor as MainPID. We're
    // currently MainPID, so NotifyAccess=main is enough. The READY=1
    // in the same datagram tells systemd the (new) MainPID is healthy,
    // avoiding any "waiting for ready" stall during the swap. See
    // `RUNBOOK.md`.
    if successor_pid > 0 {
        crate::sd_notify::notify_handoff_to(successor_pid as u32);
    }

    crate::handoff::metrics::record_outcome(
        crate::handoff::metrics::HandoffOutcomeKind::Succeeded,
    );
    crate::handoff::metrics::record_stall_ms(duration_ms);
    Ok(HandoffOutcome::Succeeded {
        recovered_count,
        duration,
    })
}

/// A successor process the predecessor can put down.
#[async_trait::async_trait]
pub trait Successor: Send {
    /// Kill the successor and wait until it is reaped, retrying the kill until a deadline. `true` only when it is gone: a successor that
    /// cannot be reaped may still be replaying the WAL.
    async fn reap(&mut self) -> bool;
}

/// How long a successor gets to be reaped, and how often the kill is retried inside it.
const REAP_DEADLINE: std::time::Duration = std::time::Duration::from_secs(10);
const REAP_RETRY: std::time::Duration = std::time::Duration::from_millis(200);

#[async_trait::async_trait]
impl Successor for tokio::process::Child {
    async fn reap(&mut self) -> bool {
        let deadline = Instant::now() + REAP_DEADLINE;
        loop {
            if matches!(self.try_wait(), Ok(Some(_))) {
                return true;
            }
            if let Err(e) = self.start_kill() {
                tracing::warn!(error = %e, "handoff: killing the successor failed; retrying");
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                // The last kill may have landed after the last wait.
                return matches!(self.try_wait(), Ok(Some(_)));
            }
            if let Ok(Ok(_)) = tokio::time::timeout(left.min(REAP_RETRY), self.wait()).await {
                return true;
            }
        }
    }
}

/// A failure past the freeze: reap the successor, then do what `handoff_phase::abort_verdict` says: reopen the gates (`Serve`), reopen them
/// and recover the devices the cutover dropped (`Revive`), or leave the gates cut and report that nothing is served (`NotServed`). Never
/// reports the predecessor serving unless the gates are open and the successor is reaped or never received CUTOVER.
async fn abort_after_freeze(
    coord: &crate::handoff::HandoffCoordinator,
    successor: &mut dyn Successor,
    failed: Failed,
    cause: String,
    started: Instant,
    expected: &[String],
) -> Result<HandoffOutcome> {
    let reaped = successor.reap().await;
    let not_served = |reason: String| {
        tracing::error!(%reason, "handoff: NOT serving the devices");
        crate::handoff::metrics::record_outcome(crate::handoff::metrics::HandoffOutcomeKind::Failed);
        Ok(HandoffOutcome::NotServed { reason, duration: started.elapsed() })
    };
    let verdict = abort_verdict(failed, reaped);
    let quiet = abort_quiet(failed, reaped);
    match verdict {
        Abort::Serve => {
            if gate_after(verdict, false) {
                coord.unfreeze_all(quiet).await;
            }
            Ok(HandoffOutcome::Aborted { reason: cause, duration: started.elapsed() })
        }
        Abort::Revive => {
            // Devices first, with the gates still cut (a write to a recovered device waits at the gate); the gates reopen only once the
            // revival succeeded. A failed revival leaves them cut: nothing is admitted to devices that are not served.
            let revival = coord.revive_after_failed_handoff().await;
            // A revival that left a device missing is not a revival (`handoff_phase::revival_ended`): the gates stay cut for every export (the
            // daemon exits for operator action, so serving only the recovered ones would admit writes a restart then replays), and the outcome
            // names what is missing. A revival call that failed is not one either.
            let (missing, failure): (Option<Vec<&String>>, Option<String>) = match &revival {
                Ok(back) => (Some(expected.iter().filter(|n| !back.contains(n)).collect()), None),
                Err(rev) => (None, Some(format!("{rev:#}"))),
            };
            let ended = revival_ended(expected.len() as u64, missing.as_ref().map(|m| m.len() as u64));
            if gate_after(verdict, ended == Ended::Revived) {
                coord.unfreeze_all(quiet).await;
            }
            if ended == Ended::Revived {
                return Ok(HandoffOutcome::RevivedFromFailedHandoff { duration: started.elapsed() });
            }
            match (missing, failure) {
                (Some(missing), _) => not_served(format!("{cause}; the revival brought back {} of {} devices, missing: {missing:?}", expected.len() - missing.len(), expected.len())),
                (None, failure) => not_served(format!("{cause}; reviving the devices failed: {}", failure.unwrap_or_default())),
            }
        }
        Abort::NotServed => not_served(format!(
            "{cause}; the successor could not be killed and reaped within {}s and may be replaying, so the gates stay cut",
            REAP_DEADLINE.as_secs()
        )),
    }
}

fn spawn_successor(
    binary: &Path,
    socket_path: &Path,
    config_path: &Path,
    dry_run: bool,
) -> Result<tokio::process::Child> {
    let mut cmd = tokio::process::Command::new(binary);
    cmd.arg("--handoff-from")
        .arg(socket_path)
        .arg("--config")
        .arg(config_path)
        .stdin(std::process::Stdio::null());
    if dry_run {
        cmd.arg("--dry-run");
    }
    // stdout/stderr inherit so successor logs flow to the same place.
    let child = cmd.spawn_gated().context("spawning successor process")?;
    Ok(child)
}

fn bind_seqpacket(path: &Path) -> std::io::Result<UnixDatagram> {
    use std::os::fd::FromRawFd;

    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }

    // SAFETY: plain syscall with constant arguments. The returned `fd` is a
    // raw owned descriptor: from here it MUST reach exactly one of two fates —
    // `libc::close(fd)` on every error path below, or transfer of ownership to
    // `UnixDatagram::from_raw_fd` at the end. No path may do both or neither.
    let fd = unsafe { libc::socket(libc::AF_UNIX, libc::SOCK_SEQPACKET | libc::SOCK_NONBLOCK, 0) };
    if fd < 0 {
        return Err(std::io::Error::last_os_error());
    }

    // SAFETY: `sockaddr_un` is a C POD; an all-zero bit pattern is a valid,
    // empty (AF_UNSPEC) address that we fill in below.
    let mut addr: libc::sockaddr_un = unsafe { std::mem::zeroed() };
    addr.sun_family = libc::AF_UNIX as u16;
    let path_bytes = path.as_os_str().as_encoded_bytes();
    if path_bytes.len() >= addr.sun_path.len() {
        unsafe { libc::close(fd) };
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "socket path too long",
        ));
    }
    for (i, b) in path_bytes.iter().enumerate() {
        addr.sun_path[i] = *b as libc::c_char;
    }

    // SAFETY: `fd` is the valid socket from above; `addr` is a fully
    // initialized `sockaddr_un` and the length covers the whole struct. On
    // error we `close(fd)` to avoid leaking the descriptor.
    let bind_ret = unsafe {
        libc::bind(
            fd,
            &addr as *const _ as *const libc::sockaddr,
            std::mem::size_of::<libc::sockaddr_un>() as u32,
        )
    };
    if bind_ret < 0 {
        let err = std::io::Error::last_os_error();
        unsafe { libc::close(fd) };
        return Err(err);
    }

    // SAFETY: `fd` is the valid bound socket; on error we close it.
    let listen_ret = unsafe { libc::listen(fd, 1) };
    if listen_ret < 0 {
        let err = std::io::Error::last_os_error();
        unsafe { libc::close(fd) };
        return Err(err);
    }

    // Wrap as tokio UnixDatagram. Tokio's UnixDatagram treats this
    // appropriately for SEQPACKET in practice — the API is identical
    // (recv/send rather than recv_from for connected mode).
    // SAFETY: `fd` is a valid open socket and ownership is transferred here
    // exactly once; no error path above reaches this point without having
    // already closed `fd` and returned.
    let std_sock = unsafe { std::os::unix::net::UnixDatagram::from_raw_fd(fd) };
    UnixDatagram::from_std(std_sock)
}

async fn recv_one(sock: &UnixDatagram) -> std::io::Result<HandoffMessage> {
    Ok(fdpass::recv_msg(sock).await?.0)
}

async fn send_one(sock: &UnixDatagram, msg: &HandoffMessage) -> std::io::Result<()> {
    fdpass::send_msg(sock, msg, &[]).await
}

/// accept(2) on a SEQPACKET listener and wrap the connected fd as a
/// tokio UnixDatagram (which on Linux happily drives SEQPACKET).
async fn accept_seqpacket(listener: &UnixDatagram) -> std::io::Result<UnixDatagram> {
    use std::os::fd::{AsRawFd, FromRawFd};
    use tokio::io::Interest;

    // Wait for readable (incoming connection) then accept non-blocking.
    loop {
        listener.ready(Interest::READABLE).await?;
        let listener_fd = listener.as_raw_fd();
        // SAFETY: `sockaddr_un` is a C POD; zeroing yields a valid buffer the
        // kernel fills in. `addrlen` is initialized to its capacity.
        let mut addr: libc::sockaddr_un = unsafe { std::mem::zeroed() };
        let mut addrlen = std::mem::size_of::<libc::sockaddr_un>() as libc::socklen_t;
        // SAFETY: `listener_fd` is borrowed from the live `listener` for the
        // duration of the call; `addr`/`addrlen` are valid out-params. The
        // returned `connected_fd` is a raw owned descriptor handed to
        // `from_raw_fd` below exactly once (or never created, on error).
        let connected_fd = unsafe {
            libc::accept4(
                listener_fd,
                &mut addr as *mut _ as *mut libc::sockaddr,
                &mut addrlen,
                libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC,
            )
        };
        if connected_fd < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::WouldBlock {
                // Spurious wakeup — loop and re-await.
                continue;
            }
            return Err(err);
        }
        // SAFETY: `connected_fd` is a valid open socket from `accept4`;
        // ownership transfers to the `UnixDatagram` exactly once here.
        let std_sock = unsafe {
            std::os::unix::net::UnixDatagram::from_raw_fd(connected_fd)
        };
        return UnixDatagram::from_std(std_sock);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::block::handler::BlockHandler;
    use crate::block::router::ExportRouter;
    use crate::config::ExportConfig;
    use crate::handoff::strategy::SuccessorTakeoverCtx;
    use std::sync::atomic::{AtomicBool, Ordering};

    /// A cutover that gives the successor's end of the socket a turn to run (a single-threaded runtime), then succeeds.
    struct StubCutover {
        ran: AtomicBool,
    }

    #[async_trait::async_trait]
    impl CutoverStrategy for StubCutover {
        fn name(&self) -> &'static str {
            "crh"
        }
        async fn predecessor_cutover(&self, _: &mut PredecessorCutoverCtx) -> Result<()> {
            self.ran.store(true, Ordering::SeqCst);
            tokio::task::yield_now().await;
            Ok(())
        }
        async fn successor_takeover(&self, _: &mut SuccessorTakeoverCtx) -> Result<usize> {
            unreachable!("predecessor side only")
        }
    }

    /// A successor that is reaped, or one that cannot be.
    struct FakeSuccessor {
        reaps: bool,
        reap_calls: u32,
    }

    #[async_trait::async_trait]
    impl Successor for FakeSuccessor {
        async fn reap(&mut self) -> bool {
            self.reap_calls += 1;
            self.reaps
        }
    }

    /// Where the successor's end of the socket goes away.
    #[derive(Clone, Copy)]
    enum SuccessorGone {
        /// Right after READY (the `s_crash_after_ready` fault point): CUTOVER cannot be delivered.
        AfterReady,
        /// After it received CUTOVER, before PREDS_DEAD is sent.
        AfterCutover,
        /// It sends ALIVE and its end goes away before COMMIT can be delivered: the COMMIT send fails.
        AfterAlive,
        /// It completes the handoff: PREDS_DEAD, then ALIVE, then COMMIT, and keeps serving.
        Completes,
    }

    fn seqpacket_pair() -> (UnixDatagram, UnixDatagram) {
        use std::os::fd::FromRawFd;
        let mut fds = [0i32; 2];
        // SAFETY: `fds` is a valid two-int out-parameter; both returned descriptors are adopted exactly once below.
        let rc = unsafe {
            libc::socketpair(libc::AF_UNIX, libc::SOCK_SEQPACKET | libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC, 0, fds.as_mut_ptr())
        };
        assert_eq!(rc, 0, "socketpair: {}", std::io::Error::last_os_error());
        // SAFETY: each fd is a fresh, open, owned socket (see above).
        let (a, b) = unsafe {
            (
                std::os::unix::net::UnixDatagram::from_raw_fd(fds[0]),
                std::os::unix::net::UnixDatagram::from_raw_fd(fds[1]),
            )
        };
        (UnixDatagram::from_std(a).unwrap(), UnixDatagram::from_std(b).unwrap())
    }

    struct Run {
        coord: Arc<crate::handoff::HandoffCoordinator>,
        router: Arc<ExportRouter>,
        outcome: Result<HandoffOutcome>,
        handler: Arc<BlockHandler>,
        reap_calls: u32,
        cutover_ran: bool,
    }

    /// `run_protocol` against a scripted successor on a single-threaded runtime: the successor's end is closed in the poll that sends the
    /// message it stops after, so the next send of the predecessor always fails (no race with the freeze).
    async fn drive(gone: SuccessorGone, reaps: bool, fail_revival: bool) -> Run {
        drive_with(gone, reaps, fail_revival, None).await
    }

    async fn drive_with(gone: SuccessorGone, reaps: bool, fail_revival: bool, devices: Option<(Vec<String>, Vec<String>)>) -> Run {
        let router = Arc::new(ExportRouter::new_for_test().await);
        router
            .create_attached_for_test(ExportConfig {
                name: "vol".to_string(),
                size_gb: 0.01,
                s3_prefix: None,
                block_size: None,
                flush_threshold: None,
                flush_mode: None,
                transport: None,
                compaction_cooldown: None,
                source: None,
                kind: None,
                ublk_queues: None,
            })
            .await;
        let handler = router.get_handler("vol").await.unwrap();
        let coord = Arc::new(crate::handoff::HandoffCoordinator::new(Arc::clone(&router)));
        coord.fail_revival.store(fail_revival, Ordering::SeqCst);
        *coord.devices_seam.lock().unwrap() = devices;
        let (pred_sock, succ_sock) = seqpacket_pair();
        let mut successor = FakeSuccessor { reaps, reap_calls: 0 };
        let strategy = StubCutover { ran: AtomicBool::new(false) };

        let successor_script = async {
            send_one(
                &succ_sock,
                &HandoffMessage::Hello {
                    protocol_version: PROTOCOL_VERSION,
                    capabilities: Capabilities::current(),
                    successor_pid: 1,
                    dry_run: false,
                },
            )
            .await
            .unwrap();
            assert_eq!(recv_ack(&succ_sock).await, 1);
            send_one(&succ_sock, &HandoffMessage::Ready).await.unwrap();
            if let SuccessorGone::AfterCutover | SuccessorGone::AfterAlive | SuccessorGone::Completes = gone {
                let cutover = recv_one(&succ_sock).await.unwrap();
                assert!(matches!(cutover, HandoffMessage::Cutover), "got {cutover:?}");
            }
            if let SuccessorGone::AfterAlive | SuccessorGone::Completes = gone {
                let dead = recv_one(&succ_sock).await.unwrap();
                assert!(matches!(dead, HandoffMessage::PredsDead), "got {dead:?}");
                send_one(&succ_sock, &HandoffMessage::Alive { recovered_count: 1 }).await.unwrap();
            }
            if let SuccessorGone::Completes = gone {
                let commit = recv_one(&succ_sock).await.unwrap();
                assert!(matches!(commit, HandoffMessage::Commit), "got {commit:?}");
            }
            drop(succ_sock); // no await between the last message and the close
        };
        let mut fence = None;
        let (outcome, ()) = tokio::join!(
            run_protocol(&pred_sock, Arc::clone(&coord), &strategy, HandoffTimeouts::default(), Instant::now(), &mut successor, &mut fence),
            successor_script,
        );
        Run { coord, router, outcome, handler, reap_calls: successor.reap_calls, cutover_ran: strategy.ran.load(Ordering::SeqCst) }
    }

    /// The successor exits right after READY, so its end of the socket is closed before the predecessor has frozen its handlers and sends
    /// CUTOVER. That send fails. The protocol must abort and reopen the gates: it used to return the error with every handler still frozen,
    /// so the predecessor served no I/O and a client's next write hung for good. Nothing was cut over, so no revival.
    #[tokio::test]
    async fn successor_gone_after_ready_reopens_the_gates() {
        let run = drive(SuccessorGone::AfterReady, true, false).await;
        let outcome = run.outcome.expect("a successor that is gone aborts the handoff; it is not a protocol error");
        assert!(matches!(outcome, HandoffOutcome::Aborted { .. }), "got {outcome:?}");
        assert!(!run.handler.is_frozen(), "the handler must serve again after the abort");
        assert!(!run.cutover_ran, "CUTOVER never left: no cutover");
        assert_eq!(run.reap_calls, 1, "the successor is reaped");
    }

    /// A CUTOVER that never left needs no reaped successor to serve (PREDS_DEAD was not sent, so the successor is quiet): a kill that fails
    /// does not hold the gates cut.
    #[tokio::test]
    async fn an_unreapable_successor_that_never_got_cutover_still_leaves_the_gates_open() {
        let run = drive(SuccessorGone::AfterReady, false, false).await;
        let outcome = run.outcome.unwrap();
        assert!(matches!(outcome, HandoffOutcome::Aborted { .. }), "got {outcome:?}");
        assert!(!run.handler.is_frozen());
    }

    /// PREDS_DEAD cannot be sent (the successor is gone after CUTOVER): the devices are cut over, the successor is reaped, so the gates
    /// reopen and the devices are revived.
    #[tokio::test]
    async fn a_failed_preds_dead_send_with_a_reaped_successor_revives() {
        let run = drive(SuccessorGone::AfterCutover, true, false).await;
        assert!(run.cutover_ran);
        let outcome = run.outcome.expect("a failed PREDS_DEAD send is an outcome, not an error");
        assert!(matches!(outcome, HandoffOutcome::RevivedFromFailedHandoff { .. }), "got {outcome:?}");
        assert!(!run.handler.is_frozen(), "the gates reopen once the successor is reaped");
    }

    /// FINDING-1: ALIVE arrived but COMMIT could not be delivered. The successor holds its gates until COMMIT, so it acknowledged nothing:
    /// the predecessor reaps it and revives (`Failed::CommitSend`), and no write is lost. Once COMMIT is delivered it never revives
    /// (`a_succeeded_handoff_leaves_the_predecessors_flush_gate_cut`).
    #[tokio::test]
    async fn a_failed_commit_send_reaps_the_successor_and_revives() {
        let run = drive(SuccessorGone::AfterAlive, true, false).await;
        let outcome = run.outcome.expect("a failed COMMIT send is an outcome, not an error");
        assert!(matches!(outcome, HandoffOutcome::RevivedFromFailedHandoff { .. }), "got {outcome:?}");
        assert_eq!(run.reap_calls, 1, "the successor is reaped before the revival");
        assert!(!run.handler.is_frozen());
    }

    /// The same failure with a successor that cannot be reaped: it may be replaying, so the gates stay cut and the outcome says nothing is
    /// served (it used to report the predecessor serving while every write stalled).
    #[tokio::test]
    async fn a_failed_preds_dead_send_with_an_unreaped_successor_serves_nothing() {
        let run = drive(SuccessorGone::AfterCutover, false, false).await;
        assert!(run.cutover_ran);
        let outcome = run.outcome.expect("an unserved predecessor is an outcome");
        assert!(matches!(outcome, HandoffOutcome::NotServed { .. }), "got {outcome:?}");
        assert!(run.handler.is_frozen(), "the gate stays cut: the successor may be replaying");
    }

    /// The successor is reaped but the devices cannot be revived: nothing is served, so the gates stay cut (they used to reopen before the
    /// revival ran, admitting writes to devices that were not back) and the outcome says so.
    #[tokio::test]
    async fn a_failed_revival_leaves_the_gates_cut() {
        let run = drive(SuccessorGone::AfterCutover, true, true).await;
        assert!(run.cutover_ran);
        let outcome = run.outcome.expect("an unserved predecessor is an outcome");
        assert!(matches!(outcome, HandoffOutcome::NotServed { .. }), "got {outcome:?}");
        assert!(run.handler.is_frozen(), "the gate stays cut: the devices are not served");
    }

    /// After a successful handoff the successor owns the WAL and the store token: the predecessor, which only exits from here, must admit no
    /// flush, checkpoint truncate or PUT. It used to reopen its flush gate for every outcome but `NotServed`.
    #[tokio::test]
    async fn a_succeeded_handoff_leaves_the_predecessors_flush_gate_cut() {
        let run = drive(SuccessorGone::Completes, true, false).await;
        let outcome = run.outcome.as_ref().expect("a handoff that completes succeeds");
        assert!(matches!(outcome, HandoffOutcome::Succeeded { .. }), "got {outcome:?}");
        end_handoff(&run.coord, &run.outcome).await;
        let state = run.router.exports_map().get("vol").unwrap();
        let put = state.cache.flush_to_s3(&state.content_store, &state.pack_index_cache, &state.volume_manifest).await;
        assert!(matches!(put, Err(crate::block::write_cache::CacheError::HandoffInProgress)), "no PUT after the successor took over: {put:?}");
    }

    /// The liveness partner: after an abort the flush gate is open (a PUT is not refused for the handoff).
    #[tokio::test]
    async fn an_aborted_handoff_reopens_the_flush_gate() {
        let run = drive(SuccessorGone::AfterReady, true, false).await;
        end_handoff(&run.coord, &run.outcome).await;
        let state = run.router.exports_map().get("vol").unwrap();
        let put = state.cache.flush_to_s3(&state.content_store, &state.pack_index_cache, &state.volume_manifest).await;
        assert!(!matches!(put, Err(crate::block::write_cache::CacheError::HandoffInProgress)), "{put:?}");
    }

    /// The revival brings back one of two devices the predecessor held: a partial revival is not served, so the gates stay cut and the
    /// outcome names the missing device (it used to count as a revival: `revive_after_failed_handoff` returned Ok whatever it recovered).
    #[tokio::test]
    async fn a_partial_revival_serves_nothing_and_names_the_missing_device() {
        let run = drive_with(SuccessorGone::AfterCutover, true, false, Some((vec!["a".into(), "b".into()], vec!["a".into()]))).await;
        let outcome = run.outcome.expect("an unserved predecessor is an outcome");
        match outcome {
            HandoffOutcome::NotServed { reason, .. } => assert!(reason.contains("\"b\"") && !reason.contains("\"a\""), "{reason}"),
            other => panic!("got {other:?}"),
        }
        assert!(run.handler.is_frozen(), "the gates stay cut: a device is missing");
    }

    /// Every expected device is back: served.
    #[tokio::test]
    async fn a_complete_revival_serves() {
        let run = drive_with(SuccessorGone::AfterCutover, true, false, Some((vec!["a".into(), "b".into()], vec!["b".into(), "a".into()]))).await;
        let outcome = run.outcome.unwrap();
        assert!(matches!(outcome, HandoffOutcome::RevivedFromFailedHandoff { .. }), "got {outcome:?}");
        assert!(!run.handler.is_frozen());
    }

    /// `Successor for Child`: a live process is killed and reaped; the call returns only once it is gone.
    #[tokio::test]
    async fn a_live_successor_process_is_killed_and_reaped() {
        let mut child = tokio::process::Command::new("sleep").arg("600").spawn_gated().unwrap();
        assert!(Successor::reap(&mut child).await);
        assert!(child.try_wait().unwrap().is_some());
        assert!(Successor::reap(&mut child).await, "reaping an already reaped successor is a no-op that still answers true");
    }

    /// `HELLO_ACK` and the export list it announces; how many exports.
    async fn recv_ack(sock: &UnixDatagram) -> usize {
        let ack = recv_one(sock).await.unwrap();
        let HandoffMessage::HelloAck { export_count, .. } = ack else { panic!("got {ack:?}") };
        fdpass::recv_exports(sock, export_count).await.unwrap().len()
    }

    async fn router_with_vol() -> (Arc<ExportRouter>, Arc<crate::handoff::HandoffCoordinator>) {
        let router = Arc::new(ExportRouter::new_for_test().await);
        router
            .create_attached_for_test(ExportConfig {
                name: "vol".to_string(),
                size_gb: 0.01,
                s3_prefix: None,
                block_size: None,
                flush_threshold: None,
                flush_mode: None,
                transport: None,
                compaction_cooldown: None,
                source: None,
                kind: None,
                ublk_queues: None,
            })
            .await;
        let coord = Arc::new(crate::handoff::HandoffCoordinator::new(Arc::clone(&router)));
        (router, coord)
    }

    /// A handoff that ends before the protocol (the successor cannot be spawned, or never connects) put every cache in `Warming` with its
    /// flush gate frozen, and returned without settling them: flushes and checkpoints never resumed and the WAL grew without bound.
    async fn flush_is_admitted_after(binary: &str, timeouts: HandoffTimeouts) -> (Result<HandoffOutcome>, bool) {
        let (router, coord) = router_with_vol().await;
        let dir = tempfile::tempdir().unwrap();
        let outcome = run_predecessor(
            Arc::clone(&coord),
            &dir.path().join("handoff.sock"),
            Path::new(binary),
            &dir.path().join("glidefs.toml"),
            timeouts,
            false,
        )
        .await;
        let state = router.exports_map().get("vol").unwrap();
        let put = state.cache.flush_to_s3(&state.content_store, &state.pack_index_cache, &state.volume_manifest).await;
        (outcome, !matches!(put, Err(crate::block::write_cache::CacheError::HandoffInProgress)))
    }

    #[tokio::test]
    async fn wal_ownership_fences_only_after_hello_and_through_reap() {
        use std::time::Duration;
        let (router, coord) = router_with_vol().await;
        // Unfenced: the resize that ends this test fails today on a volume attached with a token.
        let unfenced = ExportConfig { name: "resized".into(), size_gb: 0.01, s3_prefix: None, block_size: None, flush_threshold: None, flush_mode: None, transport: None, compaction_cooldown: None, source: None, kind: None, ublk_queues: None };
        router.create_export(unfenced, false, None, None).await.unwrap();
        let (pred, succ) = seqpacket_pair();
        let mut successor = FakeSuccessor { reaps: true, reap_calls: 0 };
        let strategy = StubCutover { ran: AtomicBool::new(false) };
        let mut fence = None;
        let mutation = router.export_set_changing().await;
        let script = async {
            // The API remains available as the successor starts up.
            drop(tokio::time::timeout(Duration::from_secs(1), router.export_set_changing()).await.unwrap());
            send_one(&succ, &HandoffMessage::Hello {
                protocol_version: PROTOCOL_VERSION, capabilities: Capabilities::current(), successor_pid: 1, dry_run: true,
            }).await.unwrap();
            assert!(tokio::time::timeout(Duration::from_millis(30), recv_one(&succ)).await.is_err());
            drop(mutation);
            recv_ack(&succ).await;
            send_one(&succ, &HandoffMessage::Ready).await.unwrap();
            assert!(matches!(recv_one(&succ).await.unwrap(), HandoffMessage::Abort(_)));
        };
        let (result, ()) = tokio::join!(
            run_protocol(&pred, Arc::clone(&coord), &strategy, HandoffTimeouts::default(), Instant::now(), &mut successor, &mut fence),
            script,
        );
        assert!(matches!(result, Ok(HandoffOutcome::DryRunPassed { .. })));
        // A protocol result alone cannot release an export the child still has open.
        assert!(tokio::time::timeout(Duration::from_millis(30), router.export_set_changing()).await.is_err());
        let outcome = finish_attempt(&coord, &mut successor, result, fence, Instant::now()).await.unwrap();
        assert!(matches!(outcome, HandoffOutcome::DryRunPassed { .. }));
        assert_eq!(successor.reap_calls, 1);
        let _mutation = tokio::time::timeout(Duration::from_secs(1), router.export_set_changing()).await.unwrap();
        router.resize_export("resized", 0.02).await.unwrap();
    }

    /// A successor of the release before this one (protocol 4) is refused by HELLO, before the export fence or a freeze.
    #[tokio::test]
    async fn an_older_successor_is_refused_before_anything_is_frozen() {
        let (router, coord) = router_with_vol().await;
        let (pred, succ) = seqpacket_pair();
        let mut successor = FakeSuccessor { reaps: true, reap_calls: 0 };
        let strategy = StubCutover { ran: AtomicBool::new(false) };
        let mut fence = None;
        let script = async {
            send_one(&succ, &HandoffMessage::Hello {
                protocol_version: 4, capabilities: Capabilities::current(), successor_pid: 1, dry_run: false,
            }).await.unwrap();
            let answer = recv_one(&succ).await.unwrap();
            assert!(matches!(answer, HandoffMessage::Abort(AbortReason::VersionMismatch { ours: 5, theirs: 4 })), "{answer:?}");
        };
        let (result, ()) = tokio::join!(
            run_protocol(&pred, Arc::clone(&coord), &strategy, HandoffTimeouts::default(), std::time::Instant::now(), &mut successor, &mut fence),
            script,
        );
        assert!(matches!(result, Ok(HandoffOutcome::Aborted { .. })), "{result:?}");
        assert!(fence.is_none());
        assert!(!router.get_handler("vol").await.unwrap().is_frozen());
    }

    /// A restamp owed here would be forgotten by a successor: the handoff is refused and this process keeps serving.
    #[tokio::test]
    async fn a_handoff_is_refused_while_a_restamp_is_owed() {
        let (router, coord) = router_with_vol().await;
        router.exports_map().get("vol").unwrap().cache.owe_restamp(1, 1);
        let (pred, succ) = seqpacket_pair();
        let mut successor = FakeSuccessor { reaps: true, reap_calls: 0 };
        let strategy = StubCutover { ran: AtomicBool::new(false) };
        let mut fence = None;
        let script = async {
            send_one(&succ, &HandoffMessage::Hello {
                protocol_version: PROTOCOL_VERSION, capabilities: Capabilities::current(), successor_pid: 1, dry_run: false,
            }).await.unwrap();
            assert!(matches!(recv_one(&succ).await.unwrap(), HandoffMessage::Abort(_)));
        };
        let (result, ()) = tokio::join!(
            run_protocol(&pred, Arc::clone(&coord), &strategy, HandoffTimeouts::default(), std::time::Instant::now(), &mut successor, &mut fence),
            script,
        );
        assert!(matches!(&result, Ok(HandoffOutcome::Aborted { reason, .. }) if reason.contains("restamp")), "{result:?}");
    }

    /// A flush owns this guard from before data-file rotation until it
    /// finishes checkpointing or requeuing. Opening the successor in that
    /// window can retain a dirty bitmap for a file the flush then retires.
    #[tokio::test]
    async fn hello_ack_waits_for_a_flush_admitted_before_warming() {
        use std::time::Duration;
        let (router, coord) = router_with_vol().await;
        let inner = router.exports_map().get("vol").unwrap().cache.inner();
        let admitted = inner.flush_gate.enter().unwrap();
        let (pred, succ) = seqpacket_pair();
        let mut successor = FakeSuccessor { reaps: true, reap_calls: 0 };
        let strategy = StubCutover { ran: AtomicBool::new(false) };
        let mut fence = None;
        let script = async {
            send_one(&succ, &HandoffMessage::Hello {
                protocol_version: PROTOCOL_VERSION, capabilities: Capabilities::current(), successor_pid: 1, dry_run: true,
            }).await.unwrap();
            tokio::time::timeout(Duration::from_secs(2), async {
                while inner.flush_gate.admits() {
                    tokio::task::yield_now().await;
                }
            }).await.unwrap();
            assert!(tokio::time::timeout(Duration::from_millis(30), recv_one(&succ)).await.is_err(),
                "HELLO_ACK let the successor open the volume during a flush");
            drop(admitted);
            recv_ack(&succ).await;
            send_one(&succ, &HandoffMessage::Ready).await.unwrap();
            assert!(matches!(recv_one(&succ).await.unwrap(), HandoffMessage::Abort(_)));
        };
        let (result, ()) = tokio::join!(
            run_protocol(&pred, Arc::clone(&coord), &strategy, HandoffTimeouts::default(), Instant::now(), &mut successor, &mut fence),
            script,
        );
        let outcome = finish_attempt(&coord, &mut successor, result, fence, Instant::now()).await.unwrap();
        assert!(matches!(outcome, HandoffOutcome::DryRunPassed { .. }));
        assert!(inner.flush_gate.admits());
    }

    #[tokio::test]
    async fn unreaped_passive_successor_keeps_the_export_fence() {
        use std::time::Duration;
        use crate::block::write_cache::HandoffPhase;
        let (router, coord) = router_with_vol().await;
        let guard = router.fence_export_set(Duration::from_secs(1)).await.unwrap();
        coord.set_all_caches_phase(HandoffPhase::Warming).await;
        let mut successor = FakeSuccessor { reaps: false, reap_calls: 0 };
        let result = Ok(HandoffOutcome::Aborted { reason: "before READY".into(), duration: Duration::ZERO });
        let outcome = finish_attempt(&coord, &mut successor, result, Some((guard, Instant::now())), Instant::now()).await.unwrap();
        assert!(matches!(outcome, HandoffOutcome::NotServed { .. }));
        assert_eq!(successor.reap_calls, 1);
        assert_eq!(router.exports_map().get("vol").unwrap().cache.handoff_phase(), HandoffPhase::Warming);
        assert!(tokio::time::timeout(Duration::from_millis(30), router.export_set_changing()).await.is_err());
    }

    #[tokio::test]
    async fn handoff_preserves_pending_boot_recovery() {
        let (router, coord) = router_with_vol().await;
        router.withhold_unreadable("pending", "retry at next pass".into());
        let (pred, succ) = seqpacket_pair();
        let mut successor = FakeSuccessor { reaps: true, reap_calls: 0 };
        let strategy = StubCutover { ran: AtomicBool::new(false) };
        let mut fence = None;
        send_one(&succ, &HandoffMessage::Hello {
            protocol_version: PROTOCOL_VERSION, capabilities: Capabilities::current(), successor_pid: 1, dry_run: true,
        }).await.unwrap();
        let result = run_protocol(&pred, Arc::clone(&coord), &strategy, HandoffTimeouts::default(), Instant::now(), &mut successor, &mut fence).await;
        assert!(matches!(recv_one(&succ).await.unwrap(), HandoffMessage::Abort(_)));
        let outcome = finish_attempt(&coord, &mut successor, result, fence, Instant::now()).await.unwrap();
        assert!(matches!(outcome, HandoffOutcome::Aborted { .. }));
        assert_eq!(router.withheld_count(), 1);
        assert!(!strategy.ran.load(Ordering::SeqCst));
    }

    /// A withheld volume the successor finds by itself (a device map or an attach id names it) does not keep the node from being upgraded. One
    /// that is open and lacks only its device is listed as served, so its retry would be lost: refused.
    #[tokio::test]
    async fn a_withheld_volume_the_successor_finds_does_not_stop_a_handoff() {
        for open in [false, true] {
            let (router, coord) = router_with_vol().await;
            let name = if open { "vol" } else { "broken" };
            std::fs::write(router.cache_dir().join(format!("{name}.attach")), b"x").unwrap();
            router.withhold_unreadable(name, "retry at next pass".into());
            let (pred, succ) = seqpacket_pair();
            let mut successor = FakeSuccessor { reaps: true, reap_calls: 0 };
            let strategy = StubCutover { ran: AtomicBool::new(false) };
            let mut fence = None;
            let script = async {
                send_one(&succ, &HandoffMessage::Hello {
                    protocol_version: PROTOCOL_VERSION, capabilities: Capabilities::current(), successor_pid: 1, dry_run: true,
                }).await.unwrap();
                if !open {
                    assert_eq!(recv_ack(&succ).await, 1, "the served volume only");
                    send_one(&succ, &HandoffMessage::Ready).await.unwrap();
                }
                assert!(matches!(recv_one(&succ).await.unwrap(), HandoffMessage::Abort(_)));
            };
            let (result, ()) = tokio::join!(
                run_protocol(&pred, Arc::clone(&coord), &strategy, HandoffTimeouts::default(), Instant::now(), &mut successor, &mut fence),
                script,
            );
            let outcome = finish_attempt(&coord, &mut successor, result, fence, Instant::now()).await.unwrap();
            match outcome {
                HandoffOutcome::DryRunPassed { .. } => assert!(!open),
                HandoffOutcome::Aborted { reason, .. } => assert!(open && reason.ends_with(": vol"), "{reason}"),
                other => panic!("{other:?}"),
            }
            assert_eq!(router.withheld_count(), 1);
        }
    }

    #[tokio::test]
    async fn a_successor_that_cannot_be_spawned_leaves_the_flush_gate_open() {
        let (outcome, admitted) = flush_is_admitted_after("/nonexistent/glidefs", HandoffTimeouts::default()).await;
        assert!(outcome.is_err(), "{outcome:?}");
        assert!(admitted, "the flush gate must reopen when the handoff ends before the protocol");
    }

    #[tokio::test]
    async fn a_successor_that_never_connects_leaves_the_flush_gate_open() {
        let timeouts = HandoffTimeouts {
            warming: std::time::Duration::from_millis(50),
            ready_wait: std::time::Duration::from_millis(50),
            ..HandoffTimeouts::default()
        };
        // `sleep` rejects the successor's arguments and exits: it never connects.
        let (outcome, admitted) = flush_is_admitted_after("/bin/sleep", timeouts).await;
        assert!(matches!(outcome, Ok(HandoffOutcome::Aborted { .. })), "{outcome:?}");
        assert!(admitted, "the flush gate must reopen when the handoff ends before the protocol");
    }
}
