//! Cooperative Recovery Handoff strategy (CRH).
//!
//! Works on every kernel ≥ 6.0 that supports `UBLK_F_USER_RECOVERY`.
//! Achieves sub-50ms p99 stall by doing ALL slow startup work in the
//! successor's WARMING phase (foyer cache open, WAL replay, S3 prefetch,
//! ExportRouter construction) while the predecessor is still serving I/O.
//!
//! The actual stall window contains only:
//! 1. Predecessor drops `UblkServer` → kernel transitions devices to
//!    QUIESCED (microseconds).
//! 2. Successor calls `recover_devices_by_id` → for each device,
//!    `START_USER_RECOVERY` ioctl + FETCH_REQ per tag + `END_USER_RECOVERY`
//!    ioctl. Parallelized at `RECOVERY_CONCURRENCY = 64`.
//!
//! At 1000-device density: scan-free recovery hits the parallel ioctl
//! floor (~5–30 ms wall clock). Bios that queued in the kernel during the
//! QUIESCED window drain into the successor's FETCH CQEs immediately.

use super::{CutoverStrategy, PredecessorCutoverCtx, SuccessorTakeoverCtx};
use glidefs_kernels::handoff_phase::{recover_verdict, Takeover};
use anyhow::{Context, Result};
use async_trait::async_trait;

pub const NAME: &str = "crh";

/// CRH strategy — the only kernel-version-agnostic cutover.
#[derive(Default)]
pub struct CrhStrategy {
    _private: (),
}

impl CrhStrategy {
    pub fn new() -> Self {
        Self { _private: () }
    }
}

#[async_trait]
impl CutoverStrategy for CrhStrategy {
    fn name(&self) -> &'static str {
        NAME
    }

    async fn predecessor_cutover(&self, ctx: &mut PredecessorCutoverCtx) -> Result<()> {
        tracing::info!("CRH: predecessor cutover — dropping UblkServer");

        // Take the UblkServer out of the router. The coordinator keeps its
        // ExportRouter / WriteCache mounts alive (revival fallback if S
        // crashes between PredsDead and Alive).
        #[cfg(all(target_os = "linux", feature = "ublk"))]
        {
            ctx.coord
                .take_ublk_server()
                .await
                .context("failed to take ublk server from router for handoff cutover")?;
        }
        #[cfg(not(all(target_os = "linux", feature = "ublk")))]
        {
            let _ = ctx;
        }

        tracing::info!(
            "CRH: predecessor cutover complete — kernel devices QUIESCED, awaiting successor"
        );
        Ok(())
    }

    async fn successor_takeover(&self, ctx: &mut SuccessorTakeoverCtx) -> Result<usize> {
        // Every export, ublk or NBD, replays its WAL tail and reloads its manifest, and is adopted only when both are current: an NBD export
        // used to skip this and serve the cache and manifest it warmed before the predecessor's last writes.
        ctx.coord
            .takeover_exports(&ctx.exports)
            .await
            .context("CRH successor takeover: an export's cache or manifest is not current")?;

        // The devices recovered below reach the guest at once, and a write the successor acknowledged before the predecessor commits would be
        // lost to a revival: hold every gate until COMMIT (`run_successor`).
        let held = ctx.coord.hold_gates();

        #[cfg(all(target_os = "linux", feature = "ublk"))]
        {
            // Collect (dev_id, export_name) pairs from the snapshot.
            let ids: Vec<(i32, String)> = ctx
                .exports
                .iter()
                .filter_map(|e| e.ublk_dev_id.map(|id| (id, e.name.clone())))
                .collect();

            if ids.is_empty() {
                tracing::info!("CRH: no ublk devices in handoff snapshot");
                return Ok(0);
            }

            tracing::info!(count = ids.len(), "CRH: successor takeover — recovering devices");

            // Strategy holds no per-export state; the coordinator owns
            // the UblkServer that does the actual recovery work.
            let recovered = ctx
                .coord
                .recover_handoff_devices(&ids, &held)
                .await
                .context("CRH successor takeover failed during recover_devices_by_id")?;

            let recovered = require_all_recovered(ids.len(), recovered)?;
            tracing::info!(recovered, total = ids.len(), "CRH: successor takeover complete");
            Ok(recovered)
        }
        #[cfg(not(all(target_os = "linux", feature = "ublk")))]
        {
            let _ = ctx;
            Ok(0)
        }
    }
}

/// Every device the snapshot listed, or the takeover fails before ALIVE (`handoff_phase::recover_verdict`): the predecessor then reaps this
/// successor and revives its own devices. A device left QUIESCED behind a reported success would serve nothing for good.
fn require_all_recovered(listed: usize, recovered: usize) -> Result<usize> {
    let missing = listed.saturating_sub(recovered);
    if recover_verdict(missing as u64) == Takeover::Refuse {
        anyhow::bail!("CRH successor takeover recovered {recovered} of {listed} devices");
    }
    Ok(recovered)
}

#[cfg(test)]
mod tests {
    use super::require_all_recovered;

    /// A successor that recovered fewer devices than the snapshot lists fails its takeover (no ALIVE), so the predecessor reaps it and revives;
    /// one that recovered them all proceeds (`mut_h_partial_recovery_serves`: the check lets a short recovery through).
    #[test]
    fn a_takeover_that_recovered_fewer_devices_than_listed_fails() {
        assert_eq!(require_all_recovered(3, 3).expect("every listed device recovered"), 3);
        for recovered in 0..3 {
            let err = require_all_recovered(3, recovered).expect_err("a short recovery is refused");
            assert!(err.to_string().contains(&format!("recovered {recovered} of 3")), "the error names what was recovered: {err}");
        }
    }

    /// The call itself, not only its helper (`successor_takeover` -> `require_all_recovered`): a snapshot that lists a ublk device the kernel
    /// does not have recovers none, so the takeover fails before ALIVE with every gate held. unswept (no registered leg yet) `mut_h_partial_recovery_serves`, and
    /// with the call removed (the takeover would return `Ok(0)`).
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    #[tokio::test]
    async fn successor_takeover_fails_when_a_listed_device_is_not_recovered() {
        use crate::block::router::ExportRouter;
        use crate::config::ExportConfig;
        use crate::handoff::protocol::ExportSnapshot;
        use crate::handoff::strategy::{CutoverStrategy, SuccessorTakeoverCtx};
        use std::sync::Arc;

        let store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let origin = ExportRouter::new_for_test_with_store(Arc::clone(&store)).await;
        let cfg = ExportConfig {
            name: "vol".into(),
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
        };
        origin.create_export(cfg, false, None, None).await.unwrap();
        origin.detach_export("vol").await.unwrap();
        let router = Arc::new(ExportRouter::new_for_test_with_store(store).await);
        let coord = Arc::new(crate::handoff::HandoffCoordinator::new(Arc::clone(&router)));
        let snap = ExportSnapshot {
            name: "vol".into(),
            pool: "vol".into(),
            size_bytes: (0.01 * 1_073_741_824.0) as u64,
            readonly: false,
            last_wal_seq: 0,
            ublk_dev_id: Some(1_000_000),
            generation: 0,
            lease_revision: 0,
        };
        assert!(coord.adopt_snapshot(std::slice::from_ref(&snap)).await.is_empty(), "the successor warms the volume");
        let mut ctx = SuccessorTakeoverCtx { coord, exports: vec![snap] };
        let err = super::CrhStrategy::default().successor_takeover(&mut ctx).await.expect_err("a device the kernel does not have is not recovered");
        assert!(err.to_string().contains("recovered 0 of 1"), "the takeover names what was recovered: {err}");
        assert!(router.get_handler("vol").await.unwrap().is_frozen(), "the failed takeover leaves the gate held");
    }
}
