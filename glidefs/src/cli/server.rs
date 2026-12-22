#![allow(clippy::cast_possible_wrap, clippy::cast_sign_loss, clippy::cast_possible_truncation)]
use crate::block::api::ApiServer;
use crate::block::cache::{BlockCache, FoyerBlockCache, FoyerCacheConfig};
use crate::block::router::ExportRouter;
use crate::block::server::NBDServer;
use crate::config::Settings;
use crate::parse_object_store::parse_url_opts;
use crate::task::spawn_named;
use anyhow::{Context, Result};
use std::path::PathBuf;
#[cfg(all(target_os = "linux", feature = "ublk"))]
use crate::spawn_gate::StdGated;
use std::sync::Arc;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

/// Outcome of [`build_router_only`] — the heavy-lifting startup phase
/// shared by `run_server` and `run_server_as_successor`.
pub struct BuiltRouter {
    pub router: Arc<ExportRouter>,
    pub settings: Settings,
    pub nbd_connection_limiter: Arc<Semaphore>,
    pub api_connection_limiter: Arc<Semaphore>,
}

/// Initialize the tracing subscriber. Idempotent — second call is a no-op.
fn init_tracing() {
    use tracing_subscriber::EnvFilter;
    let filter = EnvFilter::try_from_default_env().unwrap_or(EnvFilter::new("info"));

    #[cfg(feature = "tokio-console")]
    {
        use tracing_subscriber::prelude::*;
        let console_layer = console_subscriber::spawn();
        let _ = tracing_subscriber::registry()
            .with(console_layer)
            .with(
                tracing_subscriber::fmt::layer()
                    .with_writer(std::io::stderr)
                    .with_filter(filter),
            )
            .try_init();
    }

    #[cfg(not(feature = "tokio-console"))]
    {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_writer(std::io::stderr)
            .try_init();
    }
}

/// Prepare storage and the shared caches without opening any export WAL.
/// Cold starts recover from this node's maps. A successor must wait for
/// HELLO_ACK and use only that fenced set, even for static exports.
async fn prepare_router(config_path: PathBuf) -> Result<BuiltRouter> {
    let settings = Settings::from_file(&config_path)
        .with_context(|| format!("Failed to load config from {}", config_path.display()))?;

    let url = settings.storage.url.clone();
    let env_vars = settings.cloud_provider_env_vars();

    let (object_store, path_from_url) = parse_url_opts(
        &url.parse()?,
        env_vars.into_iter(),
        Some(settings.storage.connect_timeout()),
        Some(settings.storage.request_timeout()),
    )?;
    let object_store: Arc<dyn object_store::ObjectStore> = Arc::from(object_store);
    // S3's conditional DELETE: the head register, the bless claims and the sweeps all rely on it. A store without one is refused here, at startup.
    let cond_delete = crate::parse_object_store::s3_conditional_delete(
        &url.parse()?,
        settings.cloud_provider_env_vars().into_iter(),
        Some(settings.storage.connect_timeout()),
        Some(settings.storage.request_timeout()),
    )?
    .ok_or_else(|| anyhow::anyhow!("this store has no conditional DELETE: the server needs S3's `If-Match` DELETE"))?;

    let db_path = path_from_url.to_string();

    info!("Starting GlideFS NBD server with {} backend", object_store);
    info!("Storage path: {}", db_path);

    let cache_dir = settings.cache.dir.clone();
    info!("Cache directory: {}", cache_dir.display());

    std::fs::create_dir_all(&cache_dir)?;

    // Waits for storage rather than exiting: nothing here has touched kernel state
    // yet (see `wait_for_if_match_support`).
    crate::storage_compatibility::wait_for_if_match_support(
        &object_store,
        Some(&cond_delete as &dyn crate::metastore::CondDelete),
        // S3 Std packs are multipart objects: the completion must be create-only (DESIGN-v5.1 s3.4, C1-mp), or the daemon does not start.
        Some(&cond_delete as &dyn crate::metastore::CreateOnlyMultipart),
        &db_path,
        std::time::Duration::from_secs(1),
        std::time::Duration::from_secs(30),
    )
    .await?;

    // The one metadata store the data path uses: `[metastore]`, S3 Standard when absent. It must keep the contract (and, on DynamoDB, the table's
    // pairing and the before_grant gate) before anything is built on it; every pool's head register lives in it (`ContentStore::heads`).
    let metastore = crate::metastore::open(
        &settings.metastore.clone().unwrap_or_default(),
        &url.parse()?,
        settings.cloud_provider_env_vars(),
        Some(settings.storage.connect_timeout()),
        Some(settings.storage.request_timeout()),
    )
    .await?;
    crate::metastore::probe::startup(
        metastore.as_ref(),
        ".glidefs_probe",
        std::time::Duration::from_secs(1),
        std::time::Duration::from_secs(30),
    )
    .await?;

    let nbd_config = settings
        .servers
        .nbd
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("NBD server configuration is required"))?;

    // Shared clean block cache — foyer HybridCache with memory + SSD tiers.
    // O_DIRECT by default (bypass page cache so we don't double-cache or evict
    // co-resident tenants' RAM); degrades to buffered on filesystems that lack it.
    let memory_bytes = settings.cache.clean_cache_memory_bytes();
    let ssd_bytes = settings.cache.clean_cache_ssd_bytes();
    let direct = settings.cache.use_direct();
    let foyer_dir = cache_dir.join("foyer");
    info!(
        "Opening clean cache: {}MB memory (L1), {}GB SSD, direct={} at {}",
        memory_bytes / (1024 * 1024),
        ssd_bytes / (1024 * 1024 * 1024),
        direct,
        foyer_dir.display(),
    );
    let clean_cache: Arc<dyn BlockCache> = Arc::new(
        FoyerBlockCache::open(FoyerCacheConfig {
            memory_bytes,
            ssd_bytes,
            ssd_dir: foyer_dir,
            direct,
            io_uring: settings.cache.use_io_uring(),
        })
        .await
        .context("Failed to open foyer clean cache")?,
    );

    // Pack-index cache (same O_DIRECT policy + configurable tiers).
    let pack_index_cache = Arc::new(
        crate::block::pack_index_cache::PackIndexCache::open_with_sizes(
            &cache_dir,
            settings.cache.pack_index_memory_bytes(),
            settings.cache.pack_index_ssd_bytes(),
            direct,
            settings.cache.use_io_uring(),
        )
        .await
        .context("Failed to open pack index cache")?,
    );

    let router = Arc::new(
        ExportRouter::new(crate::block::router::RouterConfig {
            object_store: Arc::clone(&object_store),
            db_path,
            cache_dir,
            block_size: nbd_config.block_size(),
            clean_cache,
            pack_index_cache: Some(pack_index_cache),
            max_s3_uploads: nbd_config.max_s3_uploads(),
            max_s3_downloads: nbd_config.max_s3_downloads(),
            default_flush_threshold: nbd_config.flush_threshold(),
            ublk_nr_queues: settings.ublk_nr_queues(),
            ublk_max_devices: settings.ublk_max_devices(),
            nbd_dead_conn_timeout: nbd_config.nbd_dead_conn_timeout(),
            max_exports: nbd_config.max_exports(),
            base_cache_bytes: crate::block::base_cache::DEFAULT_BASE_CACHE_BYTES,
            profile: settings.profile.clone(),
        })
        .await
        .context("Failed to initialize export router")?
        .with_cond_delete(Some(Arc::new(cond_delete.clone())))
        .with_metastore(Arc::clone(&metastore)),
    );

    let nbd_connection_limiter = Arc::new(Semaphore::new(nbd_config.max_connections()));
    let api_connection_limiter = Arc::new(Semaphore::new(nbd_config.api_max_connections()));
    info!(
        "Connection budgets: NBD={}, API={}, exports max={}",
        nbd_config.max_connections(),
        nbd_config.api_max_connections(),
        nbd_config.max_exports(),
    );

    Ok(BuiltRouter {
        router,
        settings,
        nbd_connection_limiter,
        api_connection_limiter,
    })
}

/// Cold boot, including the supervisor for exports that failed to recover.
pub async fn build_router_only(config_path: PathBuf) -> Result<BuiltRouter> {
    let built = prepare_router(config_path).await?;
    let router = &built.router;
    let nbd_config = built.settings.servers.nbd.as_ref()
        .ok_or_else(|| anyhow::anyhow!("NBD server configuration is required"))?;

    // Recover only THIS node's working set — the exports it owns a device for
    // (per the local device maps and the pool each was attached at), not every head in the shared bucket.
    // Anything else attaches on demand by name (resolve-by-name).
    info!("Recovering this node's exports from local device map...");
    // Per export (`export_lifecycle::boot_fate`): an export whose recovery failed, or whose static definition could not be saved, is not served;
    // it is recorded with its typed error (410 lost lineage, 503 otherwise) and retried below, and every other export serves.
    let mut recovered = 0usize;
    let discovered_count = match router.discover_local_exports().await {
        Ok(local) => {
            use futures::stream::{self, StreamExt};
            let discovered = local.configs;
            for (name, message) in local.load_failed {
                router.withhold_unreadable(&name, message);
            }
            if local.map_unreadable > 0 {
                warn!("{} local device map(s) unreadable: exports they list cannot be recovered until the map is readable", local.map_unreadable);
            }
            let total = discovered.len();
            info!("Found {} local export(s), recovering in parallel...", total);

            let fates: Vec<glidefs_kernels::export_lifecycle::Fate> = stream::iter(discovered)
                .map(|config| {
                    let router = Arc::clone(router);
                    async move { router.boot_recover(config).await }
                })
                .buffer_unordered(16)
                .collect()
                .await;
            let count = fates.iter().filter(|f| **f == glidefs_kernels::export_lifecycle::Fate::Serve).count();
            info!("Discovered {}/{} export(s) from S3", count, total);

            count
        }
        Err(e) => {
            warn!("Failed to discover this node's exports: {}", e);
            0
        }
    };
    recovered += discovered_count;

    // Load static exports from config.
    let exports = nbd_config.get_exports();
    // A node with no static and no discovered export is valid: exports are created through the API.

    {
        use futures::stream::{self, StreamExt};
        let fates: Vec<glidefs_kernels::export_lifecycle::Fate> = stream::iter(exports)
            .map(|config| {
                let router = Arc::clone(router);
                async move {
                    info!("Loading static export '{}' ({}GB)", config.name, config.size_gb);
                    router.boot_recover(config).await
                }
            })
            .buffer_unordered(16)
            .collect()
            .await;
        recovered += fates.iter().filter(|f| **f == glidefs_kernels::export_lifecycle::Fate::Serve).count();
    }
    // Every re-opened writer's restamp, concurrently and under one bound, before anything serves them.
    router.await_restamps(None).await;
    info!("{} export(s) serving, {} withheld", recovered, router.withheld_count());

    // FA-supervisor-retry: a withheld export is attempted again on a timer until it serves.
    if router.withheld_count() > 0 {
        let router = Arc::clone(router);
        tokio::spawn(async move {
            while router.withheld_count() > 0 {
                tokio::time::sleep(std::time::Duration::from_secs(30)).await;
                let _set = router.export_set_changing().await;
                router.retry_withheld().await;
            }
        });
    }

    // Prefetch chunk metadata from S3.
    {
        let prefetched = router.prefetch_chunk_metas().await;
        if prefetched > 0 {
            info!("Prefetched {} chunk meta(s) from S3", prefetched);
        }
    }

    Ok(built)
}

pub async fn run_server(config_path: PathBuf) -> Result<()> {
    init_tracing();

    // Idempotently install the udev rule that applies safe block-layer
    // tunables (scheduler=none, wbt_lat_usec=0, ...) during the
    // kernel's `add_disk` KOBJ_ADD uevent. Doing this at daemon
    // startup means operators don't have to ship the rule out-of-band
    // (ansible, packer, etc.) — the daemon ensures it's present.
    // Affects only future device creations; existing devices keep
    // whatever scheduler they were registered with. Idempotent: only
    // writes the file + reloads udev if content differs from what's
    // already on disk.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    install_ublk_udev_rule();

    let built = build_router_only(config_path.clone()).await?;

    // Recover QUIESCED ublk devices from a previous daemon crash.
    // Must happen after all exports are created so handlers exist for matching.
    // Successor-mode entry does its own handoff-based recovery and skips this.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    {
        let recovered = built.router.recover_ublk_devices().await;
        if recovered > 0 {
            info!("Recovered {} QUIESCED ublk device(s)", recovered);
        }
    }

    serve_with_router(built, config_path).await
}

/// Content of the ublk udev rule, embedded at compile time so the
/// binary is the source of truth and operators don't need to ship a
/// file out-of-band.
///
/// See `deploy/udev/99-glidefs-ublk.rules` for the canonical version
/// (the two MUST stay in sync — `include_str!` enforces that).
#[cfg(all(target_os = "linux", feature = "ublk"))]
const UBLK_UDEV_RULE: &str =
    include_str!("../../../deploy/udev/99-glidefs-ublk.rules");

#[cfg(all(target_os = "linux", feature = "ublk"))]
const UBLK_UDEV_RULE_PATH: &str = "/etc/udev/rules.d/99-glidefs-ublk.rules";

/// Write the udev rule to /etc/udev/rules.d and reload udev — but only
/// if the file's contents differ. Logs and continues on failure: if we
/// can't install the rule (read-only fs, no permission, no udev) the
/// daemon should still come up; block devices will just run with their
/// kernel defaults until an operator intervenes.
#[cfg(all(target_os = "linux", feature = "ublk"))]
fn install_ublk_udev_rule() {
    let path = std::path::Path::new(UBLK_UDEV_RULE_PATH);
    let needs_write = match std::fs::read_to_string(path) {
        Ok(existing) => existing != UBLK_UDEV_RULE,
        Err(_) => true,
    };
    if !needs_write {
        return;
    }
    if let Err(e) = std::fs::write(path, UBLK_UDEV_RULE) {
        warn!(
            path = %path.display(),
            error = %e,
            "could not install ublk udev rule — block devices will run with \
             kernel default scheduler/wbt (functional but suboptimal)"
        );
        return;
    }
    info!("installed udev rule at {}", path.display());
    // Tell udev to pick it up. If this fails the rule still applies to
    // any new device added after udev's next periodic rescan, so a
    // failure here is non-fatal.
    match std::process::Command::new("udevadm")
        .args(["control", "--reload-rules"])
        .output_gated()
    {
        Ok(out) if out.status.success() => {}
        Ok(out) => warn!(
            stderr = %String::from_utf8_lossy(&out.stderr),
            "udevadm control --reload-rules exited non-zero"
        ),
        Err(e) => warn!(error = %e, "could not invoke udevadm"),
    }
}

/// Listener-binding + signal-loop portion of daemon lifecycle. Shared
/// between `run_server` (cold-start path) and `run_server_as_successor`
/// (handoff path).
///
/// On entry: `built.router` has all exports created and (for cold-start)
/// any QUIESCED ublk devices already recovered. This function registers
/// any remaining kernel devices, binds listeners, and enters the signal
/// loop until shutdown.
async fn serve_with_router(built: BuiltRouter, config_path: PathBuf) -> Result<()> {
    serve_with_router_inner(built, config_path, None).await
}

async fn serve_with_router_with_inherited_fds(
    built: BuiltRouter,
    config_path: PathBuf,
    inherited_fds: crate::handoff::listener_registry::InheritedFds,
) -> Result<()> {
    let wrapped = std::sync::Arc::new(parking_lot::Mutex::new(inherited_fds));
    serve_with_router_inner(built, config_path, Some(wrapped)).await
}

async fn serve_with_router_inner(
    built: BuiltRouter,
    config_path: PathBuf,
    inherited_fds: Option<std::sync::Arc<parking_lot::Mutex<crate::handoff::listener_registry::InheritedFds>>>,
) -> Result<()> {
    let BuiltRouter {
        router,
        settings,
        nbd_connection_limiter,
        api_connection_limiter,
    } = built;

    // A cleanup the store would not take after its retries (a create's unwind, a purge) is owed: replayed here until it lands.
    {
        let router = Arc::clone(&router);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(30)).await;
                router.settle_owed().await;
            }
        });
    }

    let nbd_config = settings
        .servers
        .nbd
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("NBD server configuration is required"))?;

    let shutdown = CancellationToken::new();

    // Register kernel block devices for exports that don't already have one.
    // Recovered ublk devices are already registered, so they'll be skipped.
    // Parallel so 1000-device cold-start doesn't serialize behind ublk control
    // ioctls — each registration is independent.
    #[cfg(target_os = "linux")]
    {
        use futures::stream::{FuturesUnordered, StreamExt};
        const REGISTER_CONCURRENCY: usize = 16;

        let mut to_register = Vec::new();
        for export in router.list_exports().await {
            if router.get_device_path(&export.name).await.is_some() {
                continue;
            }
            to_register.push((export.name, export.transport));
        }

        let router_clone = Arc::clone(&router);
        let register_one = move |name: String, transport: String| {
            let router = Arc::clone(&router_clone);
            Box::pin(async move {
                let res = router.register_device(&name, &transport).await;
                (name, res)
            })
                as std::pin::Pin<
                    Box<dyn std::future::Future<Output = (String, Result<(), _>)> + Send>,
                >
        };

        let mut pending = FuturesUnordered::new();
        let mut iter = to_register.into_iter();
        for _ in 0..REGISTER_CONCURRENCY {
            if let Some((name, transport)) = iter.next() {
                pending.push(register_one(name, transport));
            }
        }
        while let Some((name, res)) = pending.next().await {
            if let Err(e) = res {
                warn!("Failed to register device for '{}': {}", name, e);
            }
            if let Some((next_name, next_transport)) = iter.next() {
                pending.push(register_one(next_name, next_transport));
            }
        }
    }

    let mut handles = Vec::new();

    // Background scrubber: verifies cached blocks by re-hashing.
    {
        use crate::block::scrubber::{RouterHashSource, ScrubberConfig, scrubber};

        let bps = nbd_config.scrubber_blocks_per_second();
        if bps > 0 {
            info!("Starting background scrubber ({} blocks/sec)", bps);
            let hash_source: Arc<dyn crate::block::scrubber::HashSource> =
                Arc::new(RouterHashSource::new(Arc::clone(&router)));
            let clean_cache = Arc::clone(router.clean_cache());
            let metrics = Arc::clone(router.scrubber_metrics());
            let shutdown_clone = shutdown.clone();
            handles.push(spawn_named("scrubber", async move {
                scrubber(
                    clean_cache,
                    hash_source,
                    ScrubberConfig {
                        blocks_per_second: bps,
                    },
                    metrics,
                    shutdown_clone,
                )
                .await;
                Ok(())
            }));
        }
    }

    // Start SSD capacity monitor (backpressure)
    {
        use crate::block::capacity_monitor::{CapacityConfig, capacity_monitor};
        info!("Starting SSD capacity monitor");
        let router_clone = Arc::clone(&router);
        let shutdown_clone = shutdown.clone();
        handles.push(spawn_named("capacity-monitor", async move {
            capacity_monitor(router_clone, CapacityConfig::default(), shutdown_clone).await;
            Ok(())
        }));
    }

    // Start NBD TCP servers
    if let Some(addresses) = &nbd_config.addresses {
        for addr in addresses {
            info!("Starting NBD server on {}", addr);
            let mut nbd_server = NBDServer::new_tcp_with_limiter(
                Arc::clone(&router),
                *addr,
                Arc::clone(&nbd_connection_limiter),
            )
            .with_listener_registry(router.listener_registry.clone());
            // If we inherited a TCP listener fd from a handoff
            // predecessor for this address, hand it to the server so
            // it skips bind() and reuses the predecessor's socket —
            // existing TCP clients see no disconnection.
            if let Some(ref fds) = inherited_fds {
                let kind = crate::handoff::listener_registry::ListenerKind::NbdTcp(addr.to_string());
                if let Some(fd) = fds.lock().take(&kind) {
                    nbd_server = nbd_server.with_inherited_listener(fd);
                }
            }
            let shutdown_clone = shutdown.clone();
            handles.push(spawn_named("nbd-tcp", async move {
                nbd_server.start(shutdown_clone).await
            }));
        }
    }

    // Start NBD Unix socket server
    if let Some(socket_path) = nbd_config.unix_socket.as_ref() {
        info!(
            "Starting NBD server on Unix socket {}",
            socket_path.display()
        );
        let mut nbd_server = NBDServer::new_unix_with_limiter(
            Arc::clone(&router),
            socket_path,
            Arc::clone(&nbd_connection_limiter),
        )
        .with_listener_registry(router.listener_registry.clone());
        if let Some(ref fds) = inherited_fds {
            let kind = crate::handoff::listener_registry::ListenerKind::NbdUnix;
            if let Some(fd) = fds.lock().take(&kind) {
                nbd_server = nbd_server.with_inherited_listener(fd);
            }
        }
        let shutdown_clone = shutdown.clone();
        handles.push(spawn_named("nbd-unix", async move {
            nbd_server.start(shutdown_clone).await
        }));
    }

    // Start HTTP API server
    if let Some(api_addr) = nbd_config.api_address {
        info!("Starting HTTP API server on {}", api_addr);
        let mut api_server = ApiServer::new_with_limiter(
            Arc::clone(&router),
            api_addr,
            Arc::clone(&api_connection_limiter),
        )
        .with_listener_registry(router.listener_registry.clone());
        if let Some(ref fds) = inherited_fds {
            let kind = crate::handoff::listener_registry::ListenerKind::HttpApi;
            if let Some(fd) = fds.lock().take(&kind) {
                api_server = api_server.with_inherited_listener(fd);
            }
        }
        let shutdown_clone = shutdown.clone();
        handles.push(spawn_named("http-api", async move {
            api_server.start(shutdown_clone).await
        }));
    }

    if handles.is_empty() {
        return Err(anyhow::anyhow!(
            "No servers started. Configure at least one of: addresses, unix_socket, or api_address"
        ));
    }

    info!("GlideFS ready. Available exports:");
    // Tell systemd we're ready (Type=notify). No-op when not running
    // under systemd ($NOTIFY_SOCKET unset).
    crate::sd_notify::notify_ready();
    for export in router.list_exports().await {
        let device_info = export
            .device
            .as_ref()
            .map(|p| format!(", device={}", p.display()))
            .unwrap_or_default();
        info!(
            "  - {} ({}GB, {}, transport={}{})",
            export.name,
            export.size / 1_073_741_824,
            if export.readonly {
                "readonly"
            } else {
                "read-write"
            },
            export.transport,
            device_info,
        );
    }
    info!("Send SIGUSR1 to drain all exports to S3 (without exiting)");
    info!("Send SIGTERM to drain + exit (kernel ublk devices stay QUIESCED for next daemon)");

    // Set up signal handlers.
    //
    // **M6.2 (post-incident fix)**: SIGTERM now always drains to S3
    // before exiting — the previous "SIGUSR1 required for clean
    // drain, SIGTERM alone = destructive teardown" pattern was the
    // root cause of the M0/M1 deploy deadlock (`systemctl restart`
    // delivers SIGTERM directly, the daemon's destructive path called
    // `kill_dev` while VMs were writing, kernel deadlocked).
    //
    // SIGUSR1 still exists as a "drain-without-exit" signal for
    // operator-driven flushes during node maintenance.
    //
    // Both signals are now safe-by-default: even if a destructive
    // path slipped through, the M6.1 ublk shutdown no longer calls
    // `kill_dev` on the hot path — the kernel auto-quiesces via
    // `UBLK_F_USER_RECOVERY` and the next daemon recovers.
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let mut sigusr1 =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::user_defined1())?;
    let mut sighup =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())?;

    // Set to true when a successful handoff completes; the signal loop
    // breaks and the daemon proceeds to shutdown.
    let mut handoff_succeeded = false;
    // Set when a handoff failed past the freeze and this daemon cannot serve: it exits non-zero.
    let mut not_served: Option<String> = None;
    // Mutex to ensure only one handoff runs at a time.
    let handoff_in_progress = Arc::new(tokio::sync::Mutex::new(()));

    // Spawn the handoff control socket listener for `glidefs handoff`
    // CLI invocations. mpsc carries (dry_run, reply): dry_run tells the
    // signal loop which mode to launch; reply carries the outcome back to the
    // waiting CLI.
    let (ctrl_tx, mut ctrl_rx) = tokio::sync::mpsc::channel::<CtlRequest>(1);
    let ctrl_socket_path =
        std::path::PathBuf::from(crate::handoff::DEFAULT_HANDOFF_CTL_SOCKET);
    {
        let p = ctrl_socket_path.clone();
        tokio::spawn(run_handoff_control_socket_counted(p, ctrl_tx, &crate::failloud::HANDOFF_CTL_FAILURES));
    }

    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                info!("Received SIGINT, initiating graceful shutdown...");
                break;
            }
            _ = sigterm.recv() => {
                info!("Received SIGTERM, initiating graceful shutdown...");
                break;
            }
            _ = sigusr1.recv() => {
                info!("Received SIGUSR1, draining all exports to S3 (no exit)...");
                let failed = router.drain_all().await;
                if failed.is_empty() {
                    info!("Drain complete — all exports synced to S3.");
                } else {
                    tracing::error!(failed = ?failed, "Drain incomplete - {} export(s) failed", failed.len());
                }
            }
            _ = sighup.recv() => {
                let Ok(_guard) = handoff_in_progress.clone().try_lock_owned() else {
                    warn!("SIGHUP received but a handoff is already in flight; ignoring");
                    continue;
                };
                info!("Received SIGHUP, initiating graceful handoff...");
                if dispatch_handoff(&router, &config_path, false, &mut handoff_succeeded, &mut not_served).await.0 {
                    break;
                }
                drop(_guard);
            }
            ctrl = ctrl_rx.recv() => {
                let Some(request) = ctrl else {
                    warn!("handoff control socket channel closed");
                    continue;
                };
                let exit = serve_ctl_request(request, &handoff_in_progress, |dry_run| {
                    dispatch_handoff(&router, &config_path, dry_run, &mut handoff_succeeded, &mut not_served)
                })
                .await;
                if exit {
                    break;
                }
            }
        }
    }
    let shutdown_timeout = nbd_config.shutdown_timeout();
    // Connections already accepted stay served until the process ends: from here they answer as a stopping daemon.
    router.begin_stop();
    info!("Cancelling all servers...");
    shutdown.cancel();

    // Taken before the drain, which removes each export from the router as it begins.
    let caches = router.caches();
    let shutdown_result = match tokio::time::timeout(shutdown_timeout, async {
        info!("Waiting for servers to exit...");
        for handle in handles {
            match handle.await {
                Ok(_) => {}
                Err(join_err) if join_err.is_panic() => {
                    // A server task panicked. During an unexpected shutdown
                    // this is the root cause — surface it instead of dropping
                    // it on the floor.
                    fail_server_task(&join_err);
                }
                Err(join_err) => {
                    // Cancelled (expected during shutdown) — log at debug.
                    tracing::debug!(error = %join_err, "server task join error during shutdown");
                }
            }
        }

        if not_served.is_some() {
            // The gates are cut: a drain would wait on the cut flush gate, and the successor may own the state.
            warn!("Not-serving shutdown: skipping S3 drain");
            Ok::<(), crate::block::router::RouterError>(())
        } else if handoff_succeeded {
            // Handoff path: successor inherits every export's state
            // (including any dirty blocks the predecessor hadn't yet
            // flushed). Draining here is redundant — it would re-upload
            // bytes the successor already knows about — and on backends
            // that don't support all S3 operations (e.g., LocalFilesystem
            // for testing) can hang indefinitely. The predecessor's
            // `freeze_all()` already fsynced WALs before the cutover, so
            // disk state is durable.
            info!("Handoff-succeeded shutdown: skipping S3 drain (successor owns state)");
            Ok::<(), crate::block::router::RouterError>(())
        } else {
            // M6.1: do NOT call `router.shutdown_devices()` (kill_dev on
            // every device). The ublk path leaves devices QUIESCED for
            // the next daemon to recover; NBD's `dead_conn_timeout`
            // covers its hot-reload case. `router.shutdown` below drains
            // dirty write_caches to S3 cleanly.
            info!("Final drain before shutdown...");
            router.shutdown().await
        }
    })
    .await
    {
        Ok(Ok(())) => Ok(()),
        Ok(Err(e)) => {
            tracing::error!("Shutdown drain failed: {}", e);
            Err(anyhow::anyhow!(e))
        }
        Err(_) => {
            let msg = format!(
                "Shutdown timed out after {}s, exiting with possible dirty blocks",
                shutdown_timeout.as_secs()
            );
            warn!("{}", msg);
            let left = sync_left_behind(caches).await;
            Err(anyhow::anyhow!("{msg}{left}"))
        }
    };

    // Aborts spawned by dropped multipart uploads: bounded wait; any left are counted and logged.
    crate::block::pack::drain_drop_aborts(std::time::Duration::from_secs(10)).await;

    info!("Shutdown complete");
    if let Some(reason) = not_served {
        return Err(anyhow::anyhow!("handoff failed and the daemon is not serving its devices: {reason}"));
    }
    shutdown_result
}

/// A stop whose drain ran out of time: one local FLUSH of each export, so what the drain left survives a power cut too (a restart in this
/// boot keeps it either way). Returns what is left and whether it was synced, by export, for the error the stop ends with.
async fn sync_left_behind(caches: Vec<(String, Arc<crate::block::write_cache::WriteCache<crate::block::state::Active>>)>) -> String {
    let flushes = caches.into_iter().map(|(name, cache)| async move {
        let (dirty, syncing) = (cache.dirty_block_count(), cache.syncing_block_count());
        let flushed = crate::task::spawn_blocking_named("shutdown-flush", move || cache.flush()).await;
        match flushed {
            Ok(Ok(())) if (dirty, syncing) == (0, 0) => String::new(),
            Ok(Ok(())) => format!("; {name}: {dirty} dirty and {syncing} syncing blocks left on local disk, synced"),
            Ok(Err(e)) => format!("; {name}: {dirty} dirty and {syncing} syncing blocks left on local disk, NOT synced: {e}"),
            Err(e) => format!("; {name}: {dirty} dirty and {syncing} syncing blocks left on local disk, NOT synced: {e}"),
        }
    });
    match tokio::time::timeout(std::time::Duration::from_secs(30), futures::future::join_all(flushes)).await {
        Ok(left) => left.concat(),
        Err(elapsed) => format!("; the local flush of what the drain left did not finish in 30s: {elapsed}"),
    }
}

/// Drive the predecessor side of a graceful handoff.
///
/// This is the SIGHUP / `glidefs handoff` entry point. It blocks until
/// the handoff completes (success, abort, or revival) — the caller is
/// the signal-loop task in `run_server`.
async fn run_predecessor_handoff(
    router: Arc<ExportRouter>,
    config_path: PathBuf,
) -> Result<crate::handoff::HandoffOutcome> {
    run_predecessor_handoff_with_opts(router, config_path, false).await
}

/// Run a handoff and update the `handoff_succeeded` flag if it
/// succeeded. Returns `(break_loop, result)`: `break_loop` is `true` when a
/// real handoff succeeded and we exit (a dry-run completion keeps serving);
/// `result` is what `glidefs handoff` reports: `Ok` when the handoff (or dry
/// run) did what was asked, `Err(reason)` when it aborted or failed.
async fn dispatch_handoff(
    router: &Arc<ExportRouter>,
    config_path: &PathBuf,
    dry_run: bool,
    handoff_succeeded: &mut bool,
    not_served: &mut Option<String>,
) -> (bool, std::result::Result<(), String>) {
    use crate::handoff::HandoffOutcome;
    let router = Arc::clone(router);
    let cfg = config_path.clone();
    let (cutover, result) = match run_predecessor_handoff_with_opts(router, cfg, dry_run).await {
        Ok(outcome) => {
            tracing::info!(?outcome, dry_run, "handoff complete");
            let mut cutover = !dry_run && matches!(outcome, HandoffOutcome::Succeeded { .. });
            if cutover {
                info!("handoff succeeded — predecessor exiting to release listener fds");
                *handoff_succeeded = true;
            }
            if let HandoffOutcome::NotServed { reason, .. } = &outcome {
                // The gates are cut and the successor may be replaying: this process serves nothing and must not claim to. Exit non-zero
                // (no drain: the flush gate is cut) so the supervisor and the operator see it.
                tracing::error!(%reason, "handoff failed and this daemon is NOT serving its devices; exiting for operator action");
                *not_served = Some(reason.clone());
                cutover = true;
            }
            // Otherwise: DryRunPassed, Aborted or Revived — keep serving.
            let result = match outcome {
                HandoffOutcome::Succeeded { .. } | HandoffOutcome::DryRunPassed { .. } => Ok(()),
                HandoffOutcome::Aborted { reason, .. } => Err(reason),
                HandoffOutcome::RevivedFromFailedHandoff { .. } => Err(
                    "successor failed after cutover; predecessor revived its devices and is serving"
                        .into(),
                ),
                HandoffOutcome::NotServed { reason, .. } => Err(format!(
                    "the handoff failed and the daemon is NOT serving its devices (operator action needed): {reason}"
                )),
            };
            (cutover, result)
        }
        Err(e) => {
            // Every `Err` is from before the freeze (a failure past it is an `Aborted`, `Revived` or `NotServed` outcome): the gates were
            // never closed, so the predecessor is serving.
            tracing::error!(error = %e, dry_run, "handoff failed before the freeze; predecessor continues serving");
            (false, Err(format!("{e:#}")))
        }
    };

    if !cutover {
        // **Clear systemd's `reloading` state.** `run_predecessor` sends
        // `sd_notify(RELOADING=1)` as soon as it accepts the successor's
        // HELLO, but only the cutover path clears it — via
        // `notify_handoff_to`, which moves MainPID and re-asserts READY.
        // Every other outcome (abort, revive, dry-run, or an `Err` out of
        // the state machine) leaves the unit stuck in
        // `ActiveState=reloading` even though this process is healthy and
        // still serving every export.
        //
        // systemd resolves that stall by SIGKILLing us at
        // `TimeoutStartSec` (600s in the shipped unit) and cold-restarting
        // the service. Cold start re-derives exports from the local device
        // map plus each export's pool record and head, so an export that isn't
        // in the store is dropped outright — along with the guest whose
        // block device it backed. Without this line, a deliberately safe,
        // non-destructive abort escalates into an outage ten minutes later.
        //
        // READY=1 is idempotent: harmless when we never reached RELOADING
        // (aborts before HELLO), and a no-op when the daemon isn't running
        // under systemd at all ($NOTIFY_SOCKET unset).
        crate::sd_notify::notify_ready();
    }

    (cutover, result)
}

/// One `glidefs handoff` request from the control socket to the signal loop.
struct CtlRequest {
    dry_run: bool,
    /// The outcome, for the CLI that is waiting on it, with the channel on which the connection task reports that it wrote the verdict.
    reply: tokio::sync::oneshot::Sender<(std::result::Result<(), String>, tokio::sync::oneshot::Sender<()>)>,
}

/// One control-socket handoff request, as the signal loop serves it: refuse it while another handoff runs, otherwise run `dispatch` and
/// give the CLI its verdict. Returns whether the daemon exits (a handoff that cut over, or failed without serving): the verdict is then
/// written before this returns, since the process exits right after.
async fn serve_ctl_request<F, Fut>(request: CtlRequest, in_progress: &Arc<tokio::sync::Mutex<()>>, dispatch: F) -> bool
where
    F: FnOnce(bool) -> Fut,
    Fut: std::future::Future<Output = (bool, std::result::Result<(), String>)>,
{
    let CtlRequest { dry_run, reply } = request;
    let Ok(_guard) = in_progress.clone().try_lock_owned() else {
        warn!("control-socket handoff request but one already in flight; ignoring");
        reply_ctl(reply, Err("a handoff is already in flight".into()), false).await;
        return false;
    };
    info!(dry_run, "Received control-socket handoff request");
    let (exit, result) = dispatch(dry_run).await;
    reply_ctl(reply, result, exit).await;
    exit
}

/// Give the waiting CLI its verdict. With `exiting`, wait until the connection task has written it: the process exits right after a
/// successful handoff, and a verdict still queued on that task is lost, so the CLI would report "closed the control socket without an
/// outcome" for a handoff that succeeded. The wait ends when the task acknowledges or drops the acknowledgement (a task that is gone
/// cannot be waited on); a write to a CLI that hung up fails at once, so it never blocks the exit.
async fn reply_ctl(reply: tokio::sync::oneshot::Sender<(std::result::Result<(), String>, tokio::sync::oneshot::Sender<()>)>, result: std::result::Result<(), String>, exiting: bool) {
    let (written_tx, written_rx) = tokio::sync::oneshot::channel();
    if reply.send((result, written_tx)).is_ok() && exiting {
        let _ = written_rx.await;
    }
}

async fn run_predecessor_handoff_with_opts(
    router: Arc<ExportRouter>,
    config_path: PathBuf,
    dry_run: bool,
) -> Result<crate::handoff::HandoffOutcome> {
    let socket_path = std::path::PathBuf::from(crate::handoff::DEFAULT_HANDOFF_SOCKET);
    let successor_binary = successor_binary_path()
        .context("resolving current binary path for successor exec")?;
    let timeouts = crate::handoff::HandoffTimeouts::default();
    let coord = Arc::new(crate::handoff::HandoffCoordinator::new(router));
    crate::handoff::run_predecessor(
        coord,
        &socket_path,
        &successor_binary,
        &config_path,
        timeouts,
        dry_run,
    )
    .await
}

/// Resolve the path to use when fork+exec'ing the successor binary.
///
/// Prefers argv[0] when it's an absolute path that still exists — this
/// is the case under systemd (`ExecStart=/usr/local/bin/glidefs ...`)
/// and survives the binary being atomically replaced in place. After
/// `install`/`mv` swaps the inode at `/usr/local/bin/glidefs`,
/// `std::env::current_exe()` (which resolves via `/proc/self/exe`)
/// reports the path with a ` (deleted)` suffix because it still
/// references the now-unlinked old inode; fork+exec on that path
/// fails with ETXTBSY. The path *string* `/usr/local/bin/glidefs`
/// itself still resolves to the new binary, which is what we want.
///
/// Falls back to `current_exe()` (with the ` (deleted)` suffix
/// stripped) when argv[0] is relative, missing, or doesn't exist —
/// e.g., manual invocations or test harnesses where argv[0] isn't a
/// useful absolute path.
fn successor_binary_path() -> Result<PathBuf> {
    if let Some(argv0) = std::env::args_os().next() {
        let p = PathBuf::from(&argv0);
        if p.is_absolute() && p.exists() {
            return Ok(p);
        }
    }
    let exe = std::env::current_exe()?;
    let s = exe.to_string_lossy();
    let stripped = s.strip_suffix(" (deleted)").unwrap_or(&s);
    Ok(PathBuf::from(stripped))
}

/// Successor-mode entry: cold-start the router (WARMING — happens while
/// the predecessor still serves I/O), drive the handoff state machine to
/// take over from the predecessor, then enter the normal serving loop.
///
/// Called from `main.rs` when argv contains `--handoff-from <socket>`.
pub async fn run_server_as_successor(socket_path: PathBuf) -> Result<()> {
    init_tracing();

    // Mark this process as a handoff successor BEFORE any WriteCache
    // construction. CacheInner reads this and starts in passive mode
    // (handoff_phase=Warming, flush_scheduler can't truncate WAL or
    // rotate the data file until we clear the flag after takeover).
    crate::block::write_cache::set_successor_passive(true);

    info!(socket = %socket_path.display(), "starting in successor mode");

    // Same idempotent install as the cold-start path. The cold-start
    // call in `run_server` doesn't fire on rolling deploys, so without
    // this any new ublk devices created by the successor would come up
    // with default tunables (mq-deadline, wbt 2ms, kernel readahead) —
    // a silent regression on every handoff.
    #[cfg(all(target_os = "linux", feature = "ublk"))]
    install_ublk_udev_rule();

    // The predecessor passes `--config <path>` to us. Sniff it from argv
    // without invoking clap (clap doesn't know about `--handoff-from`).
    let config_path = crate::handoff::successor::config_arg().ok_or_else(|| {
        anyhow::anyhow!(
            "successor mode requires --config <path> in argv (predecessor should forward it)"
        )
    })?;

    info!(config = %config_path.display(), "successor: WARMING with config");

    // Pre-HELLO the predecessor may still purge or resize any volume.
    // Opening even a passive WAL here would pin the second lock slot.
    let built = prepare_router(config_path.clone()).await?;
    let coord = Arc::new(crate::handoff::HandoffCoordinator::new(Arc::clone(&built.router)));

    crate::handoff::fault::pause("s_pause_in_warming").await;

    // Drive the handoff protocol. After this returns, our router owns
    // every device the predecessor used to own.
    let timeouts = crate::handoff::HandoffTimeouts::default();
    let takeover = crate::handoff::run_successor(
        &socket_path,
        Arc::clone(&coord),
        timeouts,
    )
    .await
    .context("handoff successor takeover failed")?;

    info!(
        inherited_listeners = takeover.inherited_fds.len(),
        "successor: takeover complete, entering serve loop"
    );

    // Predecessor has fully exited (takeover wouldn't return ALIVE
    // otherwise). Resume per-export checkpoint truncation — we now
    // own the WAL exclusively.
    coord
        .reopen_caches_after_commit(&takeover.go_ahead)
        .await;
    // Caches created from now on (new exports) must be born Idle, or they never flush.
    crate::block::write_cache::set_successor_passive(false);

    // If the predecessor passed its listener fds via SCM_RIGHTS in
    // the HelloAck, we adopt them directly — no bind, no port
    // contention with the still-exiting predecessor process.
    if !takeover.inherited_fds.is_empty() {
        return serve_with_router_with_inherited_fds(
            built,
            config_path,
            takeover.inherited_fds,
        )
        .await;
    }

    // Fallback (no inherited fds): wait briefly for the predecessor
    // to release its listener fds. Predecessor's signal loop breaks
    // on successful handoff and drops listeners as part of shutdown;
    // this typically takes tens of ms.
    //
    // Poll-with-retry on bind rather than fixed sleep: faster on the
    // common case (~30ms predecessor exit), bounded by the overall
    // serve_with_router timeout.
    let api_port = built
        .settings
        .servers
        .nbd
        .as_ref()
        .and_then(|n| n.api_address.map(|a| a.port()));
    if let Some(port) = api_port {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let mut delay = std::time::Duration::from_millis(5);
        loop {
            // Try to bind the API port to see if it's free yet.
            match std::net::TcpListener::bind(("127.0.0.1", port)) {
                Ok(l) => {
                    drop(l);
                    break;
                }
                Err(_) if std::time::Instant::now() < deadline => {
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(std::time::Duration::from_millis(50));
                }
                Err(e) => {
                    warn!(error = %e, "successor: API port still in use after 5s; binding anyway");
                    break;
                }
            }
        }
    }

    serve_with_router(built, config_path).await
}

/// A server task that panicked: counted with every other panic (`task::record_panic`) and logged at ERROR.
fn fail_server_task(join_err: &tokio::task::JoinError) {
    crate::task::record_panic();
    error!(error = %join_err, "server task panicked");
}

/// [`run_handoff_control_socket`], counting its exit.
async fn run_handoff_control_socket_counted(
    socket_path: PathBuf,
    trigger: tokio::sync::mpsc::Sender<CtlRequest>,
    failures: &std::sync::atomic::AtomicU64,
) {
    if let Err(e) = run_handoff_control_socket(socket_path, trigger).await {
        if !cfg!(feature = "mut_handoff_ctl_failure_uncounted") {
            failures.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        error!(error = %e, "handoff control socket listener exited: no handoff can be requested of this daemon");
    }
}

/// Background task: accept connections on the handoff control socket
/// and turn each one into a handoff trigger via the mpsc channel.
/// Carried payload: `bool` — true = dry-run, false = real handoff.
///
/// Wire protocol is one byte each way (see `crate::cli::handoff_cmd::wire`).
async fn run_handoff_control_socket(
    socket_path: PathBuf,
    trigger: tokio::sync::mpsc::Sender<CtlRequest>,
) -> Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::UnixListener;

    let _ = std::fs::remove_file(&socket_path);
    if let Some(parent) = socket_path.parent() {
        std::fs::create_dir_all(parent).ok();
    }
    let listener = UnixListener::bind(&socket_path)
        .with_context(|| format!("binding handoff control socket {}", socket_path.display()))?;
    info!(socket = %socket_path.display(), "handoff control socket listening");

    loop {
        let (mut stream, _) = match listener.accept().await {
            Ok(s) => s,
            Err(e) => {
                warn!(error = %e, "handoff control socket accept failed");
                continue;
            }
        };

        let trigger = trigger.clone();
        tokio::spawn(async move {
            let mut req = [0u8; 1];
            if stream.read_exact(&mut req).await.is_err() {
                return;
            }
            let dry_run = match req[0] {
                crate::cli::handoff_cmd::wire::REQUEST_HANDOFF => Some(false),
                crate::cli::handoff_cmd::wire::REQUEST_HANDOFF_DRY_RUN => Some(true),
                _ => None,
            };
            let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
            let response_byte = match dry_run {
                None => crate::cli::handoff_cmd::wire::RESPONSE_UNSUPPORTED,
                Some(dry_run) => match trigger.try_send(CtlRequest { dry_run, reply: reply_tx }) {
                    Ok(()) => crate::cli::handoff_cmd::wire::RESPONSE_ACCEPTED,
                    Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {
                        crate::cli::handoff_cmd::wire::RESPONSE_BUSY
                    }
                    Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                        crate::cli::handoff_cmd::wire::RESPONSE_UNSUPPORTED
                    }
                },
            };
            if stream.write_all(&[response_byte]).await.is_err()
                || response_byte != crate::cli::handoff_cmd::wire::RESPONSE_ACCEPTED
            {
                return;
            }
            // Hold the connection until the handoff has an outcome. A caller
            // that doesn't wait (`POST /admin/handoff`) just hangs up; the
            // handoff runs regardless.
            let (outcome, written) = match reply_rx.await {
                Ok((outcome, written)) => (outcome, Some(written)),
                Err(_) => (Err("the daemon dropped the request".into()), None),
            };
            let _ = match outcome {
                Ok(()) => {
                    stream.write_all(&[crate::cli::handoff_cmd::wire::RESPONSE_OK]).await
                }
                Err(reason) => {
                    let mut msg = vec![crate::cli::handoff_cmd::wire::RESPONSE_FAILED];
                    msg.extend_from_slice(reason.as_bytes());
                    stream.write_all(&msg).await
                }
            };
            let _ = stream.shutdown().await;
            if let Some(written) = written {
                let _ = written.send(());
            }
        });
    }
}

#[cfg(test)]
mod ctl_tests {
    use super::*;

    /// `mut_handoff_ctl_failure_uncounted`: a control socket that cannot be bound is counted.
    #[tokio::test]
    async fn a_control_socket_that_cannot_bind_is_counted() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("not-a-dir");
        std::fs::write(&file, b"x").unwrap();
        let own = std::sync::atomic::AtomicU64::new(0); // this test's own counter: parallel tests cannot move it
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        run_handoff_control_socket_counted(file.join("ctl.sock"), tx, &own).await;
        assert_eq!(own.load(std::sync::atomic::Ordering::Relaxed), 1);
    }
    use std::io::Read;
    use std::io::Write;

    /// A handoff that succeeds ends the process right after the loop replies. The verdict must already be written by then: the
    /// daemon's runtime is dropped the moment the "main loop" returns (here a current-thread runtime whose `block_on` returns), as the
    /// process exit drops the connection task, and the CLI must still read RESPONSE_OK, not EOF ("closed the control socket without an
    /// outcome" for a handoff that succeeded, `handoff_export_churn_frozen_crh` on CI).
    #[test]
    fn a_successful_handoff_verdict_is_written_before_the_daemon_exits() {
        use crate::cli::handoff_cmd::wire::{REQUEST_HANDOFF, RESPONSE_ACCEPTED, RESPONSE_OK};
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("ctl.sock");
        let client_sock = sock.clone();
        let client = std::thread::spawn(move || {
            let mut stream = loop {
                match std::os::unix::net::UnixStream::connect(&client_sock) {
                    Ok(s) => break s,
                    Err(_) => std::thread::sleep(std::time::Duration::from_millis(5)),
                }
            };
            stream.write_all(&[REQUEST_HANDOFF]).unwrap();
            let mut got = Vec::new();
            stream.read_to_end(&mut got).unwrap();
            got
        });

        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            let (tx, mut rx) = tokio::sync::mpsc::channel::<CtlRequest>(1);
            tokio::spawn(run_handoff_control_socket(sock, tx));
            let request = rx.recv().await.unwrap();
            // The loop's own call site: a handoff that cut over, so the daemon exits right after.
            let guard = Arc::new(tokio::sync::Mutex::new(()));
            let exit = serve_ctl_request(request, &guard, |dry_run| async move {
                assert!(!dry_run);
                (true, Ok(()))
            })
            .await;
            assert!(exit);
        });
        drop(rt); // the exit: every task still queued is dropped

        let got = client.join().unwrap();
        assert_eq!(got, [RESPONSE_ACCEPTED, RESPONSE_OK], "the CLI must read the verdict, not EOF");
    }
}
