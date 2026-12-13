#![allow(
    clippy::cast_possible_wrap,
    clippy::cast_sign_loss,
    clippy::cast_possible_truncation
)]
use crate::block::cache::{BlockCache, FoyerBlockCache, FoyerCacheConfig};
use crate::block::content_store::ContentStore;
use crate::block::handler::BlockHandler;
use crate::block::metrics::ExportMetrics;
use crate::block::pack::DEFAULT_FLUSH_THRESHOLD;
use crate::block::pack_index_cache::PackIndexCache;
use crate::block::volume_manifest::VolumeManifest;
use crate::block::write_cache::{WriteCache, WriteCacheConfig};
use crate::config::Settings;
use crate::oci::boot_capture_served::BootProfileOptions;
use crate::oci::boot_meta::{BOOT_SET_META_VERSION, BootSetMeta, RunSpec};
use crate::oci::ext4_store::{BLOCK_SIZE, deterministic_uuid, store_ext4_stream};
use crate::oci::ingest::IngestOptions;
use crate::oci::layer_store::{ImageDescriptor, ensure_layer_stored, put_image_descriptor};
use crate::oci::pull::{pull_image, pull_layer_to_tempfile};
use crate::oci::sandbox::{Sandbox, select_sandbox};
use crate::parse_object_store::parse_url_opts;
use anyhow::{Context, Result};
use ext4::writer::WriterOption;
use oci_registry::{Credentials, RegistryClient};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::{Duration, Instant};
use tokio::sync::Notify;
use tracing::info;

/// A disk-backed scratch directory for bless. The WriteCache cache file and the
/// EROFS content spool can each be ~image-sized, so they must NOT land on a
/// tmpfs `/tmp` (RAM). Prefers `$GLIDEFS_BLESS_WORKDIR`,
/// then `/var/tmp` (FHS persistent temp, normally real disk) if writable, else
/// falls back to the system temp dir.
fn bless_scratch_dir() -> PathBuf {
    if let Some(d) = std::env::var_os("GLIDEFS_BLESS_WORKDIR") {
        return PathBuf::from(d);
    }
    let var_tmp = std::path::Path::new("/var/tmp");
    if var_tmp.is_dir() && tempfile::tempfile_in(var_tmp).is_ok() {
        return var_tmp.to_path_buf();
    }
    std::env::temp_dir()
}

/// Resolve the per-run profile timeout from `GLIDEFS_PROFILE_TIMEOUT` (seconds).
fn profile_timeout() -> Duration {
    std::env::var("GLIDEFS_PROFILE_TIMEOUT")
        .ok()
        .and_then(|s| s.parse().ok())
        .map_or(Duration::from_secs(30), Duration::from_secs)
}

/// Build the block-level profiling options for `bless --profile`. Images blessed
/// here are first-party, so the namespace backend is trusted-appropriate; the
/// backend + cgroup limits still come from `[profile]` config. `runs` is tunable
/// via `GLIDEFS_PROFILE_RUNS` (default 1).
fn profiling_opts(settings: &Settings, static_seed: Vec<String>) -> Result<BootProfileOptions> {
    let pcfg = settings.profile.clone().unwrap_or_default();
    let sandbox: Arc<dyn Sandbox> = Arc::from(
        select_sandbox(&pcfg.sandbox_config(None, /* trusted */ true))
            .context("select profiling sandbox")?,
    );
    let runs = std::env::var("GLIDEFS_PROFILE_RUNS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1);
    Ok(BootProfileOptions {
        sandbox,
        limits: pcfg.resource_limits(),
        runs,
        timeout: profile_timeout(),
        static_seed,
        max_blocks: 200_000,
        scratch_dir: None,
    })
}

/// Delete a bless scratch cache's manifest (idempotent). A failure is a root left in the pool that pins the packs the bless uploaded:
/// counted, and it fails a bless that succeeded (`failloud::settle`); running the bless again removes it.
async fn drop_scratch_manifest<T>(
    content_store: &ContentStore,
    db_path: &str,
    device_name: &str,
    outcome: Result<T>,
) -> Result<T> {
    // The scratch's manifest, and the markers of its uploads its own store still holds (its token is nobody's to supersede).
    let cleanup = content_store
        .end_scratch(db_path, device_name)
        .await
        .map_err(anyhow::Error::from);
    crate::failloud::settle(
        outcome,
        cleanup,
        crate::failloud::Leak::ScratchManifest,
        device_name,
    )
}

/// A base's name becomes the manifest key `bases/{name}`: refuse one the collector would skip as a sidecar (`manifest_names`) or one that reads as a key family: the router's rule (`validate_export_name`).
fn check_base_name(name: &str) -> Result<()> {
    if !glidefs_kernels::key_grammar::vol_name_admitted(name.as_bytes()) {
        anyhow::bail!(
            "invalid base name {name:?}: 1-128 letters, digits, '-', '_' or '.', starting with a letter or digit, \
             not ending in .boot-set, .boot-set.meta, .runspec or .hot-set, not a key family's name"
        );
    }
    Ok(())
}

/// Record the boot-set provenance (`.boot-set.meta`) + the run command
/// (`.runspec`) so a later, decoupled `glidefs profile` can skip an unchanged
/// base and reconstruct the entrypoint. A sidecar that does not land fails the bless (counted): the base is published, and the same bless
/// run again leaves it as it is and writes the sidecars, so no base is left that `glidefs profile` cannot re-profile.
#[allow(clippy::too_many_arguments)]
async fn record_profile_sidecars(
    content_store: &ContentStore,
    name: &str,
    fingerprint: Option<&str>,
    fs_type: &str,
    block_count: usize,
    argv: &[String],
    env: &[String],
    workdir: &str,
    static_seed: &[String],
    config_digest: Option<String>,
) -> Result<()> {
    let runspec = RunSpec {
        argv: argv.to_vec(),
        env: env.to_vec(),
        workdir: workdir.to_string(),
        fs_type: fs_type.to_string(),
        static_seed: static_seed.to_vec(),
        config_digest: config_digest.clone(),
    };
    content_store
        .put_runspec(name, runspec.to_json())
        .await
        .map_err(|e| {
            crate::failloud::record(crate::failloud::Leak::Sidecar, name, &e);
            anyhow::anyhow!("failed to write the .runspec sidecar of base '{name}': {e}")
        })?;
    let meta = BootSetMeta {
        version: BOOT_SET_META_VERSION,
        fingerprint: fingerprint.unwrap_or_default().to_string(),
        fs_type: fs_type.to_string(),
        block_count: block_count as u64,
        profiled_at: chrono::Utc::now().to_rfc3339(),
        config_digest,
    };
    content_store
        .put_boot_set_meta(name, meta.to_json())
        .await
        .map_err(|e| {
            crate::failloud::record(crate::failloud::Leak::Sidecar, name, &e);
            anyhow::anyhow!("failed to write the .boot-set.meta sidecar of base '{name}': {e}")
        })?;
    Ok(())
}

/// Publish a blessed base through `ContentStore::publish_base`: a base another writer published under the name is never replaced (a bless
/// of other content under a taken name fails; the same content is already there). Returns the base's version in the store.
async fn publish_base(
    content_store: &ContentStore,
    name: &str,
    manifest_key: &str,
    data: Vec<u8>,
    scratch_token: Option<u64>,
) -> Result<Option<String>> {
    use glidefs_kernels::promote_base::Promote;
    match content_store
        .publish_base_as(manifest_key, data, scratch_token)
        .await
        .context("failed to upload manifest")?
    {
        (Promote::Conflict, _) => anyhow::bail!(
            "base '{name}' already exists with different content: bless under a new name or delete it first"
        ),
        (_, etag) => Ok(etag),
    }
}

/// Register a freshly-blessed base in the logical image index so it is forkable
/// by `from: "image:<name>"` from any node. A failed write fails the bless.
async fn register_image_index(
    object_store: &Arc<dyn object_store::ObjectStore>,
    db_path: &str,
    name: &str,
    s3_prefix: &str,
    manifest_key: &str,
) -> Result<()> {
    let entry = crate::block::registry::ImageEntry::new(name, s3_prefix, manifest_key);
    crate::block::registry::index_image_entry(object_store, db_path, &entry)
        .await
        .with_context(|| format!("image index entry for '{name}' not written (the base is published; re-run the bless to register it)"))
}

pub async fn run_bless(
    image_path: PathBuf,
    name: String,
    s3_prefix: String,
    config_path: PathBuf,
) -> Result<()> {
    check_base_name(&name)?;
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or(tracing_subscriber::EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .init();

    let start = Instant::now();

    // --- Setup ---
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
    let db_path = path_from_url.to_string();

    let base = format!("{}/exports/{}", db_path, s3_prefix);
    let cond_delete = crate::parse_object_store::required_cond_delete(
        &settings.storage.url.parse()?,
        settings.cloud_provider_env_vars().into_iter(),
        Some(settings.storage.connect_timeout()),
        Some(settings.storage.request_timeout()),
    )?;
    let content_store = Arc::new(ContentStore::new(
        Arc::clone(&object_store),
        &base,
        Arc::clone(&cond_delete),
    ));

    info!(image = %image_path.display(), name = %name, "starting bless");

    // --- Read image ---
    let file = std::fs::File::open(&image_path)
        .with_context(|| format!("Failed to open image {}", image_path.display()))?;
    let device_size = file.metadata()?.len();
    let total_blocks = device_size.div_ceil(u64::from(BLOCK_SIZE)) as usize;

    info!(device_size, total_blocks, "reading image");

    // --- Stream image: read blocks, upload each chunk as it completes ---
    // This bless's fence token: a counter per base, so a later bless of the base holds a higher one and, once published, supersedes the
    // markers a crashed bless of it left (`gc_liveness::marker_reclaimable`: the base manifest carries a newer token).
    let bless_token = super::gc::acquire_lease(
        &object_store,
        &format!("{}/bless-lease/bases/{}", db_path, name),
        super::gc::now_ms(),
    )
    .await?
    .0;
    let (mut volume_manifest, stats) = store_ext4_stream(
        &content_store,
        file,
        device_size,
        crate::block::block_map::COMPRESSION_BLESS,
        &crate::block::content_store::PublishOwner::new(&format!("bases/{}", name), bless_token, 0),
    )
    .await?;
    volume_manifest.generation = bless_token;

    // --- Upload manifest as a base ---
    let manifest_key = format!("bases/{}", name);
    publish_base(
        &content_store,
        &name,
        &manifest_key,
        volume_manifest.serialize()?,
        None,
    )
    .await?;
    register_image_index(&object_store, &db_path, &name, &s3_prefix, &manifest_key).await?;

    let elapsed = start.elapsed();

    info!(
        name = %name,
        total_blocks,
        zero_blocks = stats.zero_blocks,
        unique_blocks = stats.unique_blocks,
        packs_uploaded = stats.packs_uploaded,
        bytes_uploaded = stats.bytes_uploaded,
        chunks_written = stats.chunks_written,
        elapsed_secs = elapsed.as_secs_f64(),
        "bless complete"
    );

    println!("Blessed '{}' successfully:", name);
    println!("  Image size:      {:.1} GB", device_size as f64 / 1e9);
    println!("  Total blocks:    {}", total_blocks);
    println!("  Zero blocks:     {} (skipped)", stats.zero_blocks);
    println!("  Unique blocks:   {} (uploaded)", stats.unique_blocks);
    println!("  Packs uploaded:  {}", stats.packs_uploaded);
    println!(
        "  Bytes uploaded:  {:.1} MB",
        stats.bytes_uploaded as f64 / 1e6
    );
    println!("  Chunks written:  {}", stats.chunks_written);
    println!("  Elapsed:         {:.1}s", elapsed.as_secs_f64());
    println!("  Manifest:        manifests/{}", manifest_key);

    Ok(())
}

/// Bless an OCI image into a content-addressed base image.
///
/// Pulls layers from the registry, converts to ext4, writes through
/// BlockHandler → WriteCache, drains to S3, and saves the manifest as a base.
/// (Boot prefetch is driven by the manifest's packs, so no sidecar is written
/// here.)
pub async fn run_bless_oci(
    image_ref: String,
    name: String,
    s3_prefix: String,
    profile: bool,
    config_path: PathBuf,
) -> Result<()> {
    check_base_name(&name)?;
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or(tracing_subscriber::EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .init();

    let start = Instant::now();

    // --- S3 setup (same as run_bless) ---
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
    let db_path = path_from_url.to_string();

    let base = format!("{}/exports/{}", db_path, s3_prefix);
    let cond_delete = crate::parse_object_store::required_cond_delete(
        &settings.storage.url.parse()?,
        settings.cloud_provider_env_vars().into_iter(),
        Some(settings.storage.connect_timeout()),
        Some(settings.storage.request_timeout()),
    )?;
    let content_store = Arc::new(ContentStore::new(
        Arc::clone(&object_store),
        &base,
        Arc::clone(&cond_delete),
    ));

    // --- Resolve OCI image to get layer sizes for device size estimation ---
    let registry_client = RegistryClient::new();
    let image: oci_registry::Reference = image_ref
        .parse()
        .map_err(|e| anyhow::anyhow!("invalid image reference: {e}"))?;

    info!(image = %image_ref, name = %name, "resolving OCI image");

    let resolved = registry_client
        .resolve(&image, &Credentials::Anonymous)
        .await
        .map_err(|e| anyhow::anyhow!("failed to resolve image: {e}"))?;

    // Estimate device size: sum compressed layer sizes × 4 (decompression + ext4
    // overhead + block-grid alignment headroom). Round up to next power-of-2.
    // Minimum 64 MiB. The ×4 (vs ×3) covers the logical inflation from aligning
    // large files to the dedup block grid; that padding is holes/zeros which the
    // block store drops, so it costs address space, not stored bytes.
    let total_compressed: u64 = resolved.layers().iter().map(|l| l.size as u64).sum();
    let estimated = (total_compressed * 4).max(64 * 1024 * 1024);
    let device_size = estimated.next_power_of_two();

    info!(
        layers = resolved.layers().len(),
        total_compressed, device_size, "estimated device size"
    );

    // --- Create temporary export infrastructure (disk-backed scratch so the
    // WriteCache cache file doesn't balloon RAM via tmpfs /tmp). ---
    let temp_dir =
        tempfile::TempDir::new_in(bless_scratch_dir()).context("failed to create temp dir")?;
    let cache_config = WriteCacheConfig {
        cache_dir: temp_dir.path().to_path_buf(),
        device_name: format!("bless-oci-{}", name),
        device_size,
        block_size: BLOCK_SIZE as usize,
    };

    // The scratch cache's manifest `manifests/{device}` is removed on every exit: it is no root once the base is published, and a
    // failed bless must not pin the packs it uploaded.
    let outcome: Result<()> = async {
        let cache = Arc::new(WriteCache::open_fresh_active(cache_config)?);
        crate::block::lease::install_scratch_token(&object_store, &db_path, &name, &cache).await?;
        // The name is claimed before anything is uploaded: the base is published `If-Match` on this claim, and the collector deletes it before it
        // reclaims this scratch's markers (`ContentStore::claim_base`), so a PUT that lands late is refused. `end_scratch` drops it.
        content_store
            .claim_base(&format!("bases/{name}"), cache.held_token().0)
            .await
            .map_err(|e| anyhow::anyhow!("cannot take base '{name}': {e}"))?;
        // Bless is offline + write-once/read-many: use the highest zstd level.
        cache.set_compression_level(crate::block::block_map::COMPRESSION_BLESS);

        let volume_manifest = Arc::new(parking_lot::RwLock::new(VolumeManifest::new(
            device_size,
            BLOCK_SIZE,
        )));

        let pack_index_cache = Arc::new(
            PackIndexCache::open(temp_dir.path())
                .await
                .context("failed to open pack index cache")?,
        );

        // Minimal clean cache — OCI ingest is write-only, no reads from S3.
        let foyer_dir = temp_dir.path().join("foyer");
        std::fs::create_dir_all(&foyer_dir)?;
        let clean_cache: Arc<dyn BlockCache> = Arc::new(
            FoyerBlockCache::open(FoyerCacheConfig {
                memory_bytes: 4 * 1024 * 1024,
                ssd_bytes: 16 * 1024 * 1024,
                ssd_dir: foyer_dir,
                direct: false,   // ephemeral CLI cache; buffered is fine
                io_uring: false, // ephemeral CLI cache; psync avoids the idle-spin
            })
            .await
            .context("failed to open block cache")?,
        );

        let metrics = Arc::new(ExportMetrics::new());
        let flush_notify = Arc::new(Notify::const_new());

        let handler = Arc::new(BlockHandler::new(
            Arc::clone(&cache),
            Arc::clone(&content_store),
            Arc::clone(&clean_cache),
            Arc::clone(&pack_index_cache),
            Arc::clone(&volume_manifest),
            device_size,
            false,
            metrics,
            Arc::new(AtomicU64::new(0f64.to_bits())),
            flush_notify,
            DEFAULT_FLUSH_THRESHOLD,
            None,
        ));

        // --- Pull + ingest OCI image ---
        // Derive the filesystem UUID deterministically from the resolved manifest
        // digest so that blessing the same image (same content-addressed manifest)
        // produces a byte-for-byte identical ext4 image every time. The UUID feeds
        // the superblock and the directory hash seed, so a random UUID would make
        // the whole pipeline non-reproducible.
        let uuid = deterministic_uuid(&resolved.manifest_digest());
        let ingest_opts = IngestOptions {
            writer_options: vec![
                WriterOption::MaximumDiskSize(device_size as i64),
                WriterOption::Uuid(uuid),
                WriterOption::Journal(1024), // 4 MiB journal
                // Align large file payloads to the dedup block grid (the volume's
                // 128 KiB block size) so the same file produces the same blocks
                // across images and the host's content-addressed cache + S3 packs
                // dedup it. Only files >= one full block are aligned, bounding the
                // padding. See dedup_probe / fsck_validity for the validation.
                WriterOption::AlignData {
                    align: BLOCK_SIZE,
                    min_size: BLOCK_SIZE,
                },
            ],
        };

        info!("pulling and ingesting layers");

        // Emit the precise boot set. Best result (ublk builds + --profile): block-
        // level capture AFTER drain (serves the image + read-trace → exact blocks
        // incl. ext4 metadata, ~100% coverage). The ext4 writer's fanotify+writer map
        // (file-data only, ~79%) is the no-ublk fallback; static ELF closure is the
        // no-profile/no-root floor. So skip the in-ingest fanotify run when we'll
        // block-capture (avoids running the image twice).
        let block_capture = profile && cfg!(feature = "ublk");
        let pull_boot = crate::oci::pull::BootSet {
            profile: profile && !block_capture,
            scratch: bless_scratch_dir(),
        };
        let (resolved, mut boot_blocks) = pull_image(
            &registry_client,
            &image,
            &Credentials::Anonymous,
            resolved,
            Arc::clone(&handler),
            ingest_opts,
            Some(pull_boot),
        )
        .await
        .map_err(|e| anyhow::anyhow!("pull failed: {e}"))?;

        // --- Drain to S3 ---
        info!("draining to S3");

        crate::block::router::ExportRouter::drain_for_bless(
            &name,
            &cache,
            &content_store,
            &pack_index_cache,
            &volume_manifest,
        )
        .await
        .map_err(|e| {
            anyhow::anyhow!("drain failed, refusing to upload an incomplete manifest: {e}")
        })?;

        // --- Save manifest as base. Index warming on fork comes from the manifest's
        // pack list. For non-EROFS bases we also store the precise boot block list
        // (the boot set's scattered device blocks) for the device-open precise warm —
        // ext4 can't reorder it into a contiguous prefix the way EROFS does. ---
        let manifest_key = format!("bases/{}", name);
        let manifest_data = volume_manifest.read().serialize()?;
        crate::block::router::ExportRouter::bless_may_publish(&name, &cache)?;
        let manifest_etag = publish_base(
            &content_store,
            &name,
            &manifest_key,
            manifest_data,
            Some(cache.held_token().0),
        )
        .await?;
        register_image_index(&object_store, &db_path, &name, &s3_prefix, &manifest_key).await?;

        // The entrypoint to profile (image default, overridable via GLIDEFS_PROFILE_CMD).
        let (mut argv, env, workdir) = crate::oci::boot_set::run_command(&resolved.config());
        if let Ok(cmd) = std::env::var("GLIDEFS_PROFILE_CMD") {
            if !cmd.trim().is_empty() {
                argv = vec!["/bin/sh".into(), "-c".into(), cmd];
            }
        }

        // Upgrade the boot set to the EXACT block-level capture when possible: serve
        // the just-blessed image, run the entrypoint under the isolation sandbox + a
        // read tracer, record the device blocks the kernel actually fetched (file data
        // AND fs metadata). This closes the ~21% metadata gap the writer-mapped set
        // leaves. Best-effort — a no-ublk build / capture failure keeps the fallback.
        if block_capture {
            let opts = profiling_opts(&settings, Vec::new())?;
            if let Some(exact) = crate::oci::boot_capture_served::capture_boot_blocks_served(
                Arc::clone(&content_store),
                Arc::clone(&volume_manifest),
                device_size,
                BLOCK_SIZE,
                "ext4",
                &argv,
                &env,
                &workdir,
                &name,
                &opts,
            )
            .await
            {
                info!(
                    blocks = exact.len(),
                    "captured exact boot blocks via block-level profiling"
                );
                boot_blocks = exact;
            } else {
                info!("block-level profiling unavailable/failed; using fallback boot set");
            }
        }

        if !boot_blocks.is_empty() {
            let data = crate::block::manifest::serialize_block_list(&boot_blocks);
            content_store
                .put_boot_set(&name, data)
                .await
                .map_err(|e| anyhow::anyhow!("failed to upload boot set: {e}"))?;
            info!(
                blocks = boot_blocks.len(),
                "stored precise boot set for ext4 base"
            );
        }
        // Record provenance + the run command so a later `glidefs profile` can skip an
        // unchanged base and reconstruct the entrypoint (decoupled re-profiling).
        record_profile_sidecars(
            &content_store,
            &name,
            manifest_etag.as_deref(),
            "ext4",
            boot_blocks.len(),
            &argv,
            &env,
            &workdir,
            &[],
            Some(resolved.manifest_digest().to_string()),
        )
        .await?;

        let elapsed = start.elapsed();

        println!("Blessed '{}' from OCI image successfully:", name);
        println!("  Image:           {}", image_ref);
        println!("  Layers:          {}", resolved.layers().len());
        println!("  Device size:     {:.1} MB", device_size as f64 / 1e6);
        println!("  Elapsed:         {:.1}s", elapsed.as_secs_f64());
        println!("  Manifest:        manifests/{}", manifest_key);

        Ok(())
    }
    .await;
    drop_scratch_manifest(
        &content_store,
        &db_path,
        &format!("bless-oci-{}", name),
        outcome,
    )
    .await
}

/// Bless an OCI image into a **read-only EROFS** base — the correct format for
/// an immutable container/OCI rootfs served daemonless (kernel `erofs` over
/// ublk; the guest's writes go to an overlay upper, never into the image).
///
/// Same pipeline as [`run_bless_oci`] (pull → write into a volume → drain →
/// manifest), but it merges the layers into a deterministic, grid-aligned EROFS
/// image (via the hand-rolled writer) instead of ext4, and the boot set is laid
/// contiguously at the front (manifest `prefetch_len`) rather than warmed as a
/// scattered block list. The image is content-addressed and dedups across
/// images; the consumer mounts it read-only.
pub async fn run_bless_oci_erofs(
    image_ref: String,
    name: String,
    s3_prefix: String,
    profile: bool,
    config_path: PathBuf,
) -> Result<()> {
    check_base_name(&name)?;
    use crate::oci::BlockAdapter;

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or(tracing_subscriber::EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .init();

    let start = Instant::now();

    // --- S3 setup ---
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
    let db_path = path_from_url.to_string();
    let base = format!("{}/exports/{}", db_path, s3_prefix);
    let cond_delete = crate::parse_object_store::required_cond_delete(
        &settings.storage.url.parse()?,
        settings.cloud_provider_env_vars().into_iter(),
        Some(settings.storage.connect_timeout()),
        Some(settings.storage.request_timeout()),
    )?;
    let content_store = Arc::new(ContentStore::new(
        Arc::clone(&object_store),
        &base,
        Arc::clone(&cond_delete),
    ));

    // --- Resolve image + estimate device size (same headroom as ext4 path) ---
    let registry_client = RegistryClient::new();
    let image: oci_registry::Reference = image_ref
        .parse()
        .map_err(|e| anyhow::anyhow!("invalid image reference: {e}"))?;
    info!(image = %image_ref, name = %name, "resolving OCI image (erofs)");
    let resolved = registry_client
        .resolve(&image, &Credentials::Anonymous)
        .await
        .map_err(|e| anyhow::anyhow!("failed to resolve image: {e}"))?;

    let total_compressed: u64 = resolved.layers().iter().map(|l| l.size as u64).sum();
    let device_size = (total_compressed * 4)
        .max(64 * 1024 * 1024)
        .next_power_of_two();

    // --- Pull every layer to a decompressed temp file (the EROFS merge needs
    // all layers seekable up front, bottom-to-top). ---
    info!(layers = resolved.layers().len(), "pulling layers");
    let mut layer_files: Vec<std::fs::File> = Vec::with_capacity(resolved.layers().len());
    for (i, layer) in resolved.layers().iter().enumerate() {
        info!(layer = i, digest = %layer.digest, "pulling layer");
        layer_files.push(
            pull_layer_to_tempfile(&registry_client, &image, layer, &Credentials::Anonymous)
                .await
                .with_context(|| format!("pull layer {}", layer.digest))?,
        );
    }

    // --- Volume infrastructure (mirrors run_bless_oci). All bless scratch (the
    // WriteCache cache file, the probe image, the EROFS spool) goes on a
    // disk-backed dir so big images don't balloon RAM via tmpfs /tmp. ---
    let scratch = bless_scratch_dir();
    let temp_dir = tempfile::TempDir::new_in(&scratch).context("failed to create temp dir")?;
    // The scratch cache's manifest `manifests/{device}` is removed on every exit: it is no root once the base is published, and a
    // failed bless must not pin the packs it uploaded.
    let outcome: Result<()> = async {
        let cache = Arc::new(WriteCache::open_fresh_active(WriteCacheConfig {
            cache_dir: temp_dir.path().to_path_buf(),
            device_name: format!("bless-erofs-{}", name),
            device_size,
            block_size: BLOCK_SIZE as usize,
        })?);
        crate::block::lease::install_scratch_token(&object_store, &db_path, &name, &cache).await?;
        // The name is claimed before anything is uploaded: the base is published `If-Match` on this claim, and the collector deletes it before it
        // reclaims this scratch's markers (`ContentStore::claim_base`), so a PUT that lands late is refused. `end_scratch` drops it.
        content_store
            .claim_base(&format!("bases/{name}"), cache.held_token().0)
            .await
            .map_err(|e| anyhow::anyhow!("cannot take base '{name}': {e}"))?;
        cache.set_compression_level(crate::block::block_map::COMPRESSION_BLESS);
        let volume_manifest = Arc::new(parking_lot::RwLock::new(VolumeManifest::new(
            device_size,
            BLOCK_SIZE,
        )));
        let pack_index_cache = Arc::new(PackIndexCache::open(temp_dir.path()).await?);
        let foyer_dir = temp_dir.path().join("foyer");
        std::fs::create_dir_all(&foyer_dir)?;
        let clean_cache: Arc<dyn BlockCache> = Arc::new(
            FoyerBlockCache::open(FoyerCacheConfig {
                memory_bytes: 4 * 1024 * 1024,
                ssd_bytes: 16 * 1024 * 1024,
                ssd_dir: foyer_dir,
                direct: false,
                io_uring: false,
            })
            .await?,
        );
        let handler = Arc::new(BlockHandler::new(
            Arc::clone(&cache),
            Arc::clone(&content_store),
            Arc::clone(&clean_cache),
            Arc::clone(&pack_index_cache),
            Arc::clone(&volume_manifest),
            device_size,
            false,
            Arc::new(ExportMetrics::new()),
            Arc::new(AtomicU64::new(0f64.to_bits())),
            Arc::new(Notify::const_new()),
            DEFAULT_FLUSH_THRESHOLD,
            None,
        ));

        // --- Reorder the boot working set to the front of the EROFS layout. We use
        // the STATIC ELF-closure derivation (no execution) for the reorder even under
        // `--profile`: the reorder's only job is layout (a contiguous boot region +
        // the range-warm fallback / a readahead-friendly lazy tail), and the precise
        // device-open warm comes from the EXACT block-level capture done once after
        // drain (see below). Deriving the reorder paths statically avoids RUNNING the
        // image a second time just to pick the layout order — one profiled run total.
        // Empty ⇒ default DFS layout. ---
        let uuid = deterministic_uuid(&resolved.manifest_digest());
        let rt = tokio::runtime::Handle::current();
        let handler_for_write = Arc::clone(&handler);
        let scratch2 = scratch.clone();
        let config_bytes = resolved.config().to_vec();
        info!(profile, "deriving boot set + merging layers into EROFS");
        let (prefetch_len, boot_paths) =
            tokio::task::spawn_blocking(move || -> Result<(u64, Vec<String>)> {
                let boot_paths =
                    crate::oci::boot_set::derive_boot_paths(&config_bytes, &mut layer_files);
                if !boot_paths.is_empty() {
                    info!(
                        count = boot_paths.len(),
                        "boot set ready; EROFS will reorder it first"
                    );
                }
                let mut writer_options = vec![
                    WriterOption::Uuid(uuid),
                    // Align large file payloads to the dedup block grid (cross-image
                    // dedup); EROFS has no reserved blocks so this is always safe.
                    WriterOption::AlignData {
                        align: BLOCK_SIZE,
                        min_size: BLOCK_SIZE,
                    },
                    WriterOption::SpoolDir(scratch2.clone()),
                ];
                // The boot set is laid first and contiguously; its byte extent comes
                // back as the prefetch length the server warms on open.
                if !boot_paths.is_empty() {
                    writer_options.push(WriterOption::PriorityOrder(boot_paths.clone()));
                }
                let opts = ext4::tar_convert::ConvertOptions {
                    convert_backslash: false,
                    writer_options,
                };
                let (_, prefetch_len) = ext4::convert_oci_layers_to_erofs_with_prefetch(
                    &mut layer_files,
                    BlockAdapter::new(&handler_for_write, rt),
                    &opts,
                )
                .map_err(|e| anyhow::anyhow!("erofs conversion failed: {e}"))?;
                Ok((prefetch_len, boot_paths))
            })
            .await??;
        // Persist the boot-set extent so device open warms `[0, prefetch_len)`.
        if prefetch_len > 0 {
            volume_manifest.write().prefetch_len = Some(prefetch_len);
            info!(prefetch_len, "recorded EROFS boot-set prefetch length");
        }

        // --- Drain to S3 ---
        info!("draining to S3");
        crate::block::router::ExportRouter::drain_for_bless(
            &name,
            &cache,
            &content_store,
            &pack_index_cache,
            &volume_manifest,
        )
        .await
        .map_err(|e| {
            anyhow::anyhow!("drain failed, refusing to upload an incomplete manifest: {e}")
        })?;

        // --- Save manifest as base ---
        let manifest_key = format!("bases/{}", name);
        let manifest_data = volume_manifest.read().serialize()?;
        crate::block::router::ExportRouter::bless_may_publish(&name, &cache)?;
        let manifest_etag = publish_base(
            &content_store,
            &name,
            &manifest_key,
            manifest_data,
            Some(cache.held_token().0),
        )
        .await?;
        register_image_index(&object_store, &db_path, &name, &s3_prefix, &manifest_key).await?;

        // The entrypoint to profile (image default, overridable via GLIDEFS_PROFILE_CMD).
        let (mut argv, env, workdir) = crate::oci::boot_set::run_command(&resolved.config());
        if let Ok(cmd) = std::env::var("GLIDEFS_PROFILE_CMD") {
            if !cmd.trim().is_empty() {
                argv = vec!["/bin/sh".into(), "-c".into(), cmd];
            }
        }

        // --- Precise-coalesced warm for EROFS too: with --profile, capture the EXACT
        // boot blocks of the reordered image (serve -t erofs + read-trace) and store
        // them as a `.boot-set`. The reorder already made the boot set contiguous, so
        // these coalesce into a handful of exact range GETs — cutting the range warm's
        // over-fetch (~4.4×) while keeping its low GET count. The static closure is
        // unioned in (read under the tracer). The manifest's `prefetch_len` stays as
        // the range-warm fallback when no block list exists. ---
        let mut captured = 0usize;
        if profile {
            let opts = profiling_opts(&settings, boot_paths.clone())?;
            if let Some(blocks) = crate::oci::boot_capture_served::capture_boot_blocks_served(
                Arc::clone(&content_store),
                Arc::clone(&volume_manifest),
                device_size,
                BLOCK_SIZE,
                "erofs",
                &argv,
                &env,
                &workdir,
                &name,
                &opts,
            )
            .await
            {
                captured = blocks.len();
                let data = crate::block::manifest::serialize_block_list(&blocks);
                content_store
                    .put_boot_set(&name, data)
                    .await
                    .map_err(|e| anyhow::anyhow!("failed to upload boot set: {e}"))?;
                info!(
                    blocks = blocks.len(),
                    "stored precise (coalesced) boot set for EROFS base"
                );
            } else {
                info!(
                    "EROFS block-level profiling unavailable/failed; using prefetch_len range warm"
                );
            }
        }
        // Record provenance + the run command (incl. the static reorder paths) so a
        // later `glidefs profile` can skip an unchanged base, reconstruct the
        // entrypoint, and union the static closure.
        record_profile_sidecars(
            &content_store,
            &name,
            manifest_etag.as_deref(),
            "erofs",
            captured,
            &argv,
            &env,
            &workdir,
            &boot_paths,
            Some(resolved.manifest_digest().to_string()),
        )
        .await?;

        println!("Blessed '{}' from OCI image as read-only EROFS:", name);
        println!("  Image:           {}", image_ref);
        println!("  Layers:          {}", resolved.layers().len());
        println!("  Device size:     {:.1} MB", device_size as f64 / 1e6);
        println!("  Elapsed:         {:.1}s", start.elapsed().as_secs_f64());
        println!(
            "  Manifest:        manifests/{}  (mount read-only)",
            manifest_key
        );
        Ok(())
    }
    .await;
    drop_scratch_manifest(
        &content_store,
        &db_path,
        &format!("bless-erofs-{}", name),
        outcome,
    )
    .await
}

/// Bless an OCI image as **content-addressed layers** (layers survive).
///
/// Each layer is converted independently to a deterministic, overlay-preserving
/// ext4 and stored once under a global `layers/{digest}` namespace; the image is
/// recorded as an ordered list of layer digests under `images/{name}`. Two
/// images that share a layer share its storage — the dedup that flattening into
/// one merged ext4 cannot achieve.
pub async fn run_bless_oci_layered(
    image_ref: String,
    name: String,
    config_path: PathBuf,
) -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or(tracing_subscriber::EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .init();

    let start = Instant::now();

    // --- S3 setup ---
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
    let cond_delete = crate::parse_object_store::required_cond_delete(
        &settings.storage.url.parse()?,
        settings.cloud_provider_env_vars().into_iter(),
        Some(settings.storage.connect_timeout()),
        Some(settings.storage.request_timeout()),
    )?;
    let db_path = path_from_url.to_string();

    // --- Resolve image ---
    let registry_client = RegistryClient::new();
    let image: oci_registry::Reference = image_ref
        .parse()
        .map_err(|e| anyhow::anyhow!("invalid image reference: {e}"))?;

    info!(image = %image_ref, name = %name, "resolving OCI image (layered)");
    let resolved = registry_client
        .resolve(&image, &Credentials::Anonymous)
        .await
        .map_err(|e| anyhow::anyhow!("failed to resolve image: {e}"))?;

    // --- Store each layer once (content-addressed) ---
    let mut layer_digests = Vec::with_capacity(resolved.layers().len());
    let mut layer_sizes = Vec::with_capacity(resolved.layers().len());
    let mut total_stored: u64 = 0;
    let mut reused = 0usize;

    for (i, layer) in resolved.layers().iter().enumerate() {
        info!(layer = i, digest = %layer.digest, size = layer.size, "ensuring layer");
        crate::oci::layer_store::hold_layer_for_publish(
            &object_store,
            &db_path,
            &layer.digest,
            &name,
        )
        .await
        .with_context(|| format!("hold layer {}", layer.digest))?;
        let decompressed =
            pull_layer_to_tempfile(&registry_client, &image, layer, &Credentials::Anonymous)
                .await
                .with_context(|| format!("pull layer {}", layer.digest))?;
        let stored = ensure_layer_stored(
            &object_store,
            &db_path,
            &layer.digest,
            decompressed,
            Arc::clone(&cond_delete),
        )
        .await
        .with_context(|| format!("store layer {}", layer.digest))?;
        if stored.already_present {
            reused += 1;
        }
        total_stored += stored.stored_bytes;
        layer_digests.push(layer.digest.clone());
        layer_sizes.push(layer.size as u64);
    }

    // --- Record the image descriptor ---
    let descriptor = ImageDescriptor {
        image_ref: image_ref.clone(),
        config_digest: resolved.manifest().config.digest.clone(),
        layers: layer_digests,
        layer_sizes,
    };
    put_image_descriptor(&object_store, &db_path, &name, &descriptor)
        .await
        .context("write image descriptor")?;
    crate::oci::layer_store::release_layers(&object_store, &db_path, &descriptor.layers, &name)
        .await;

    let elapsed = start.elapsed();
    println!("Blessed '{}' from OCI image (layered) successfully:", name);
    println!("  Image:           {}", image_ref);
    println!("  Layers:          {}", resolved.layers().len());
    println!("  Layers reused:   {} (already stored)", reused);
    println!("  Bytes uploaded:  {:.1} MB", total_stored as f64 / 1e6);
    println!("  Elapsed:         {:.1}s", elapsed.as_secs_f64());
    println!("  Descriptor:      images/{}", name);

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::block::block_map::{blake3_128, decompress_block};
    use crate::block::pack::{PackId, extract_block, lookup_block_in_index, parse_pack_index};
    use object_store::ObjectStore;
    use object_store::memory::InMemory;
    use object_store::path::Path as ObjectPath;

    /// A base name the router refuses is refused by the CLI bless (one rule, `key_grammar::vol_name_admitted`).
    #[test]
    fn a_name_the_router_refuses_is_refused_by_cli_bless() {
        for name in [
            "h",
            "p",
            "manifests",
            "ix",
            "gc.pass",
            "x.boot-set",
            "bless-oci-x",
            "",
            "a/b",
            ".a",
        ] {
            assert!(
                crate::block::router::validate_export_name(name).is_err(),
                "{name}: the router refuses it"
            );
            assert!(
                check_base_name(name).is_err(),
                "{name}: CLI bless must refuse it too"
            );
        }
        for name in ["alpine", "ubuntu-22.04", "ixx", "base_1"] {
            assert!(
                crate::block::router::validate_export_name(name).is_ok(),
                "{name}"
            );
            assert!(check_base_name(name).is_ok(), "{name}");
        }
    }

    #[test]
    fn deterministic_uuid_is_stable_and_content_addressed() {
        let digest = "sha256:deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef";

        // Same digest → same UUID, every time.
        assert_eq!(deterministic_uuid(digest), deterministic_uuid(digest));

        // Different digest → different UUID (no collision on a trivial change).
        let other = "sha256:00000000000000000000000000000000000000000000000000000000deadbeef";
        assert_ne!(deterministic_uuid(digest), deterministic_uuid(other));

        // Well-formed RFC 4122 v8 UUID: version nibble = 8, variant top bits = 10.
        let uuid = deterministic_uuid(digest);
        assert_eq!(uuid[6] & 0xf0, 0x80, "version must be 8");
        assert_eq!(uuid[8] & 0xc0, 0x80, "variant must be RFC 4122");

        // No randomness leaked in: the value is a pure function of the digest,
        // so it is reproducible across process runs (regression guard against
        // reintroducing rand::random()).
        assert_eq!(
            deterministic_uuid("sha256:abc"),
            deterministic_uuid("sha256:abc"),
        );
    }

    /// Helper: run the bless pipeline directly against an InMemory object store.
    async fn bless_bytes(
        content_store: &ContentStore,
        name: &str,
        image_data: &[u8],
    ) -> Result<crate::oci::ext4_store::StoreStats> {
        let device_size = image_data.len() as u64;
        let content_store = Arc::new(ContentStore::new_for_test(
            content_store.object_store().clone(),
            content_store.base_path(),
        ));

        let (volume_manifest, stats) = store_ext4_stream(
            &content_store,
            std::io::Cursor::new(image_data.to_vec()),
            device_size,
            crate::block::block_map::COMPRESSION_BLESS,
            &crate::block::content_store::PublishOwner::new(&format!("bases/{}", name), 0, 0),
        )
        .await?;

        content_store
            .publish_base(&format!("bases/{}", name), volume_manifest.serialize()?)
            .await?;

        Ok(stats)
    }

    fn test_store() -> (Arc<InMemory>, ContentStore) {
        let store = Arc::new(InMemory::new());
        let cs = ContentStore::new_for_test(store.clone(), "test");
        (store, cs)
    }

    /// Fetch a full pack from the InMemory store and parse its index.
    async fn fetch_pack_index(
        store: &Arc<InMemory>,
        base_path: &str,
        chunk_idx: u32,
        pack_id: crate::block::pack_ref::PackRef,
    ) -> Vec<crate::block::pack::PackIndexEntry> {
        let key = pack_id.key(base_path, chunk_idx);
        let path = ObjectPath::from(key);
        let response = store.get(&path).await.unwrap();
        let bytes = response.bytes().await.unwrap();
        let index = parse_pack_index(&bytes).unwrap();
        index.entries
    }

    /// Fetch full pack bytes from the InMemory store.
    async fn fetch_pack_bytes(
        store: &Arc<InMemory>,
        base_path: &str,
        chunk_idx: u32,
        pack_id: crate::block::pack_ref::PackRef,
    ) -> Vec<u8> {
        let key = pack_id.key(base_path, chunk_idx);
        let path = ObjectPath::from(key);
        let response = store.get(&path).await.unwrap();
        response.bytes().await.unwrap().to_vec()
    }

    /// The EROFS-bless assembly (convert layers → write into the volume via
    /// BlockAdapter → drain to S3 → manifest) must produce a base that, read back
    /// cold from S3, is a valid EROFS image. Covers everything in
    /// `run_bless_oci_erofs` except the network pull.
    #[tokio::test]
    async fn test_bless_oci_erofs_assembly_reads_back() {
        use crate::block::handler::BlockHandler;
        use crate::block::pack_index_cache::PackIndexCache;
        use crate::block::write_cache::{WriteCache, WriteCacheConfig};
        use crate::oci::BlockAdapter;
        use std::io::Cursor;
        use std::sync::atomic::AtomicU64;

        let store = Arc::new(InMemory::new());
        let cs = Arc::new(ContentStore::new_for_test(store.clone(), "test"));
        let device_size = 16 * 1024 * 1024u64;
        let temp = tempfile::TempDir::new().unwrap();

        let cache = Arc::new(
            WriteCache::open_fresh_active(WriteCacheConfig {
                cache_dir: temp.path().to_path_buf(),
                device_name: "erofs-bless-test".into(),
                device_size,
                block_size: BLOCK_SIZE as usize,
            })
            .unwrap(),
        );
        cache.write_base_packs(); // a bless writes a base: `chunks/` packs, no head
        let vm = Arc::new(parking_lot::RwLock::new(VolumeManifest::new(
            device_size,
            BLOCK_SIZE,
        )));
        let pic = Arc::new(PackIndexCache::open(temp.path()).await.unwrap());
        let clean: Arc<dyn BlockCache> =
            Arc::new(crate::block::cache::SimpleBlockCache::new(64 * 1024 * 1024));
        let handler = Arc::new(BlockHandler::new(
            Arc::clone(&cache),
            Arc::clone(&cs),
            Arc::clone(&clean),
            Arc::clone(&pic),
            Arc::clone(&vm),
            device_size,
            false,
            Arc::new(ExportMetrics::new()),
            Arc::new(AtomicU64::new(0f64.to_bits())),
            Arc::new(Notify::const_new()),
            DEFAULT_FLUSH_THRESHOLD,
            None,
        ));

        // Two overlay layers → merged EROFS, written into the volume.
        let mk = |entries: &[(&str, &[u8])]| -> Vec<u8> {
            let mut b = tar::Builder::new(Vec::new());
            for (p, d) in entries {
                let mut h = tar::Header::new_gnu();
                h.set_path(p).unwrap();
                h.set_size(d.len() as u64);
                h.set_mode(0o644);
                h.set_entry_type(tar::EntryType::Regular);
                h.set_cksum();
                b.append(&h, *d).unwrap();
            }
            b.into_inner().unwrap()
        };
        let l0 = mk(&[("etc/os", b"base"), ("bin/sh", b"#!/bin/sh\n")]);
        let l1 = mk(&[("etc/os", b"top"), ("app/run", b"hi")]);
        let rt = tokio::runtime::Handle::current();
        let hw = Arc::clone(&handler);
        tokio::task::spawn_blocking(move || {
            let opts = ext4::tar_convert::ConvertOptions {
                convert_backslash: false,
                writer_options: vec![
                    WriterOption::Uuid([5u8; 16]),
                    WriterOption::AlignData {
                        align: BLOCK_SIZE,
                        min_size: BLOCK_SIZE,
                    },
                ],
            };
            let mut layers = vec![Cursor::new(l0), Cursor::new(l1)];
            ext4::convert_oci_layers_to_erofs(&mut layers, BlockAdapter::new(&hw, rt), &opts)
                .unwrap();
        })
        .await
        .unwrap();

        // Drain to S3 + persist manifest, then read back the EROFS superblock
        // through a fresh cold handler over the same store.
        for _ in 0..100 {
            let s = cache.flush_to_s3(&cs, &pic, &vm).await.unwrap();
            if s.blocks_claimed == 0 {
                break;
            }
        }
        let manifest_data = vm.read().serialize().unwrap();
        cs.seed_manifest("bases/erofs-test", manifest_data)
            .await
            .unwrap();

        let cold_temp = tempfile::TempDir::new().unwrap();
        let cold_cache = Arc::new(
            WriteCache::open_fresh_active(WriteCacheConfig {
                cache_dir: cold_temp.path().to_path_buf(),
                device_name: "erofs-cold".into(),
                device_size,
                block_size: BLOCK_SIZE as usize,
            })
            .unwrap(),
        );
        let cold_clean: Arc<dyn BlockCache> =
            Arc::new(crate::block::cache::SimpleBlockCache::new(64 * 1024 * 1024));
        let cold = Arc::new(BlockHandler::new(
            cold_cache,
            Arc::clone(&cs),
            cold_clean,
            Arc::new(PackIndexCache::open(cold_temp.path()).await.unwrap()),
            Arc::clone(&vm),
            device_size,
            true,
            Arc::new(ExportMetrics::new()),
            Arc::new(AtomicU64::new(0f64.to_bits())),
            Arc::new(Notify::const_new()),
            DEFAULT_FLUSH_THRESHOLD,
            None,
        ));
        // EROFS superblock magic lives at byte 1024 (block 0).
        let blk0 = cold.read(0, BLOCK_SIZE).await.unwrap();
        assert_eq!(
            &blk0[1024..1028],
            &[0xe2, 0xe1, 0xf5, 0xe0],
            "served EROFS magic"
        );
    }

    #[tokio::test]
    async fn test_bless_and_read_back() {
        let (store, cs) = test_store();

        // Create a 1MB image with known pattern (8 x 128KB blocks)
        let mut image = vec![0u8; 8 * BLOCK_SIZE as usize];
        for i in 0..8 {
            let start = i * BLOCK_SIZE as usize;
            image[start..start + BLOCK_SIZE as usize].fill((i + 1) as u8);
        }

        let stats = bless_bytes(&cs, "test-image", &image).await.unwrap();

        assert_eq!(stats.zero_blocks, 0);
        assert_eq!(stats.unique_blocks, 8);

        // Load VolumeManifest and verify
        let (manifest_data, _) = cs
            .get_manifest("bases/test-image")
            .await
            .unwrap()
            .expect("manifest should exist");
        let vm = VolumeManifest::deserialize(&manifest_data).unwrap();

        assert_eq!(vm.size, image.len() as u64);
        assert_eq!(vm.block_size, BLOCK_SIZE);
        // All 8 blocks fit in chunk 0 (128 MiB chunks, 1MB image)
        assert_eq!(vm.chunks.len(), 1);
        assert!(vm.chunks.contains_key(&0));

        // Get the pack_id for chunk 0
        let pack_ids = vm.chunk_pack_ids(0).unwrap();
        assert_eq!(pack_ids.len(), 1);
        let pack_id = pack_ids[0];

        // Fetch full pack and parse index
        let pack_bytes = fetch_pack_bytes(&store, "test", 0, pack_id).await;
        let entries = parse_pack_index(&pack_bytes).unwrap().entries;

        assert_eq!(entries.len(), 8);

        // Verify every block can be fetched and matches original data
        for entry in &entries {
            let block_index = entry.chunk_offset as usize;
            let original_start = block_index * BLOCK_SIZE as usize;
            let original_block = &image[original_start..original_start + BLOCK_SIZE as usize];

            // Extract and decompress the block from pack
            let compressed = extract_block(&pack_bytes, entry.offset, entry.comp_length).unwrap();
            let decompressed = decompress_block(compressed).unwrap();

            assert_eq!(blake3_128(&decompressed), entry.hash);
            assert_eq!(&decompressed[..], original_block);
        }
    }

    #[tokio::test]
    async fn test_bless_idempotent() {
        let (_, cs) = test_store();

        let mut image = vec![0u8; 4 * BLOCK_SIZE as usize];
        for i in 0..4 {
            image[i * BLOCK_SIZE as usize..(i + 1) * BLOCK_SIZE as usize].fill((i + 1) as u8);
        }

        // First bless
        let stats1 = bless_bytes(&cs, "idempotent", &image).await.unwrap();
        assert_eq!(stats1.unique_blocks, 4);
        assert!(stats1.packs_uploaded > 0);

        // Second bless of the same image under a different name -- no cross-base
        // dedup in v4, so all blocks are uploaded again as a self-contained base.
        let stats2 = bless_bytes(&cs, "idempotent-2", &image).await.unwrap();
        assert_eq!(
            stats2.unique_blocks, 4,
            "v4 bless uploads all blocks (no cross-base dedup)"
        );
        assert!(
            stats2.packs_uploaded > 0,
            "v4 bless creates packs for every base"
        );
    }

    #[tokio::test]
    async fn test_bless_sparse_image() {
        let (store, cs) = test_store();

        // 4-block image: first block has data, rest are zeros
        let mut image = vec![0u8; 4 * BLOCK_SIZE as usize];
        image[..BLOCK_SIZE as usize].fill(0xAB);

        let stats = bless_bytes(&cs, "sparse", &image).await.unwrap();

        assert_eq!(stats.zero_blocks, 3, "3 zero blocks should be skipped");
        assert_eq!(stats.unique_blocks, 1, "1 data block should be uploaded");
        assert_eq!(stats.packs_uploaded, 1);

        // Verify VolumeManifest only has 1 chunk entry (chunk 0 with 1 pack)
        let (manifest_data, _) = cs
            .get_manifest("bases/sparse")
            .await
            .unwrap()
            .expect("manifest should exist");
        let vm = VolumeManifest::deserialize(&manifest_data).unwrap();
        assert_eq!(vm.chunks.len(), 1);

        // Verify pack has 1 entry at chunk_offset 0
        let pack_ids = vm.chunk_pack_ids(0).unwrap();
        assert_eq!(pack_ids.len(), 1);

        let entries = fetch_pack_index(&store, "test", 0, pack_ids[0]).await;
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].chunk_offset, 0);
    }

    #[tokio::test]
    async fn test_bless_within_batch_dedup() {
        let (store, cs) = test_store();

        // 4-block image where block 0 and block 2 have identical content.
        // Within-batch dedup should store only 3 unique blocks in the pack.
        let mut image = vec![0u8; 4 * BLOCK_SIZE as usize];
        image[0..BLOCK_SIZE as usize].fill(0xAA); // block 0
        image[BLOCK_SIZE as usize..2 * BLOCK_SIZE as usize].fill(0xBB); // block 1
        image[2 * BLOCK_SIZE as usize..3 * BLOCK_SIZE as usize].fill(0xAA); // block 2 = same as block 0
        image[3 * BLOCK_SIZE as usize..4 * BLOCK_SIZE as usize].fill(0xCC); // block 3

        let stats = bless_bytes(&cs, "dedup-test", &image).await.unwrap();

        // All 4 blocks are non-zero and counted as unique (within-batch dedup
        // only affects pack assembly, not the stats counter)
        assert_eq!(stats.unique_blocks, 4);
        assert_eq!(stats.packs_uploaded, 1);

        // The pack must contain 4 entries — one per block offset — even though
        // blocks 0 and 2 share a hash. Every block offset needs a pack index
        // entry so the read path can resolve it; missing entries return zeros.
        let (manifest_data, _) = cs
            .get_manifest("bases/dedup-test")
            .await
            .unwrap()
            .expect("manifest should exist");
        let vm = VolumeManifest::deserialize(&manifest_data).unwrap();
        let pack_ids = vm.chunk_pack_ids(0).unwrap();
        assert_eq!(pack_ids.len(), 1);

        let entries = fetch_pack_index(&store, "test", 0, pack_ids[0]).await;
        assert_eq!(
            entries.len(),
            4,
            "every block offset must have a pack index entry, even with duplicate hashes"
        );

        // Verify all 4 offsets are present
        let offsets: Vec<u32> = entries.iter().map(|e| e.chunk_offset).collect();
        for expected in 0..4u32 {
            assert!(
                offsets.contains(&expected),
                "missing pack index entry for chunk_offset {}",
                expected,
            );
        }
    }

    #[tokio::test]
    async fn test_bless_self_contained_bases() {
        let (store, cs) = test_store();

        // Image A: 10 blocks of unique data
        let mut image_a = vec![0u8; 10 * BLOCK_SIZE as usize];
        for i in 0..10 {
            image_a[i * BLOCK_SIZE as usize..(i + 1) * BLOCK_SIZE as usize].fill((i + 1) as u8);
        }

        // Image B: first 8 blocks same as A, last 2 different
        let mut image_b = image_a.clone();
        image_b[8 * BLOCK_SIZE as usize..9 * BLOCK_SIZE as usize].fill(0xFE);
        image_b[9 * BLOCK_SIZE as usize..10 * BLOCK_SIZE as usize].fill(0xFF);

        // Bless A
        let stats_a = bless_bytes(&cs, "image-a", &image_a).await.unwrap();
        assert_eq!(stats_a.unique_blocks, 10);

        // Bless B -- v4 has no cross-base dedup, so all 10 blocks are uploaded
        let stats_b = bless_bytes(&cs, "image-b", &image_b).await.unwrap();
        assert_eq!(
            stats_b.unique_blocks, 10,
            "v4 bless uploads all blocks (self-contained)"
        );

        // Verify each base is independently readable
        for (name, image) in [("image-a", &image_a), ("image-b", &image_b)] {
            let (manifest_data, _) = cs
                .get_manifest(&format!("bases/{}", name))
                .await
                .unwrap()
                .expect("manifest should exist");
            let vm = VolumeManifest::deserialize(&manifest_data).unwrap();

            for (&chunk_idx, entry) in &vm.chunks {
                for &pack_id in &entry.packs {
                    let pack_bytes = fetch_pack_bytes(&store, "test", chunk_idx, pack_id).await;
                    let index = parse_pack_index(&pack_bytes).unwrap();

                    for pie in &index.entries {
                        let block_index = chunk_idx as usize * vm.blocks_per_chunk() as usize
                            + pie.chunk_offset as usize;
                        let original_start = block_index * BLOCK_SIZE as usize;
                        let original_block =
                            &image[original_start..original_start + BLOCK_SIZE as usize];

                        let compressed =
                            extract_block(&pack_bytes, pie.offset, pie.comp_length).unwrap();
                        let decompressed = decompress_block(compressed).unwrap();
                        assert_eq!(
                            &decompressed[..],
                            original_block,
                            "data mismatch at block {} in base {}",
                            block_index,
                            name,
                        );
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn test_bless_block_lookup_by_chunk_offset() {
        let (store, cs) = test_store();

        // Create a 4-block image with distinct patterns
        let mut image = vec![0u8; 4 * BLOCK_SIZE as usize];
        for i in 0..4 {
            image[i * BLOCK_SIZE as usize..(i + 1) * BLOCK_SIZE as usize].fill((i + 1) as u8);
        }

        bless_bytes(&cs, "lookup-test", &image).await.unwrap();

        let (manifest_data, _) = cs
            .get_manifest("bases/lookup-test")
            .await
            .unwrap()
            .expect("manifest should exist");
        let vm = VolumeManifest::deserialize(&manifest_data).unwrap();
        let pack_ids = vm.chunk_pack_ids(0).unwrap();
        let pack_bytes = fetch_pack_bytes(&store, "test", 0, pack_ids[0]).await;
        let index = parse_pack_index(&pack_bytes).unwrap();

        // Look up each block by chunk_offset and verify data
        for offset in 0..4u32 {
            let (hash, pack_offset, comp_length) = lookup_block_in_index(&index.entries, offset)
                .unwrap_or_else(|| panic!("block at chunk_offset {} not found", offset));

            let compressed = extract_block(&pack_bytes, pack_offset, comp_length).unwrap();
            let decompressed = decompress_block(compressed).unwrap();

            assert_eq!(blake3_128(&decompressed), hash);
            let expected = vec![(offset + 1) as u8; BLOCK_SIZE as usize];
            assert_eq!(decompressed, expected);
        }
    }

    /// A bless scratch manifest that cannot be removed fails a bless that succeeded and never replaces the error of one that failed; both are counted.
    #[tokio::test]
    async fn a_scratch_manifest_that_cannot_be_removed_fails_a_successful_bless() {
        use crate::failloud::{Leak, count, test_store::DeleteFailing};
        let fail = Arc::new(DeleteFailing::new("bless-oci-"));
        let cs =
            ContentStore::new_for_test(Arc::clone(&fail) as Arc<dyn ObjectStore>, "db/exports/pfx");
        cs.put_manifest("bless-oci-x", b"scratch".to_vec(), None)
            .await
            .unwrap();
        let before = count(Leak::ScratchManifest);
        let r = drop_scratch_manifest(&cs, "db", "bless-oci-x", Ok(())).await;
        assert!(
            r.is_err(),
            "a root left in the pool behind a success is a failure"
        );
        let r2 = drop_scratch_manifest(
            &cs,
            "db",
            "bless-oci-x",
            Err::<(), _>(anyhow::anyhow!("the bless failed")),
        )
        .await;
        assert_eq!(
            r2.unwrap_err().to_string(),
            "the bless failed",
            "the bless's own error stands"
        );
        assert!(count(Leak::ScratchManifest) >= before + 2);
        fail.heal();
        drop_scratch_manifest(&cs, "db", "bless-oci-x", Ok(()))
            .await
            .unwrap();
        assert!(
            !cs.head_manifest("bless-oci-x").await.unwrap(),
            "removed once the store heals"
        );
    }

    /// A sidecar that does not land fails the bless.
    #[tokio::test]
    async fn a_sidecar_that_does_not_land_fails_the_bless() {
        use crate::failloud::{Leak, count};
        let store = Arc::new(PutFailing {
            inner: InMemory::new(),
        });
        let cs = ContentStore::new_for_test(store as Arc<dyn ObjectStore>, "db/exports/pfx");
        let before = count(Leak::Sidecar);
        let r =
            record_profile_sidecars(&cs, "base", Some("fp"), "ext4", 0, &[], &[], "/", &[], None)
                .await;
        assert!(r.is_err(), "the runspec could not be written");
        assert!(count(Leak::Sidecar) > before);
    }

    /// An object store whose every PUT fails.
    #[derive(Debug)]
    struct PutFailing {
        inner: InMemory,
    }
    impl std::fmt::Display for PutFailing {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "PutFailing")
        }
    }
    #[async_trait::async_trait]
    impl ObjectStore for PutFailing {
        async fn put_opts(
            &self,
            _: &ObjectPath,
            _: object_store::PutPayload,
            _: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            Err(object_store::Error::Generic {
                store: "PutFailing",
                source: Box::new(std::io::Error::other("simulated put failure")),
            })
        }
        async fn put_multipart_opts(
            &self,
            l: &ObjectPath,
            o: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(l, o).await
        }
        async fn get_opts(
            &self,
            l: &ObjectPath,
            o: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(l, o).await
        }
        async fn delete(&self, l: &ObjectPath) -> object_store::Result<()> {
            self.inner.delete(l).await
        }
        fn list(
            &self,
            p: Option<&ObjectPath>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(p)
        }
        async fn list_with_delimiter(
            &self,
            p: Option<&ObjectPath>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(p).await
        }
        async fn copy(&self, a: &ObjectPath, b: &ObjectPath) -> object_store::Result<()> {
            self.inner.copy(a, b).await
        }
        async fn copy_if_not_exists(
            &self,
            a: &ObjectPath,
            b: &ObjectPath,
        ) -> object_store::Result<()> {
            self.inner.copy_if_not_exists(a, b).await
        }
    }
}
