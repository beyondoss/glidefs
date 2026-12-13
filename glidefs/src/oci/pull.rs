/// OCI pull pipeline: registry → tar stream → ext4 → GlideFS block storage.
///
/// Pulls image layers from an OCI registry and merges them into a single ext4
/// filesystem on GlideFS blocks. Layers are downloaded to temp files, then
/// merged respecting OCI whiteout semantics (`.wh.*` and opaque whiteouts).
use std::io::{self, Read, Seek, Write};
use std::sync::Arc;

use flate2::read::GzDecoder;
use oci_registry::{Credentials, OciDescriptor, Reference, ResolvedImage};
use tokio_util::io::StreamReader;
use tracing::{debug, warn};

use crate::block::handler::BlockHandler;
use crate::oci::ingest::IngestOptions;

/// Hard cap on decompressed bytes per OCI layer. A malicious image can pack
/// a multi-GB stream of zeros into a few-byte gzip blob; without a cap,
/// `io::copy(GzDecoder, tmpfile)` writes all of it to disk and either fills
/// the volume or OOMs the daemon. 16 GiB is generous enough for legitimate
/// container layers (real images rarely exceed 1–2 GB per layer) while
/// keeping a malicious blob from being able to wedge the host.
///
/// Note: this caps the *decompressed* size, not the network transfer. The
/// registry client also enforces its own connect/read timeouts.
pub const DEFAULT_MAX_LAYER_DECOMPRESSED_BYTES: u64 = 16 * 1024 * 1024 * 1024;

/// Pull an OCI image from a registry and ingest its layers into GlideFS blocks.
///
/// All layers are downloaded and decompressed to temp files, then merged into
/// a single ext4 filesystem using OCI layer semantics (topmost layer wins,
/// whiteouts delete lower-layer entries).
/// How to produce a non-EROFS base's precise boot set during `pull_image`.
/// `None` (passed as no `BootSet`) emits nothing.
pub struct BootSet {
    /// Run the image once and capture its REAL boot set (fanotify); else use the
    /// static ELF-closure seed. Profiling needs root + an arch-compatible
    /// entrypoint and falls back to static on failure.
    pub profile: bool,
    /// Scratch dir for the profile run (rootfs extraction). Unused when `!profile`.
    pub scratch: std::path::PathBuf,
}

///
/// The caller resolves the tag once and passes the result: its device size, uuid and config come from the same manifest as the bytes written
/// here. A tag the registry moves in between cannot change what is pulled (layers are fetched by digest).
pub async fn pull_image(
    client: &oci_registry::RegistryClient,
    image: &Reference,
    auth: &Credentials,
    resolved: ResolvedImage,
    handler: Arc<BlockHandler>,
    options: IngestOptions,
    boot_set: Option<BootSet>,
) -> Result<(ResolvedImage, Vec<u64>), PullError> {
    // Today (`pull.rs:52`, `bless.rs:273`, `router.rs:2956`): the tag is resolved again here.
    #[cfg(feature = "mut_oci1_today")]
    let resolved = {
        let _ = resolved;
        client.resolve(image, auth).await?
    };

    debug!(
        layers = resolved.layers().len(),
        digest = resolved.manifest_digest(),
        "resolved image, pulling layers"
    );

    // Download all layers to seekable temp files (decompressed).
    let mut layer_files = Vec::with_capacity(resolved.layers().len());
    for (i, layer) in resolved.layers().iter().enumerate() {
        debug!(
            layer = i,
            digest = layer.digest,
            size = layer.size,
            "pulling layer"
        );
        let file = pull_layer_to_tempfile(client, image, layer, auth).await?;
        layer_files.push(file);
    }

    // Merge all layers into a single ext4 filesystem. When a boot set is
    // requested, select its paths (profiled real boot, or the static ELF-closure
    // seed) and hand them to the writer as PriorityOrder; ext4 can't reorder them
    // contiguously (unlike EROFS), so it instead REPORTS where it placed them and
    // the server precisely warms those scattered device blocks at open.
    let writer_options = options.writer_options.clone();
    let config = resolved.config().to_vec();
    let boot_blocks = tokio::task::spawn_blocking(move || -> io::Result<Vec<u64>> {
        let rt = tokio::runtime::Handle::current();
        let adapter = super::BlockAdapter::new(&handler, rt);
        let mut writer_options = writer_options;
        if let Some(bs) = &boot_set {
            let boot_paths = crate::oci::boot_set::select_boot_paths(
                &config,
                &mut layer_files,
                bs.profile,
                &bs.scratch,
            );
            if !boot_paths.is_empty() {
                writer_options.push(ext4::writer::WriterOption::PriorityOrder(boot_paths));
            }
        }
        let convert_opts = ext4::tar_convert::ConvertOptions {
            writer_options,
            ..Default::default()
        };
        let (mut adapter, ranges) = ext4::convert_oci_layers_to_ext4_with_boot_blocks(
            &mut layer_files,
            adapter,
            &convert_opts,
        )?;
        adapter.flush()?;
        Ok(boot_ranges_to_blocks(&ranges))
    })
    .await
    .map_err(|e| PullError::Io(io::Error::other(format!("task panicked: {e}"))))??;

    Ok((resolved, boot_blocks))
}

/// Convert the ext4 writer's boot-set byte ranges `(device_offset, len)` to the
/// sorted, deduplicated set of device block indices they touch (the block layer
/// is positional, so byte offset / block size = block index).
fn boot_ranges_to_blocks(ranges: &[(u64, u64)]) -> Vec<u64> {
    use crate::oci::ext4_store::BLOCK_SIZE;
    let bs = u64::from(BLOCK_SIZE);
    let mut set = std::collections::BTreeSet::new();
    for &(off, len) in ranges {
        if len == 0 {
            continue;
        }
        let first = off / bs;
        let last = (off + len - 1) / bs;
        for b in first..=last {
            set.insert(b);
        }
    }
    set.into_iter().collect()
}

/// Download and decompress a single layer to a seekable temp file.
pub async fn pull_layer_to_tempfile(
    client: &oci_registry::RegistryClient,
    image: &Reference,
    layer: &OciDescriptor,
    auth: &Credentials,
) -> Result<std::fs::File, PullError> {
    let stream = client.pull_layer(image, layer, auth).await?;
    let async_reader = StreamReader::new(stream);
    let layer_digest = layer.digest.clone();

    let file = tokio::task::spawn_blocking(move || {
        let sync_reader = tokio_util::io::SyncIoBridge::new(async_reader);
        let mut tmpfile = tempfile::tempfile()?;
        bounded_gz_copy(
            sync_reader,
            &mut tmpfile,
            DEFAULT_MAX_LAYER_DECOMPRESSED_BYTES,
            &layer_digest,
        )?;
        tmpfile.seek(io::SeekFrom::Start(0))?;
        Ok::<_, io::Error>(tmpfile)
    })
    .await
    .map_err(|e| PullError::Io(io::Error::other(format!("task panicked: {e}"))))?;

    Ok(file?)
}

/// Stream gzip data from `src` into `dst`, capped at `cap` decompressed bytes.
///
/// Uses `Read::take(cap + 1)` so we can distinguish "source ended at or under
/// the cap" from "source had more bytes but we stopped" — the latter is the
/// bomb signal. `layer_label` is included in the error / log for diagnostics.
fn bounded_gz_copy<R: Read, W: Write>(
    src: R,
    dst: &mut W,
    cap: u64,
    layer_label: &str,
) -> io::Result<u64> {
    let mut bounded = GzDecoder::new(src).take(cap.saturating_add(1));
    let written = io::copy(&mut bounded, dst)?;
    if written > cap {
        warn!(
            layer = %layer_label,
            cap_bytes = cap,
            "layer decompression hit the cap — refusing as possible decompression bomb",
        );
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "layer {layer_label}: decompressed size exceeds {cap}-byte cap (possible decompression bomb)",
            ),
        ));
    }
    Ok(written)
}

#[derive(Debug, thiserror::Error)]
pub enum PullError {
    #[error("registry: {0}")]
    Registry(#[from] oci_registry::Error),

    #[error("io: {0}")]
    Io(#[from] io::Error),
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::Compression;
    use flate2::write::GzEncoder;

    /// Build a gzip blob whose decompressed output is `decompressed_size`
    /// bytes of zeros — i.e. a minimal decompression bomb.
    fn make_zero_gz(decompressed_size: usize) -> Vec<u8> {
        let mut enc = GzEncoder::new(Vec::new(), Compression::best());
        let chunk = [0u8; 64 * 1024];
        let mut remaining = decompressed_size;
        while remaining > 0 {
            let n = remaining.min(chunk.len());
            enc.write_all(&chunk[..n]).unwrap();
            remaining -= n;
        }
        enc.finish().unwrap()
    }

    #[test]
    fn bounded_gz_copy_accepts_layer_under_cap() {
        // 1 MB of zeros, cap at 4 MB — should pass.
        let gz = make_zero_gz(1024 * 1024);
        let mut dst = Vec::new();
        let written =
            bounded_gz_copy(&gz[..], &mut dst, 4 * 1024 * 1024, "test-ok").expect("under cap");
        assert_eq!(written, 1024 * 1024);
        assert_eq!(dst.len(), 1024 * 1024);
    }

    #[test]
    fn bounded_gz_copy_rejects_bomb_over_cap() {
        // 2 MB of zeros compresses to a few KB; cap at 1 MB → bomb.
        let gz = make_zero_gz(2 * 1024 * 1024);
        let mut dst = Vec::new();
        let err = bounded_gz_copy(&gz[..], &mut dst, 1024 * 1024, "test-bomb")
            .expect_err("bomb must be rejected");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(
            err.to_string().contains("possible decompression bomb"),
            "error message should flag bomb, got: {err}",
        );
        // dst received up to cap+1 bytes before the error fired.
        assert!(dst.len() >= 1024 * 1024);
        assert!(dst.len() <= 1024 * 1024 + 1);
    }

    #[test]
    fn bounded_gz_copy_propagates_io_error_for_corrupt_gzip() {
        // Random bytes that aren't valid gzip → decoder errors.
        let garbage = vec![0xDEu8; 1024];
        let mut dst = Vec::new();
        let err = bounded_gz_copy(&garbage[..], &mut dst, 1024 * 1024, "test-corrupt")
            .expect_err("corrupt gzip should error");
        // Not our bomb error — should be an underlying decode error.
        assert!(!err.to_string().contains("possible decompression bomb"));
    }

    /// OCI-1 (`mut_oci1_today`): a pull uses the manifest it was given and does not resolve the tag again (the registry here is unreachable,
    /// so a second resolve is an error).
    #[tokio::test]
    async fn a_pull_uses_the_manifest_it_was_given() {
        use crate::block::cache::SimpleBlockCache;
        use crate::block::content_store::ContentStore;
        use crate::block::metrics::ExportMetrics;
        use crate::block::pack::DEFAULT_FLUSH_THRESHOLD;
        use crate::block::pack_index_cache::PackIndexCache;
        use crate::block::volume_manifest::VolumeManifest;
        use crate::block::write_cache::{WriteCache, WriteCacheConfig};
        use std::sync::atomic::AtomicU64;

        let device_size = 64 * 1024 * 1024;
        let temp_dir = tempfile::TempDir::new().unwrap();
        let object_store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let content_store = Arc::new(ContentStore::new_for_test(
            Arc::clone(&object_store),
            "test",
        ));
        let clean_cache: Arc<dyn crate::block::cache::BlockCache> =
            Arc::new(SimpleBlockCache::new(64 * 1024 * 1024));
        let pack_index_cache = Arc::new(PackIndexCache::open(temp_dir.path()).await.unwrap());
        let volume_manifest = Arc::new(parking_lot::RwLock::new(VolumeManifest::new(
            device_size,
            4096,
        )));
        let cache = WriteCache::open(WriteCacheConfig {
            cache_dir: temp_dir.path().to_path_buf(),
            device_name: "pull-test".to_string(),
            device_size,
            block_size: 4096,
        })
        .unwrap()
        .skip_recovery_for_test();
        let handler = Arc::new(BlockHandler::new(
            Arc::new(cache),
            content_store,
            clean_cache,
            pack_index_cache,
            volume_manifest,
            device_size,
            false,
            Arc::new(ExportMetrics::new()),
            Arc::new(AtomicU64::new(0f64.to_bits())),
            Arc::new(tokio::sync::Notify::const_new()),
            DEFAULT_FLUSH_THRESHOLD,
            None,
        ));
        let client = oci_registry::RegistryClient::new();
        let image: Reference = "127.0.0.1:1/never/there:tag".parse().unwrap();
        let resolved = ResolvedImage::fixture("sha256:given", b"{}".to_vec(), vec![]);
        match pull_image(
            &client,
            &image,
            &Credentials::Anonymous,
            resolved,
            handler,
            IngestOptions::default(),
            None,
        )
        .await
        {
            Ok((r, _)) => assert_eq!(r.manifest_digest(), "sha256:given"),
            Err(PullError::Registry(e)) => panic!("the tag was resolved again: {e}"),
            Err(_) => {}
        }
    }
}
