/// OCI pull pipeline: registry → tar stream → ext4 → GlideFS block storage.
///
/// Pulls image layers from an OCI registry and merges them into a single ext4
/// filesystem on GlideFS blocks. Layers are downloaded to temp files, then
/// merged respecting OCI whiteout semantics (`.wh.*` and opaque whiteouts).
use std::io::{self, Read, Seek, Write};
use std::sync::Arc;

use flate2::read::MultiGzDecoder;
use glidefs_kernels::layer_blob::{Blob, blob_verdict};
use oci_registry::{Credentials, OciDescriptor, Reference, ResolvedImage};
use sha2::{Digest, Sha256};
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
        let (mut adapter, ranges) =
            ext4::convert_oci_layers_to_ext4_with_boot_blocks(&mut layer_files, adapter, &convert_opts)?;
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

/// The layer media types this crate decodes: a gzip'd tar, under its OCI and Docker names.
const GZIP_LAYER_MEDIA_TYPES: [&str; 4] = [
    "application/vnd.oci.image.layer.v1.tar+gzip",
    "application/vnd.oci.image.layer.nondistributable.v1.tar+gzip",
    "application/vnd.docker.image.rootfs.diff.tar.gzip",
    "application/vnd.docker.image.rootfs.foreign.diff.tar.gzip",
];

/// Refuse, by name and before any byte is fetched, a layer this crate cannot read and check.
fn check_readable(layer: &OciDescriptor) -> io::Result<()> {
    let refuse = |what: &str, value: &str| {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            format!("layer {}: unsupported {what} '{value}'", layer.digest),
        ))
    };
    if !GZIP_LAYER_MEDIA_TYPES.contains(&layer.media_type.as_str()) {
        return refuse("media type", &layer.media_type);
    }
    match layer.digest.split_once(':') {
        Some(("sha256", _)) => Ok(()),
        _ => refuse("digest algorithm", &layer.digest),
    }
}

/// Download and decompress a single layer to a seekable temp file. The file is returned only when [`read_layer_blob`] accepted the
/// whole blob, so nothing is published or stored from a blob that was not checked.
pub async fn pull_layer_to_tempfile(
    client: &oci_registry::RegistryClient,
    image: &Reference,
    layer: &OciDescriptor,
    auth: &Credentials,
) -> Result<std::fs::File, PullError> {
    check_readable(layer)?;
    let stream = client.pull_layer(image, layer, auth).await?;
    let async_reader = StreamReader::new(stream);
    let layer = layer.clone();

    let file = tokio::task::spawn_blocking(move || {
        let sync_reader = tokio_util::io::SyncIoBridge::new(async_reader);
        let mut tmpfile = tempfile::tempfile()?;
        read_layer_blob(sync_reader, &layer, &mut tmpfile, DEFAULT_MAX_LAYER_DECOMPRESSED_BYTES)?;
        tmpfile.seek(io::SeekFrom::Start(0))?;
        Ok::<_, io::Error>(tmpfile)
    })
    .await
    .map_err(|e| PullError::Io(io::Error::other(format!("task panicked: {e}"))))?;

    Ok(file?)
}

/// Counts and hashes every byte read from a blob and remembers its end. After the end the source is not polled again.
struct BlobSource<R> {
    inner: R,
    sha256: Sha256,
    read: u64,
    at_end: bool,
}

impl<R: Read> Read for BlobSource<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.at_end || buf.is_empty() {
            return Ok(0);
        }
        let n = self.inner.read(buf)?;
        self.at_end = n == 0;
        self.read += n as u64;
        self.sha256.update(&buf[..n]);
        Ok(n)
    }
}

/// The one reader of a layer blob: decompress `src` into `dst`, every gzip member of it, and answer `Ok` only when every compressed
/// byte was read and their sha256 and count are the manifest's (`layer_blob::blob_verdict`). `dst` holds unchecked bytes until then.
///
/// `cap` bounds the decompressed size over all members (a decompression bomb). The source is read at most one byte past the declared
/// size, so a registry that never ends the stream cannot hold the bless.
fn read_layer_blob<R: Read, W: Write>(src: R, layer: &OciDescriptor, dst: &mut W, cap: u64) -> io::Result<u64> {
    let label = &layer.digest;
    let named = |e: io::Error| io::Error::new(e.kind(), format!("layer {label}: {e}"));
    let limit = u64::try_from(layer.size).unwrap_or(0).saturating_add(1);
    let mut src = BlobSource { inner: src.take(limit), sha256: Sha256::new(), read: 0, at_end: false };
    let decoded = {
        #[cfg(not(feature = "mut_oci12_one_member"))]
        let decoder = MultiGzDecoder::new(&mut src);
        // Today: the first member's trailer ends the layer.
        #[cfg(feature = "mut_oci12_one_member")]
        let decoder = flate2::read::GzDecoder::new(&mut src);
        io::copy(&mut decoder.take(cap.saturating_add(1)), dst)
    };
    let written = decoded.map_err(named)?;
    if written > cap {
        warn!(
            layer = %label,
            cap_bytes = cap,
            "layer decompression hit the cap — refusing as possible decompression bomb",
        );
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("layer {label}: decompressed size exceeds {cap}-byte cap (possible decompression bomb)"),
        ));
    }
    // Whatever the decoder did not ask for is still part of the blob.
    io::copy(&mut src, &mut io::sink()).map_err(named)?;

    let computed = format!("sha256:{:x}", src.sha256.finalize());
    match blob_verdict(src.at_end, src.read, layer.size, computed.as_bytes(), layer.digest.as_bytes()) {
        Blob::Accept => Ok(written),
        refused => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "layer {label}: the blob read is not the one the manifest names ({refused:?}: read {} bytes with digest {computed}, the manifest says {} bytes)",
                src.read, layer.size,
            ),
        )),
    }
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
    use flate2::write::GzEncoder;
    use flate2::Compression;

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

    fn descriptor(blob: &[u8]) -> OciDescriptor {
        OciDescriptor {
            media_type: GZIP_LAYER_MEDIA_TYPES[0].to_string(),
            digest: format!("sha256:{:x}", Sha256::digest(blob)),
            size: blob.len() as i64,
            ..Default::default()
        }
    }

    fn gz(data: &[u8]) -> Vec<u8> {
        let mut enc = GzEncoder::new(Vec::new(), Compression::best());
        enc.write_all(data).unwrap();
        enc.finish().unwrap()
    }

    const CAP: u64 = 4 * 1024 * 1024;

    #[test]
    fn a_layer_under_the_cap_is_read() {
        let blob = make_zero_gz(1024 * 1024);
        let mut dst = Vec::new();
        let written = read_layer_blob(&blob[..], &descriptor(&blob), &mut dst, CAP).expect("under cap");
        assert_eq!(written, 1024 * 1024);
        assert_eq!(dst.len(), 1024 * 1024);
    }

    /// OCI-12 (`mut_oci12_one_member`): a layer of several gzip members (eStargz) is the concatenation of all of them.
    #[test]
    fn a_layer_of_several_gzip_members_is_read_whole() {
        let blob = [gz(b"first member "), gz(b"second member "), gz(b""), gz(b"last")].concat();
        let mut dst = Vec::new();
        read_layer_blob(&blob[..], &descriptor(&blob), &mut dst, CAP).expect("a well-formed blob");
        assert_eq!(String::from_utf8_lossy(&dst), "first member second member last");
    }

    /// OCI-12 (`mut_oci12_today`): a short blob (cut at a member boundary, where the decoder sees a whole stream), a long one, another
    /// layer, a wrong or negative size and bytes after the last member are all refused.
    #[test]
    fn a_blob_that_is_not_the_manifests_is_refused() {
        let first = gz(b"first member ");
        let blob = [first.clone(), gz(b"second member")].concat();
        let other = gz(b"another layer");
        let padded = [blob.clone(), vec![0; 512]].concat();
        let named = descriptor(&blob);
        for (what, served, layer) in [
            ("short", first, named.clone()),
            ("long", [blob.clone(), gz(b"appended")].concat(), named.clone()),
            ("other", other.clone(), OciDescriptor { size: other.len() as i64, ..named.clone() }),
            ("negative size", blob.clone(), OciDescriptor { size: -1, ..named.clone() }),
            ("size too large", blob.clone(), OciDescriptor { size: named.size + 1, ..named.clone() }),
            ("padded", padded.clone(), descriptor(&padded)),
        ] {
            assert!(read_layer_blob(&served[..], &layer, &mut Vec::new(), CAP).is_err(), "{what} was accepted");
        }
    }

    /// The cap covers all members together.
    #[test]
    fn a_bomb_split_over_members_is_refused() {
        let blob = [make_zero_gz(700 * 1024), make_zero_gz(700 * 1024)].concat();
        let mut dst = Vec::new();
        let err = read_layer_blob(&blob[..], &descriptor(&blob), &mut dst, 1024 * 1024).expect_err("bomb must be rejected");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(err.to_string().contains("possible decompression bomb"), "{err}");
        assert!(dst.len() <= 1024 * 1024 + 1);
    }

    #[test]
    fn corrupt_gzip_is_refused() {
        let garbage = vec![0xDEu8; 1024];
        let err = read_layer_blob(&garbage[..], &descriptor(&garbage), &mut Vec::new(), CAP).expect_err("corrupt gzip");
        assert!(!err.to_string().contains("possible decompression bomb"));
    }

    #[test]
    fn a_layer_that_cannot_be_decoded_is_refused_by_name() {
        for media_type in ["application/vnd.oci.image.layer.v1.tar+zstd", "application/vnd.oci.image.layer.v1.tar"] {
            let e = check_readable(&OciDescriptor { media_type: media_type.to_string(), ..descriptor(b"x") }).expect_err("refused");
            assert!(e.to_string().contains(media_type), "{e}");
        }
        let sha512 = OciDescriptor { digest: "sha512:00".to_string(), ..descriptor(b"x") };
        assert!(check_readable(&sha512).expect_err("refused").to_string().contains("sha512"));
        for media_type in GZIP_LAYER_MEDIA_TYPES {
            check_readable(&OciDescriptor { media_type: media_type.to_string(), ..descriptor(b"x") }).expect("readable");
        }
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
        let object_store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let content_store = Arc::new(ContentStore::new_for_test(Arc::clone(&object_store), "test"));
        let clean_cache: Arc<dyn crate::block::cache::BlockCache> = Arc::new(SimpleBlockCache::new(64 * 1024 * 1024));
        let pack_index_cache = Arc::new(PackIndexCache::open(temp_dir.path()).await.unwrap());
        let volume_manifest = Arc::new(parking_lot::RwLock::new(VolumeManifest::new(device_size, 4096)));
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
        match pull_image(&client, &image, &Credentials::Anonymous, resolved, handler, IngestOptions::default(), None).await {
            Ok((r, _)) => assert_eq!(r.manifest_digest(), "sha256:given"),
            Err(PullError::Registry(e)) => panic!("the tag was resolved again: {e}"),
            Err(_) => {}
        }
    }

    /// A registry that answers `/v2/` and serves `blob` for every blob GET, whatever digest was asked for.
    async fn registry(blob: Vec<u8>) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            while let Ok((mut conn, _)) = listener.accept().await {
                let blob = blob.clone();
                tokio::spawn(async move {
                    let mut request = Vec::new();
                    let mut buf = [0u8; 4096];
                    while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                        match conn.read(&mut buf).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => request.extend_from_slice(&buf[..n]),
                        }
                    }
                    let body = if request.starts_with(b"GET /v2/ ") { Vec::new() } else { blob };
                    let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len());
                    let _ = conn.write_all(head.as_bytes()).await;
                    let _ = conn.write_all(&body).await;
                    let _ = conn.shutdown().await;
                });
            }
        });
        addr
    }

    /// Pull the layer `named` from a registry that serves `served`: the decompressed bytes, or the error.
    async fn pull(served: &[u8], named: &[u8]) -> Result<String, String> {
        use sha2::Digest as _;
        let addr = registry(served.to_vec()).await;
        let client = oci_registry::RegistryClient::with_config(oci_registry::ClientConfig {
            protocol: oci_registry::ClientProtocol::Http,
            ..Default::default()
        });
        let image: Reference = format!("{addr}/repo:tag").parse().unwrap();
        let layer = OciDescriptor {
            media_type: "application/vnd.oci.image.layer.v1.tar+gzip".to_string(),
            digest: format!("sha256:{:x}", sha2::Sha256::digest(named)),
            size: named.len() as i64,
            ..Default::default()
        };
        let mut file = pull_layer_to_tempfile(&client, &image, &layer, &Credentials::Anonymous).await.map_err(|e| e.to_string())?;
        let mut out = String::new();
        file.read_to_string(&mut out).unwrap();
        Ok(out)
    }

    fn member(data: &[u8]) -> Vec<u8> {
        let mut enc = GzEncoder::new(Vec::new(), Compression::best());
        enc.write_all(data).unwrap();
        enc.finish().unwrap()
    }

    /// OCI-12: what a pull returns is the whole blob the manifest names, or an error.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_pulled_layer_is_the_whole_named_blob_or_an_error() {
        let blob = [member(b"first member "), member(b"second member")].concat();
        assert_eq!(pull(&blob, &blob).await, Ok("first member second member".to_string()), "every member");
        let other = member(b"not the layer");
        let got = pull(&other, &blob).await;
        assert!(got.is_err(), "another blob than the manifest's was accepted: {got:?}");
        let got = pull(&member(b"first member "), &blob).await;
        assert!(got.is_err(), "a blob cut at a member boundary was accepted: {got:?}");
    }
}
