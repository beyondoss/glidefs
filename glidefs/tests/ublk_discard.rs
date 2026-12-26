//! Trims sent by a real kernel through a real `/dev/ublkbN`: `blkdiscard` of ranges on and off the block grid, then an ext4 mounted with
//! `-o discard` whose deleted files leave `stored_bytes`. Once over the copy transport and once over the best one the kernel has.
//!
//! Needs root, a kernel with ublk (`/dev/ublk-control`), `blkdiscard`, `mkfs.ext4` and `mount`; without them it fails, it does not skip:
//! `cargo test --features ublk,test-utils --test ublk_discard -- --ignored --test-threads=1`.
#![cfg(target_os = "linux")]
#![allow(clippy::unwrap_used, clippy::panic)]

use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use glidefs::block::cache::SimpleBlockCache;
use glidefs::block::pack::DEFAULT_FLUSH_THRESHOLD;
use glidefs::block::router::{ExportRouter, RouterConfig};
use glidefs::block::ublk::UblkServer;
use glidefs::config::ExportConfig;
use object_store::memory::InMemory;
use tempfile::TempDir;

const B: u64 = 128 * 1024;
const NAME: &str = "discard-test";

fn run(program: &str, args: &[&str]) {
    let out = Command::new(program).args(args).output().unwrap_or_else(|e| panic!("{program}: {e}"));
    assert!(out.status.success(), "{program} {args:?}: {}", String::from_utf8_lossy(&out.stderr));
}

/// The device past the page cache, whose pages `blkdiscard` may leave behind.
fn direct(dev: &Path) -> std::fs::File {
    std::fs::OpenOptions::new().read(true).write(true).custom_flags(libc::O_DIRECT).open(dev).unwrap()
}

/// A buffer O_DIRECT takes: `len` bytes on a 4 KiB boundary, each of them `byte`.
struct Aligned(Vec<u8>, usize);

impl Aligned {
    fn of(len: usize, byte: u8) -> Self {
        let raw = vec![byte; len + 4096];
        let skip = raw.as_ptr().align_offset(4096);
        Aligned(raw, skip)
    }
    fn bytes(&mut self) -> &mut [u8] {
        let end = self.1 + self.0.len() - 4096;
        &mut self.0[self.1..end]
    }
}

struct Volume {
    router: Arc<ExportRouter>,
    server: UblkServer,
    dev: PathBuf,
    _dir: TempDir,
}

impl Volume {
    async fn new(copy: bool) -> Volume {
        // SAFETY: geteuid takes nothing and cannot fail.
        assert_eq!(unsafe { libc::geteuid() }, 0, "needs root");
        assert!(Path::new("/dev/ublk-control").exists(), "needs a kernel with ublk");
        let dir = TempDir::new().unwrap();
        let config = RouterConfig {
            object_store: Arc::new(InMemory::new()),
            db_path: "test".to_string(),
            cache_dir: dir.path().to_path_buf(),
            block_size: B as usize,
            clean_cache: Arc::new(SimpleBlockCache::new(64 << 20)),
            pack_index_cache: None,
            max_s3_uploads: 8,
            max_s3_downloads: 16,
            default_flush_threshold: DEFAULT_FLUSH_THRESHOLD,
            ublk_nr_queues: 1,
            ublk_max_devices: None,
            nbd_dead_conn_timeout: 0,
            max_exports: 10,
            base_cache_bytes: glidefs::block::base_cache::DEFAULT_BASE_CACHE_BYTES,
            profile: None,
        };
        let router = Arc::new(ExportRouter::new(config).await.unwrap());
        let export = ExportConfig {
            name: NAME.to_string(),
            size_gb: 0.5,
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
        router.create_export(export, false, None, None).await.unwrap();
        let mut server = UblkServer::new();
        if copy {
            server.force_user_copy_transport();
        }
        println!("copy transport asked for: {copy}; the kernel offers zero copy: {}", server.kernel_features().zero_copy);
        let dev = server.add_device(NAME, router.get_handler(NAME).await.unwrap(), None).await.unwrap();
        Volume { router, server, dev, _dir: dir }
    }

    /// The volume's data in the store once everything written so far is there.
    async fn stored(&self) -> u64 {
        self.router.drain_export(NAME).await.unwrap();
        self.router.get_export_info(NAME).await.unwrap().stored_bytes.unwrap()
    }

    async fn end(mut self) {
        self.server.shutdown().await.unwrap();
        self.router.shutdown().await.unwrap();
    }
}

/// Runs `f` off the runtime, whose threads serve the device.
async fn blocking<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    tokio::task::spawn_blocking(f).await.unwrap()
}

async fn raw_ranges(copy: bool) {
    let v = Volume::new(copy).await;
    let queue = PathBuf::from("/sys/block").join(v.dev.file_name().unwrap()).join("queue");
    let limit = |name: &str| std::fs::read_to_string(queue.join(name)).unwrap().trim().parse::<u64>().unwrap();
    assert_eq!((limit("discard_granularity"), limit("discard_max_bytes")), (B, 128 << 20));

    let dev = v.dev.clone();
    blocking(move || direct(&dev).write_all_at(Aligned::of(16 * B as usize, 0xA5).bytes(), 0).unwrap()).await;
    // Beside the first bytes, still local, then with everything in the store.
    let dev = v.dev.clone();
    blocking(move || run("blkdiscard", &["-o", &B.to_string(), "-l", &(2 * B).to_string(), dev.to_str().unwrap()])).await;
    assert_eq!(v.stored().await, 14 * B);
    // From inside block 5 to inside block 9, and a piece of block 12.
    let dev = v.dev.clone();
    blocking(move || {
        run("blkdiscard", &["-o", &(5 * B + 4096).to_string(), "-l", &(4 * B).to_string(), dev.to_str().unwrap()]);
        run("blkdiscard", &["-o", &(12 * B + 512).to_string(), "-l", "8192", dev.to_str().unwrap()]);
        let mut got = Aligned::of(16 * B as usize, 1);
        direct(&dev).read_exact_at(got.bytes(), 0).unwrap();
        for (b, block) in got.bytes().chunks(B as usize).enumerate() {
            let want = if matches!(b, 1 | 2 | 6 | 7 | 8) { 0 } else { 0xA5 };
            assert!(block.iter().all(|x| *x == want), "block {b}");
        }
    })
    .await;
    assert_eq!(v.stored().await, 11 * B);
    let dev = v.dev.clone();
    blocking(move || run("blkdiscard", &[dev.to_str().unwrap()])).await;
    assert_eq!(v.stored().await, 0, "the whole device");
    v.end().await;
}

/// Bytes no codec makes small, a different file for each `n`.
fn content(n: u64) -> Vec<u8> {
    let mut x = n + 1;
    (0..512 * 1024)
        .flat_map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x.to_le_bytes()
        })
        .collect()
}

async fn ext4(copy: bool) {
    let v = Volume::new(copy).await;
    let at = TempDir::new().unwrap();
    let (dev, dir) = (v.dev.to_str().unwrap().to_string(), at.path().to_str().unwrap().to_string());
    let (d, m) = (dev.clone(), dir.clone());
    blocking(move || {
        run("mkfs.ext4", &["-q", "-F", &d]);
        run("mount", &["-o", "discard", &d, &m]);
        for n in 0..50 {
            std::fs::write(format!("{m}/{n}"), content(n)).unwrap();
        }
        run("sync", &[]);
    })
    .await;
    let full = v.stored().await;
    assert!(full >= 200 << 20, "{full}");
    let m = dir.clone();
    blocking(move || {
        // Forty files side by side: 160 MiB.
        for n in 5..45 {
            std::fs::remove_file(format!("{m}/{n}")).unwrap();
        }
        // ext4 sends its trims once the transaction that frees the blocks has committed.
        run("sync", &[]);
        run("sync", &[]);
    })
    .await;
    let after = v.stored().await;
    println!("copy: {copy}; stored with 50 files: {full}, with 10: {after}");
    assert!(after + (140 << 20) < full, "{full} to {after}");
    let (d, m) = (dev, dir);
    blocking(move || {
        run("umount", &[&m]);
        run("e2fsck", &["-fn", &d]);
        run("mount", &["-o", "discard", &d, &m]);
        for n in (0..5).chain(45..50) {
            assert!(std::fs::read(format!("{m}/{n}")).unwrap() == content(n), "file {n}");
        }
        run("umount", &[&m]);
    })
    .await;
    v.end().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs root and a kernel with ublk"]
async fn blkdiscard_empties_whole_blocks() {
    raw_ranges(true).await;
    raw_ranges(false).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs root and a kernel with ublk"]
async fn deleted_files_leave_the_store() {
    ext4(true).await;
    ext4(false).await;
}
