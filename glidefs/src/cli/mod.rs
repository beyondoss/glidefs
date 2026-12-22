use clap::{Parser, Subcommand};
use std::path::PathBuf;

pub mod bless;
pub mod fsck;
pub mod gc;
pub mod handoff_cmd;
pub mod metastore;
pub mod orphan;
pub mod profile;
pub mod push;
pub mod server;

#[derive(Parser)]
#[command(name = "glidefs")]
#[command(author, version = env!("GLIDEFS_BUILD_VERSION"), about = "High-performance S3-backed block storage", long_about = None)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Subcommand)]
pub enum Commands {
    /// Generate a default configuration file
    Init {
        #[arg(default_value = "glidefs.toml")]
        path: PathBuf,
    },
    /// Run the NBD block device server
    Run {
        #[arg(short, long)]
        config: PathBuf,
    },
    /// Bless a disk image into a content-addressed base image
    Bless {
        /// Path to raw disk image file (mutually exclusive with --oci)
        #[arg(long, required_unless_present = "oci")]
        image: Option<PathBuf>,
        /// OCI image reference, e.g. "docker.io/library/ubuntu:24.04" (mutually exclusive with --image)
        #[arg(long, required_unless_present = "image", conflicts_with = "image")]
        oci: Option<String>,
        /// Store OCI layers as separate content-addressed artifacts (layers
        /// survive) so layers shared across images dedup in storage, instead of
        /// flattening into one merged ext4. Only valid with --oci.
        #[arg(long, requires = "oci")]
        layered: bool,
        /// Build the merged image as read-only EROFS instead of ext4 — the
        /// correct format for an immutable container/OCI rootfs served daemonless
        /// (kernel `erofs` over ublk; writes go to an overlay upper). Only valid
        /// with --oci; the consumer must mount it read-only. Default is writable
        /// ext4 (which VMs fork-and-write).
        #[arg(long, requires = "oci", conflicts_with = "layered")]
        erofs: bool,
        /// Capture the boot working set by RUNNING the image once at bless time
        /// (chroot + fanotify), so the *real* boot set — including dlopen'd
        /// libraries and config/data files static analysis can't see — drives the
        /// EROFS reorder (contiguous prefix) or the non-EROFS precise warm
        /// (scattered block list). Requires root + an arch-compatible entrypoint;
        /// falls back to static ELF-closure derivation on any failure. Only valid
        /// with --oci. Default off (static derivation).
        #[arg(long, requires = "oci")]
        profile: bool,
        /// Base image name (e.g., "ubuntu-22.04-node20-v3")
        #[arg(long)]
        name: String,
        /// S3 prefix (export namespace) to write the blessed image into.
        /// Ignored with --layered (layer artifacts use a global namespace).
        #[arg(long)]
        s3_prefix: String,
        /// Config file (for storage URL + credentials)
        #[arg(short, long)]
        config: PathBuf,
    },
    /// Push a GlideFS volume to an OCI registry as a container image
    Push {
        /// S3 manifest to export (e.g., "bases/ubuntu-24.04" or "my-vm")
        #[arg(long)]
        manifest: String,
        /// Target OCI image reference (e.g., "registry.example.com/my-app:v1")
        #[arg(long)]
        image: String,
        /// S3 prefix (export namespace) where the manifest lives
        #[arg(long)]
        s3_prefix: String,
        /// Config file (for storage URL + credentials)
        #[arg(short, long)]
        config: PathBuf,
        /// Base manifest for incremental push. Only changes relative to this
        /// manifest are pushed as a delta layer.
        #[arg(long)]
        base_manifest: Option<String>,
    },
    /// Trigger a graceful zero-downtime handoff against a running daemon.
    ///
    /// Connects to the daemon's handoff control socket and signals it to
    /// spawn a successor, then waits for the outcome. Exits 0 when the
    /// handoff (or dry run) succeeded; non-zero, with the reason on stderr,
    /// when it aborted or timed out. The daemon keeps serving after an abort.
    Handoff {
        /// Path to the daemon's handoff *control* socket. Defaults to
        /// `/run/glidefs/handoff.ctl.sock`. Note: this is distinct from
        /// the protocol socket at `/run/glidefs/handoff.sock` that the
        /// successor connects to during a handoff.
        #[arg(long, default_value = crate::handoff::DEFAULT_HANDOFF_CTL_SOCKET)]
        socket: PathBuf,
        /// Dry-run mode: spawn a successor that performs WARMING (proves
        /// it can open foyer cache, replay WAL, build router, prefetch
        /// S3) then aborts cleanly without ever touching kernel devices.
        /// Use as a canary check before fleet-wide upgrades.
        #[arg(long)]
        dry_run: bool,
        /// Seconds to wait for the outcome. The default covers the daemon's
        /// own bound on a handoff (successor warm-up plus READY wait).
        #[arg(long, default_value_t = 300)]
        timeout_secs: u64,
    },
    /// Run garbage collection to clean up orphaned packs in S3
    Gc {
        /// Config file (for storage URL + credentials)
        #[arg(short, long)]
        config: PathBuf,
        /// Report what would be deleted without deleting
        #[arg(long)]
        dry_run: bool,
        /// Grace period before deleting dead packs (e.g., "24h", "1h", "7d")
        #[arg(long, default_value = "24h")]
        grace_period: String,
        /// Maximum number of packs to delete per run
        #[arg(long, default_value = "100000")]
        max_deletes: usize,
        /// Path to GC state file for grace period tracking
        #[arg(long, default_value = "gc-state.json")]
        state_file: PathBuf,
        /// Operator-driven: abandon the pending-publish markers of a base whose bless crashed and is never retried (the base is
        /// named without `bases/`), and the layer claims a crashed collector left. Asserts that no bless of that base and no collector is running;
        /// collects nothing else.
        #[arg(long)]
        abandon_bless: Option<String>,
        /// Operator-driven (DESIGN-v5.1 s9.2 `PoolDrained{pool}`): this pool's volumes are all purged and its packs and snapshots should be
        /// reclaimed. Releases the total-wipe guard for the named pool, and only while its head register lists no head. Repeatable.
        #[arg(long = "pool-drained")]
        pool_drained: Vec<String>,
        /// This collector's id (DESIGN-v5.1 s5.1): the segment of its pass records `P/gc.pass/{id}/{boot}/{pass}`. Stable across restarts; two
        /// collectors never share one. Required for a collection run.
        #[arg(long)]
        collector_id: Option<String>,
        /// Write the run's pending-unnamed-pack gauges (`glidefs_gc_pending_unnamed_packs`, `glidefs_gc_pending_unnamed_pack_bytes`; DESIGN-v5.1 s4.6) to this
        /// Prometheus textfile (node_exporter's textfile collector), atomically (a temp file, then a rename). Written only when every pool's last pass had a
        /// verdict; otherwise the file is removed, so a stale number is never read as current.
        #[arg(long)]
        metrics_file: Option<PathBuf>,
        /// Operator-driven (s5.4): declare this root's object key LOST (a head `{pool}/h/..` or snapshot that cannot be read). The pass then holds
        /// every key under that root's own incarnation and goes on without its names. Repeatable. Asserts the root is unservable.
        #[arg(long)]
        quarantine: Vec<String>,
    },
    /// Check that every live name's data is there and intact, and list what nothing needs. Read-only. Exits non-zero on missing, damaged or
    /// unreadable data.
    Fsck {
        /// Config file (storage URL, credentials and `[metastore]`)
        #[arg(short, long)]
        config: PathBuf,
        /// Read every pack and blob and check every hash, not only that they exist and are well formed
        #[arg(long)]
        contents: bool,
        /// Print the findings as JSON
        #[arg(long)]
        json: bool,
    },
    /// Heads nothing has written to (leaks of a create that landed after its caller gave up): list them, purge one on the version read.
    Orphan {
        /// Config file (storage URL, credentials and `[metastore]`)
        #[arg(short, long)]
        config: PathBuf,
        /// Print every head that was never written, with its holder and class
        #[arg(long, conflicts_with = "purge")]
        list: bool,
        /// Delete this head, conditional on `--ver`: one GET, then a delete that fails if the head moved
        #[arg(long, requires_all = ["pool", "ver"])]
        purge: Option<String>,
        /// The pool of the head to purge
        #[arg(long)]
        pool: Option<String>,
        /// The head version `--list` printed
        #[arg(long)]
        ver: Option<u64>,
    },
    /// Metadata store operator acts.
    Metastore {
        #[command(subcommand)]
        command: MetastoreCommand,
    },
    /// Profile a blessed base's boot working set (off the bless critical path).
    ///
    /// Runs the base's entrypoint once inside an isolation sandbox over a
    /// throwaway ublk device, records the exact boot blocks, and stores them as
    /// the base's `.boot-set` metadata (inherited by every fork of the base).
    /// Idempotent: skips when the base is unchanged since the last profile.
    Profile {
        /// Base name to profile (must already be blessed at `bases/{name}`).
        #[arg(long)]
        name: String,
        /// S3 prefix (export namespace) the base lives in. Mirrors `bless`.
        #[arg(long)]
        s3_prefix: String,
        /// Config file (storage URL + credentials; `[profile]` sandbox settings).
        #[arg(short, long)]
        config: PathBuf,
        /// Isolation backend override: `ns` (default) or `firecracker`.
        #[arg(long)]
        sandbox: Option<String>,
        /// Command to profile, run via `/bin/sh -c` inside the image. Overrides
        /// the base's recorded entrypoint (the `.runspec` from bless).
        #[arg(long)]
        cmd: Option<String>,
        /// Hard per-run timeout in seconds.
        #[arg(long, default_value = "30")]
        timeout: u64,
        /// Filesystem of the base, passed straight to the sandbox's `mount -t`
        /// (namespaces) or the guest init (firecracker): `ext4`, `erofs`, `btrfs`,
        /// `f2fs`, … — any single-fs image the kernel can mount. Inferred from the
        /// `.runspec` / EROFS hint if omitted. (Partitioned multi-partition VM
        /// disks aren't supported yet — the image must be a bare filesystem.)
        #[arg(long)]
        fs_type: Option<String>,
        /// Number of boot runs to rank-merge (1–3).
        #[arg(long, default_value = "1")]
        runs: u32,
        /// Re-profile even if the base is unchanged since the last profile.
        #[arg(long)]
        force: bool,
        /// Mark the image untrusted: refuses the namespaces backend (which shares
        /// the host kernel) and requires `--sandbox firecracker`.
        #[arg(long)]
        untrusted: bool,
        /// Cap on captured blocks.
        #[arg(long, default_value = "200000")]
        max_blocks: usize,
    },
}

#[derive(Subcommand)]
pub enum MetastoreCommand {
    /// Pair the configured DynamoDB table with this pool's S3 metastore (run once, before the first `glidefs run`).
    ///
    /// Writes the pairing sentinel to the table and to the storage URL's `metastore/store.pair`. Idempotent: a re-run on the same pair changes
    /// nothing, and a re-run after a crash between the two writes completes the missing one. Refuses (non-zero, reason on stderr) a table or pool
    /// already paired to something else, a pool whose head store is not empty, and a config that is not `backend = "dynamodb"`.
    Pair {
        /// Config file (storage URL, credentials and `[metastore]`)
        #[arg(short, long)]
        config: PathBuf,
        /// The FA-operator re-pair instead: rewrite both sentinels with the table's current id and a new E ("the table was restored, I accept the
        /// loss"; also the way out of a table whose sentinel has no S3 copy). Refuses a pool whose S3 side holds heads, an unreadable or
        /// other-backend sentinel and a pool with no sentinel at all (that is the plain `pair`); a pair that already matches is left alone.
        #[arg(long)]
        repair: bool,
    },
}

impl Cli {
    pub fn parse_args() -> Self {
        Self::parse()
    }
}
