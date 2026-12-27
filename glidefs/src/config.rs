#![allow(clippy::cast_possible_wrap, clippy::cast_sign_loss, clippy::cast_possible_truncation)]
use anyhow::{Context, Result};
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::HashSet;
use std::fs;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use tracing::warn;

// Note: Block-level compression is intentionally NOT implemented.
// ZFS handles compression at its layer, and block-level compression would:
// 1. Interfere with ZFS's own compression
// 2. Break the fixed block size assumption (compressed blocks vary in size)
// 3. Add CPU overhead with minimal benefit since ZFS already compresses

#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    pub cache: CacheConfig,
    pub storage: StorageConfig,
    pub servers: ServerConfig,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub aws: Option<AwsConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub azure: Option<AzureConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gcp: Option<GcsConfig>,
    /// Boot-set profiling sandbox config (used by `glidefs profile` and
    /// `bless --profile`). Optional; absent = namespace backend with defaults.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<ProfileConfig>,
    /// The metadata store backend (`[metastore] backend = "s3"`, `"dynamodb"` or `"firestore"`): where every volume's head lives. Absent: S3 Standard. The
    /// daemon (and the collector) builds it once and refuses to start when its pairing or startup probe finds a contract clause broken; there is
    /// no fallback to another backend.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metastore: Option<crate::metastore::MetaStoreConfig>,
}

impl Settings {
    /// Resolve the ublk `nr_queues` setting from either canonical
    /// location:
    /// 1. `[servers.ublk] nr_queues` — preferred (matches `glidefs.toml`)
    /// 2. legacy `[servers.nbd] ublk_nr_queues` — back-compat for older
    ///    deployments where the field lived under `nbd`
    /// 3. fallback to 1
    ///
    /// Necessary because the original `NbdConfig::ublk_nr_queues()` only
    /// looked at #2, silently ignoring `[servers.ublk]`. The bench at
    /// M4 surfaced this — the daemon registered every ublk export with
    /// `queues=1` despite `glidefs.toml` declaring `nr_queues = 4`.
    pub fn ublk_max_devices(&self) -> Option<usize> {
        self.servers.ublk.as_ref().and_then(|u| u.max_devices)
    }

    pub fn ublk_nr_queues(&self) -> u16 {
        if let Some(ublk_cfg) = self.servers.ublk.as_ref()
            && let Some(n) = ublk_cfg.nr_queues {
                return n;
            }
        self.servers
            .nbd
            .as_ref()
            .map(|n| n.ublk_nr_queues())
            .unwrap_or(1)
    }
}

/// Boot-set profiling configuration (`[profile]`).
#[derive(Debug, Deserialize, Serialize, Clone, Default)]
#[serde(deny_unknown_fields)]
pub struct ProfileConfig {
    /// Isolation backend: `"ns"` (default) or `"firecracker"`.
    #[serde(default)]
    pub sandbox: crate::oci::sandbox::SandboxKind,
    /// Firecracker binary path (Firecracker backend; defaults to `$PATH` lookup).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub firecracker_bin: Option<PathBuf>,
    /// Guest kernel image path (Firecracker backend).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kernel_image: Option<PathBuf>,
    /// Profiling initramfs path (Firecracker backend; the `glidefs-vm-init` cpio).
    /// Defaults to the initramfs baked in at build time by `build.rs`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initramfs: Option<PathBuf>,
    /// Guest RAM in MiB (Firecracker backend; default 512).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_mib: Option<u32>,
    /// cgroup `memory.max` for the run, in MiB (default 4096).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_max_mb: Option<u64>,
    /// cgroup `pids.max` for the run (default 4096).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pids_max: Option<u64>,
    /// cgroup `cpu.max` as a percent of one CPU (default 400 = 4 cores).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_max_percent: Option<u32>,
}

impl ProfileConfig {
    /// Build the backend selection. `kind_override` (from a CLI `--sandbox` flag)
    /// wins over the config; `trusted` reflects whether the image is first-party.
    pub fn sandbox_config(
        &self,
        kind_override: Option<crate::oci::sandbox::SandboxKind>,
        trusted: bool,
    ) -> crate::oci::sandbox::SandboxConfig {
        crate::oci::sandbox::SandboxConfig {
            kind: kind_override.unwrap_or(self.sandbox),
            trusted,
            firecracker_bin: self.firecracker_bin.clone(),
            kernel_image: self.kernel_image.clone(),
            initramfs: self.initramfs.clone(),
            mem_mib: self.mem_mib,
        }
    }

    /// Resolve the cgroup resource limits, falling back to profiling defaults.
    pub fn resource_limits(&self) -> crate::oci::sandbox::ResourceLimits {
        let d = crate::oci::sandbox::ResourceLimits::profiling_defaults();
        crate::oci::sandbox::ResourceLimits {
            memory_max_bytes: self.memory_max_mb.map(|mb| mb * 1024 * 1024).or(d.memory_max_bytes),
            pids_max: self.pids_max.or(d.pids_max),
            cpu_max_percent: self.cpu_max_percent.or(d.cpu_max_percent),
        }
    }
}

#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct CacheConfig {
    #[serde(deserialize_with = "deserialize_expandable_path")]
    pub dir: PathBuf,
    pub disk_size_gb: f64,
    /// Clean-cache memory tier (L1) in GB. This is a **RAM budget**, not a
    /// performance dial: with `direct`, L1 is pinned, non-reclaimable host RAM that
    /// can't be sold to tenants (unlike the page cache, which is elastic and
    /// reclaimable). The default ([`DEFAULT_L1_BYTES`]) is sized to hold the
    /// deduplicated shared base (pre-fork/layered, content-addressed → one copy)
    /// plus a few hot tenants' warm tails — independent of node RAM, since dedup
    /// makes the working set roughly constant across node sizes. Raise it per-node
    /// if you knowingly pack more hot tenants; watch the L1 hit-rate metric to
    /// know if it's right. Blocks beyond L1 fall to the O_DIRECT SSD tier
    /// (~220 µs) — still ~1000× faster than the S3 miss it replaces.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory_size_gb: Option<f64>,
    /// SSD tier capacity for foyer clean cache in GB (default: 10GB).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ssd_cache_size_gb: Option<f64>,
    /// Pack-index cache memory tier in GB (default: 64 MiB).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pack_index_memory_size_gb: Option<f64>,
    /// Pack-index cache SSD tier in GB (default: 2 GiB).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pack_index_ssd_size_gb: Option<f64>,
    /// Use `O_DIRECT` for the on-disk cache tiers (default: true). Bypasses the OS
    /// page cache so the cache doesn't double-cache data or evict co-resident
    /// tenants' pages. Automatically falls back to buffered I/O on filesystems
    /// that don't support O_DIRECT (e.g. tmpfs).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub direct: Option<bool>,
    /// Use foyer's io_uring I/O engine for the on-disk cache tiers (default:
    /// false). io_uring submits cache reads/writes through a shared ring with
    /// fewer syscalls than psync, but its engine thread busy-polls the completion
    /// ring with no idle backoff — it pins a full core per cache whenever idle,
    /// not just under load (see `block::foyer_engine`). Only enable on nodes whose
    /// cache stays hot enough to justify the spinning cores. Falls back to psync
    /// if io_uring setup fails (seccomp/gVisor) or on non-Linux platforms.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub io_uring: Option<bool>,
}

const GIB: f64 = 1024.0 * 1024.0 * 1024.0;

/// Default clean-cache L1 (memory tier) budget: a flat 2 GiB.
///
/// Deliberately a **flat budget, not a fraction of RAM** — every byte of L1 is
/// pinned, non-reclaimable, non-chargeable host RAM, and a RAM-fraction would
/// grow that unsellable reservation as nodes get bigger for no benefit. The
/// working set L1 must hold is set by the *deduplicated* content (one copy of the
/// shared base) plus a few hot tenants' warm tails — roughly constant regardless
/// of node size. 2 GiB comfortably covers that common case; operators with more
/// hot tenants raise `memory_size_gb` and confirm via the L1 hit-rate metric.
pub const DEFAULT_L1_BYTES: usize = 2 * 1024 * 1024 * 1024;

impl CacheConfig {
    /// Clean-cache memory tier (L1) bytes: explicit override or the default budget.
    pub fn clean_cache_memory_bytes(&self) -> usize {
        match self.memory_size_gb {
            Some(gb) => (gb * GIB) as usize,
            None => DEFAULT_L1_BYTES,
        }
    }

    /// Clean-cache SSD tier bytes (default 10 GiB).
    pub fn clean_cache_ssd_bytes(&self) -> usize {
        (self.ssd_cache_size_gb.unwrap_or(10.0) * GIB) as usize
    }

    /// Pack-index cache memory tier bytes (default 64 MiB).
    pub fn pack_index_memory_bytes(&self) -> usize {
        match self.pack_index_memory_size_gb {
            Some(gb) => (gb * GIB) as usize,
            None => 64 * 1024 * 1024,
        }
    }

    /// Pack-index cache SSD tier bytes (default 2 GiB).
    pub fn pack_index_ssd_bytes(&self) -> usize {
        match self.pack_index_ssd_size_gb {
            Some(gb) => (gb * GIB) as usize,
            None => 2 * 1024 * 1024 * 1024,
        }
    }

    /// Whether to prefer `O_DIRECT` for on-disk cache tiers (default true).
    pub fn use_direct(&self) -> bool {
        self.direct.unwrap_or(true)
    }

    /// Whether to prefer foyer's io_uring I/O engine for on-disk cache tiers
    /// (default false — psync, which doesn't busy-poll when idle).
    pub fn use_io_uring(&self) -> bool {
        self.io_uring.unwrap_or(false)
    }
}

#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct StorageConfig {
    #[serde(deserialize_with = "deserialize_expandable_string")]
    pub url: String,
    /// S3 connection timeout in seconds (default: 10).
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub connect_timeout_secs: Option<u64>,
    /// S3 request timeout in seconds (default: 300).
    /// Set high to accommodate large pack uploads.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub request_timeout_secs: Option<u64>,
}

impl StorageConfig {
    pub const DEFAULT_CONNECT_TIMEOUT_SECS: u64 = 10;
    pub const DEFAULT_REQUEST_TIMEOUT_SECS: u64 = 300;

    pub fn connect_timeout(&self) -> std::time::Duration {
        std::time::Duration::from_secs(
            self.connect_timeout_secs
                .unwrap_or(Self::DEFAULT_CONNECT_TIMEOUT_SECS),
        )
    }

    pub fn request_timeout(&self) -> std::time::Duration {
        std::time::Duration::from_secs(
            self.request_timeout_secs
                .unwrap_or(Self::DEFAULT_REQUEST_TIMEOUT_SECS),
        )
    }
}

#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub nbd: Option<NbdConfig>,

    /// ublk transport config (Linux 6.0+, io_uring-based userspace block device).
    /// Exports with `transport = "ublk"` require this section.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub ublk: Option<UblkConfig>,
}

/// Configuration for the ublk transport (Linux 6.0+).
#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct UblkConfig {
    /// Number of I/O queues per device (default: 1).
    /// Higher values improve parallelism on multi-core hosts.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub nr_queues: Option<u16>,
    /// Ceiling on ublk devices this daemon will create. The daemon derives what its zero-copy workers
    /// can hold (`workers * 256 / nr_queues`); this can only lower that. Absent: the derived number.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub max_devices: Option<usize>,
}

impl UblkConfig {
    #[allow(dead_code)]
    pub const DEFAULT_NR_QUEUES: u16 = 1;

    #[allow(dead_code)]
    pub fn nr_queues(&self) -> u16 {
        self.nr_queues.unwrap_or(Self::DEFAULT_NR_QUEUES)
    }
}

/// NBD server configuration for block device access.
#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct NbdConfig {
    /// TCP addresses to listen on (e.g., "127.0.0.1:10809")
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub addresses: Option<HashSet<SocketAddr>>,

    /// Unix socket path for local connections
    #[serde(
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_optional_expandable_path",
        default
    )]
    pub unix_socket: Option<PathBuf>,

    /// HTTP API address for dynamic export management (e.g., "127.0.0.1:8080")
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub api_address: Option<SocketAddr>,

    /// Block size in bytes (default: 128KB to match ZFS recordsize)
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub block_size: Option<usize>,

    /// DEPRECATED: Was used by the legacy S3BlockStore batch path.
    /// Kept for backward compatibility with existing config files (deny_unknown_fields).
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub blocks_per_batch: Option<u64>,

    /// Static exports loaded at startup
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exports: Vec<ExportConfig>,

    // Legacy single-device fields (for backward compatibility)
    /// Name of the NBD device (DEPRECATED: use exports array instead)
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub device_name: Option<String>,

    /// Size of the block device in gigabytes (DEPRECATED: use exports array instead)
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub device_size_gb: Option<f64>,

    /// Background scrubber rate: blocks verified per second (default: 1000, 0 = disabled).
    /// Periodically re-hashes cached blocks to detect silent corruption.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub scrubber_blocks_per_second: Option<u64>,

    /// Graceful shutdown timeout in seconds (default: 30).
    /// Exports are drained to S3 within this window; if exceeded, the process
    /// exits with a warning. Set higher for large caches with many dirty blocks.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub shutdown_timeout_secs: Option<u64>,

    /// Max concurrent S3 pack uploads across all exports (default: 128, 0 = unlimited).
    /// Bounds host-level S3 upload concurrency to prevent connection exhaustion.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub max_s3_uploads: Option<usize>,

    /// Max concurrent S3 pack downloads across all exports (default: 512, 0 = unlimited).
    /// Bounds host-level S3 read concurrency on the NBD read path.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub max_s3_downloads: Option<usize>,

    /// Default blocks per S3 pack for new exports (default: 500).
    /// Higher values reduce S3 PUT costs but increase zombie storage.
    /// Per-export override available via exports config or API.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub flush_threshold: Option<usize>,

    /// Number of ublk I/O queues (default: 1). Only used with transport = "ublk".
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub ublk_nr_queues: Option<u16>,

    /// Maximum concurrent NBD client connections (TCP + Unix combined,
    /// default: 1024). Past this cap, accept loops drop new connections
    /// to prevent a tenant from OOM-killing the daemon by opening
    /// thousands of sockets (each costs ~50–200KB of task + buffer state).
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub max_connections: Option<usize>,

    /// Maximum total exports the router will host (default: 20_000).
    /// `POST /api/exports` past this cap returns 409 Conflict. Each export
    /// holds a write_cache file, per-export caches, ublk worker queues
    /// (for ublk transport), and 2 background tasks; without a cap a
    /// tenant can exhaust file descriptors and memory by creating
    /// thousands of exports. Measured per-export RSS at warm baseline is
    /// ~5 MB (with `IO_BUF_BYTES=128K`), so 20k caps the worst case
    /// around 100 GB — operators on smaller instances should lower this.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub max_exports: Option<usize>,

    /// Maximum concurrent HTTP API connections (default: 1024).
    /// Same OOM-protection rationale as `max_connections`.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub api_max_connections: Option<usize>,

    /// NBD kernel device dead connection timeout in seconds (default: 30).
    /// Controls how long the kernel queues I/O when the socket disconnects
    /// (e.g., during a binary upgrade). Set to 0 to disable.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub nbd_dead_conn_timeout: Option<u32>,
}

/// Whether an export uploads in the background (`Auto`) or only on drain, snapshot and pressure flush (`Manual`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FlushMode {
    Auto,
    Manual,
}

impl FlushMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Manual => "manual",
        }
    }
}

/// Configuration for a single NBD export (virtual block device).
#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct ExportConfig {
    /// Export name (used by NBD client: nbd-client -N <name>)
    pub name: String,

    /// Device size in gigabytes
    pub size_gb: f64,

    /// S3 prefix for this export's blocks (default: derived from name)
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub s3_prefix: Option<String>,

    /// Block size in bytes (default: inherit from global nbd.block_size)
    /// Smaller blocks (16KB-32KB) reduce write amplification for random I/O.
    /// Larger blocks (256KB+) improve throughput for sequential I/O.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub block_size: Option<usize>,

    /// Blocks per S3 pack (default: inherit from global nbd.flush_threshold).
    /// 0 = manual flush mode (no auto-flush, drain/snapshot only).
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub flush_threshold: Option<usize>,

    /// Flush mode: "auto" (default) or "manual" (drain-only, no auto S3 flush).
    /// When "manual", dirty blocks only flush on drain, snapshot, or shutdown.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub flush_mode: Option<String>,

    /// Block device transport: "nbd" (default) or "ublk" (Linux 6.0+, io_uring).
    /// ublk eliminates socket/protocol overhead for higher IOPS.
    /// Requires `[servers.ublk]` section when set to "ublk".
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub transport: Option<String>,

    /// Cooldown compaction: defer dead-ratio compaction of a chunk until it has
    /// been idle (unwritten) for this many flush cycles. Cuts S3 PUT-byte write
    /// amplification on overwrite-heavy DB volumes (Postgres/SQLite) by not
    /// repeatedly recompacting still-hot chunks. The pack-count cap still forces
    /// compaction of a hot chunk eventually. `None`/0 = disabled (compact on
    /// every dead-ratio crossing, the default). Typical enabled value: 8.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub compaction_cooldown: Option<u64>,

    /// Lineage: the logical source this volume was created from, as a `FromRef`
    /// string (`"image:<name>"`, `"volume:<name>"`, `"snapshot:<id>"`). `None`
    /// for a blank volume or a volume created before lineage tracking. Recorded
    /// in the durable name-keyed index so GlideFS — not the caller — owns the
    /// parent/child graph. See `block::registry`.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub source: Option<String>,

    /// What the export is, as its creator declared it: `Some(DataVolume)` for a volume a caller created as a data volume (instd's
    /// `VolumeManager`). Recorded in the definition (`head.def`) and answered by `GET /api/exports/{name}`, so a caller that deletes data
    /// volumes by name (instd's `datavolume:` delete) can refuse an export that is not one. Sticky: a re-attach keeps it
    /// (`ExportKind::on_reattach`). `None`: undeclared (an instance's disk, a snapshot fork, a base).
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub kind: Option<ExportKind>,

    /// ublk I/O queues of this export's device (each takes a slot in the zero-copy worker pool). The creator sizes it to the guest's
    /// vCPUs (instd: `min(vcpus, cap)`); recorded here so a restart registers the device with the same count. `None`: the server's
    /// `[servers.ublk] nr_queues`. Ignored by the NBD transport.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub ublk_queues: Option<u16>,
}

/// The kind an export's creator declared ([`ExportConfig::kind`]).
#[derive(Debug, Deserialize, Serialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ExportKind {
    /// A data volume: storage that outlives the VMs it is attached to.
    DataVolume,
}

impl ExportKind {
    /// The kind a re-attach records: the stored one, which no request changes; a request may declare one only for an export that has none.
    pub fn on_reattach(stored: Option<ExportKind>, requested: Option<ExportKind>) -> Option<ExportKind> {
        stored.or(requested)
    }
}

impl ExportConfig {
    /// Get the transport for this export: "nbd" (default) or "ublk".
    #[cfg_attr(not(all(target_os = "linux", feature = "ublk")), allow(dead_code))]
    pub fn transport(&self) -> &str {
        self.transport.as_deref().unwrap_or("nbd")
    }

    /// Get the S3 prefix for this export, defaulting to the export name.
    pub fn s3_prefix(&self) -> &str {
        self.s3_prefix.as_deref().unwrap_or(&self.name)
    }

    /// Get the device size in bytes (binary GiB).
    pub fn size_bytes(&self) -> u64 {
        (self.size_gb * 1024.0 * 1024.0 * 1024.0) as u64
    }

    /// Get the block size, falling back to the provided default.
    pub fn block_size_or(&self, default: usize) -> usize {
        self.block_size.unwrap_or(default)
    }

    /// Record `mode` in the definition. `auto` also drops a `flush_threshold` of 0, which would keep the export manual; it does not
    /// override a node whose default threshold is 0.
    pub fn set_flush_mode(&mut self, mode: FlushMode) {
        self.flush_mode = Some(mode.as_str().to_string());
        if mode == FlushMode::Auto {
            self.flush_threshold = self.flush_threshold.filter(|t| *t != 0);
        }
    }

    /// Resolve flush_threshold: export override > global default > compile-time default.
    /// Returns 0 for manual flush mode (drain-only).
    pub fn flush_threshold_or(&self, global_default: usize) -> usize {
        if self.flush_mode.as_deref() == Some("manual") {
            return 0;
        }
        self.flush_threshold.unwrap_or(global_default)
    }

    /// Cooldown compaction window in flush cycles. 0 = disabled (current default
    /// behavior: compact on every dead-ratio crossing).
    pub fn compaction_cooldown(&self) -> u64 {
        self.compaction_cooldown.unwrap_or(0)
    }
}

impl NbdConfig {
    pub const DEFAULT_BLOCK_SIZE: usize = 128 * 1024;

    pub fn block_size(&self) -> usize {
        self.block_size.unwrap_or(Self::DEFAULT_BLOCK_SIZE)
    }

    pub const DEFAULT_SCRUBBER_BPS: u64 = 0;

    /// Get the scrubber rate in blocks per second (default: 0 = disabled).
    /// Set to a positive value (e.g. 1000) to enable continuous background verification.
    pub fn scrubber_blocks_per_second(&self) -> u64 {
        self.scrubber_blocks_per_second
            .unwrap_or(Self::DEFAULT_SCRUBBER_BPS)
    }

    pub const DEFAULT_SHUTDOWN_TIMEOUT_SECS: u64 = 30;

    /// Graceful shutdown timeout.
    pub fn shutdown_timeout(&self) -> std::time::Duration {
        std::time::Duration::from_secs(
            self.shutdown_timeout_secs
                .unwrap_or(Self::DEFAULT_SHUTDOWN_TIMEOUT_SECS),
        )
    }

    pub const DEFAULT_MAX_S3_UPLOADS: usize = 128;

    /// Max concurrent S3 pack uploads across all exports (default: 128, 0 = unlimited).
    pub fn max_s3_uploads(&self) -> usize {
        self.max_s3_uploads.unwrap_or(Self::DEFAULT_MAX_S3_UPLOADS)
    }

    pub const DEFAULT_MAX_S3_DOWNLOADS: usize = 512;

    /// Max concurrent S3 pack downloads across all exports (default: 512, 0 = unlimited).
    pub fn max_s3_downloads(&self) -> usize {
        self.max_s3_downloads
            .unwrap_or(Self::DEFAULT_MAX_S3_DOWNLOADS)
    }

    /// Default blocks per pack for new exports.
    pub fn flush_threshold(&self) -> usize {
        self.flush_threshold
            .unwrap_or(crate::block::pack::DEFAULT_FLUSH_THRESHOLD)
    }

    /// Number of ublk I/O queues — legacy NBD-config-only field. The
    /// canonical setting is `[servers.ublk] nr_queues`; callers that
    /// have access to the top-level `Settings` should prefer
    /// `Settings::ublk_nr_queues()` which checks both locations.
    pub fn ublk_nr_queues(&self) -> u16 {
        self.ublk_nr_queues.unwrap_or(1)
    }

    /// NBD kernel device dead connection timeout in seconds (default: 30).
    pub fn nbd_dead_conn_timeout(&self) -> u32 {
        self.nbd_dead_conn_timeout.unwrap_or(30)
    }

    pub const DEFAULT_MAX_CONNECTIONS: usize = 1024;
    /// Cap on total exports the router will host. Sized for ~5k production
    /// density with 4× headroom. At 5k devices each export costs ~5 MB RSS
    /// (measured), so 20k is the operational ceiling, not the expected
    /// steady-state. Operators should still tune this via
    /// `[servers.nbd] max_exports` for smaller instances.
    pub const DEFAULT_MAX_EXPORTS: usize = 20_000;
    /// One permit per open API connection (`block/api.rs`, held until the client closes), and a connection past the cap is dropped, so a caller
    /// sees a reset. Its callers' own pools must fit under it: instd alone holds up to 200 general + 64 delete requests (and keeps idle ones
    /// pooled), which 256 left no room beyond; at 50 creates/s with every fork queued behind the ublk mutex, 7% of creates failed here.
    pub const DEFAULT_API_MAX_CONNECTIONS: usize = 1024;

    /// Cap on concurrent NBD client connections (TCP + Unix).
    pub fn max_connections(&self) -> usize {
        self.max_connections
            .unwrap_or(Self::DEFAULT_MAX_CONNECTIONS)
    }

    /// Cap on total exports the router will host.
    pub fn max_exports(&self) -> usize {
        self.max_exports.unwrap_or(Self::DEFAULT_MAX_EXPORTS)
    }

    /// Cap on concurrent HTTP API connections.
    pub fn api_max_connections(&self) -> usize {
        self.api_max_connections
            .unwrap_or(Self::DEFAULT_API_MAX_CONNECTIONS)
    }

    /// Get the list of exports, handling legacy single-device config.
    pub fn get_exports(&self) -> Vec<ExportConfig> {
        if !self.exports.is_empty() {
            return self.exports.clone();
        }

        // Legacy support: convert old device_name/device_size_gb to export
        if let (Some(name), Some(size_gb)) = (&self.device_name, self.device_size_gb) {
            return vec![ExportConfig {
                name: name.clone(),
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
            }];
        }

        // No static export: exports are created through the API or discovered from S3. A phantom default would be created at
        // every start, and a v5.2 create must name its holder, so it would fail forever.
        Vec::new()
    }
}

fn default_nbd_addresses() -> HashSet<SocketAddr> {
    let mut set = HashSet::new();
    set.insert(SocketAddr::new(
        IpAddr::V4(std::net::Ipv4Addr::new(0, 0, 0, 0)),
        10809,
    ));
    set
}

fn default_api_address() -> SocketAddr {
    SocketAddr::new(IpAddr::V4(std::net::Ipv4Addr::new(127, 0, 0, 1)), 8080)
}

#[derive(Debug, Serialize, Clone)]
pub struct AwsConfig(pub std::collections::HashMap<String, String>);

impl<'de> Deserialize<'de> for AwsConfig {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Ok(AwsConfig(deserialize_expandable_hashmap(deserializer)?))
    }
}

#[derive(Debug, Serialize, Clone)]
pub struct AzureConfig(pub std::collections::HashMap<String, String>);

impl<'de> Deserialize<'de> for AzureConfig {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Ok(AzureConfig(deserialize_expandable_hashmap(deserializer)?))
    }
}

#[derive(Debug, Serialize, Clone)]
pub struct GcsConfig(pub std::collections::HashMap<String, String>);

impl<'de> Deserialize<'de> for GcsConfig {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Ok(GcsConfig(deserialize_expandable_hashmap(deserializer)?))
    }
}

fn deserialize_expandable_string<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: Deserializer<'de>,
{
    let s = String::deserialize(deserializer)?;
    match shellexpand::env(&s) {
        Ok(expanded) => Ok(expanded.into_owned()),
        Err(e) => Err(serde::de::Error::custom(format!(
            "Failed to expand environment variable: {}",
            e
        ))),
    }
}

fn deserialize_expandable_path<'de, D>(deserializer: D) -> Result<PathBuf, D::Error>
where
    D: Deserializer<'de>,
{
    let s = String::deserialize(deserializer)?;
    match shellexpand::env(&s) {
        Ok(expanded) => Ok(PathBuf::from(expanded.into_owned())),
        Err(e) => Err(serde::de::Error::custom(format!(
            "Failed to expand environment variable: {}",
            e
        ))),
    }
}

fn deserialize_optional_expandable_path<'de, D>(
    deserializer: D,
) -> Result<Option<PathBuf>, D::Error>
where
    D: Deserializer<'de>,
{
    let opt = Option::<String>::deserialize(deserializer)?;
    opt.map(|s| match shellexpand::env(&s) {
        Ok(expanded) => Ok(PathBuf::from(expanded.into_owned())),
        Err(e) => Err(serde::de::Error::custom(format!(
            "Failed to expand environment variable: {}",
            e
        ))),
    })
    .transpose()
}

fn deserialize_expandable_hashmap<'de, D>(
    deserializer: D,
) -> Result<std::collections::HashMap<String, String>, D::Error>
where
    D: Deserializer<'de>,
{
    let map = std::collections::HashMap::<String, String>::deserialize(deserializer)?;
    map.into_iter()
        .map(|(k, v)| match shellexpand::env(&v) {
            Ok(expanded) => Ok((k, expanded.into_owned())),
            Err(e) => Err(serde::de::Error::custom(format!(
                "Failed to expand environment variable: {}",
                e
            ))),
        })
        .collect()
}

impl Settings {
    pub fn from_file(config_path: impl AsRef<std::path::Path>) -> Result<Self> {
        let path = config_path.as_ref();
        let content = fs::read_to_string(path)
            .with_context(|| format!("Failed to read config file: {}", path.display()))?;

        let settings: Settings = toml::from_str(&content)
            .with_context(|| format!("Failed to parse config file: {}", path.display()))?;

        settings.validate()?;

        Ok(settings)
    }

    /// Validate configuration values at startup. Fails fast on nonsensical values.
    pub fn validate(&self) -> Result<()> {
        // Cache validation
        anyhow::ensure!(
            self.cache.disk_size_gb.is_finite() && self.cache.disk_size_gb > 0.0,
            "cache.disk_size_gb must be a finite number > 0, got {}",
            self.cache.disk_size_gb
        );
        if let Some(mem) = self.cache.memory_size_gb {
            anyhow::ensure!(
                mem.is_finite() && mem > 0.0,
                "cache.memory_size_gb must be a finite number > 0, got {}",
                mem
            );
        }
        if let Some(ssd) = self.cache.ssd_cache_size_gb {
            anyhow::ensure!(
                ssd.is_finite() && ssd > 0.0,
                "cache.ssd_cache_size_gb must be a finite number > 0, got {}",
                ssd
            );
        }
        if let Some(mem) = self.cache.pack_index_memory_size_gb {
            anyhow::ensure!(
                mem.is_finite() && mem > 0.0,
                "cache.pack_index_memory_size_gb must be a finite number > 0, got {}",
                mem
            );
        }
        if let Some(ssd) = self.cache.pack_index_ssd_size_gb {
            anyhow::ensure!(
                ssd.is_finite() && ssd > 0.0,
                "cache.pack_index_ssd_size_gb must be a finite number > 0, got {}",
                ssd
            );
        }

        // Storage timeout validation
        if let Some(t) = self.storage.connect_timeout_secs {
            anyhow::ensure!(t > 0, "storage.connect_timeout_secs must be > 0, got {}", t);
        }
        if let Some(t) = self.storage.request_timeout_secs {
            anyhow::ensure!(t > 0, "storage.request_timeout_secs must be > 0, got {}", t);
        }

        // NBD validation
        if let Some(nbd) = &self.servers.nbd {
            // Deprecated field warnings
            if nbd.blocks_per_batch.is_some() {
                warn!("config: 'blocks_per_batch' is deprecated and ignored");
            }
            if nbd.device_name.is_some() {
                warn!("config: 'device_name' is deprecated, use 'exports' array instead");
            }
            if nbd.device_size_gb.is_some() {
                warn!("config: 'device_size_gb' is deprecated, use 'exports' array instead");
            }

            if let Some(bs) = nbd.block_size {
                anyhow::ensure!(
                    bs.is_power_of_two() && (4096..=1_048_576).contains(&bs),
                    "block_size must be a power of 2 between 4096 and 1048576, got {}",
                    bs
                );
            }
            if let Some(t) = nbd.shutdown_timeout_secs {
                anyhow::ensure!(t > 0, "shutdown_timeout_secs must be > 0, got {}", t);
            }
            // Export validation
            let mut names = HashSet::new();
            for export in &nbd.exports {
                anyhow::ensure!(!export.name.is_empty(), "export name must not be empty");
                anyhow::ensure!(
                    export.name.len() <= 128
                        && export.name.starts_with(|c: char| c.is_ascii_alphanumeric())
                        && export
                            .name
                            .chars()
                            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.'),
                    "export '{}': name must be 1-128 chars, alphanumeric/hyphen/underscore/dot, starting with alphanumeric",
                    export.name
                );
                anyhow::ensure!(
                    names.insert(&export.name),
                    "duplicate export name: '{}'",
                    export.name
                );
                anyhow::ensure!(
                    export.size_gb.is_finite() && export.size_gb > 0.0,
                    "export '{}': size_gb must be a finite number > 0, got {}",
                    export.name,
                    export.size_gb
                );
                if let Some(ref fm) = export.flush_mode {
                    anyhow::ensure!(
                        fm == "auto" || fm == "manual",
                        "export '{}': flush_mode must be 'auto' or 'manual', got '{}'",
                        export.name,
                        fm
                    );
                }
                if let Some(ref t) = export.transport {
                    anyhow::ensure!(
                        t == "nbd" || t == "ublk",
                        "export '{}': transport must be 'nbd' or 'ublk', got '{}'",
                        export.name,
                        t
                    );
                    if t == "ublk" {
                        anyhow::ensure!(
                            self.servers.ublk.is_some(),
                            "export '{}': transport 'ublk' requires [servers.ublk] section",
                            export.name
                        );
                    }
                }
                if let Some(bs) = export.block_size {
                    anyhow::ensure!(
                        bs.is_power_of_two() && (4096..=1_048_576).contains(&bs),
                        "export '{}': block_size must be a power of 2 between 4096 and 1048576, got {}",
                        export.name,
                        bs
                    );
                }
            }
        }

        Ok(())
    }

    /// Open the store `[storage] url` names, with the credentials and timeouts of this config.
    pub fn open_store(&self) -> anyhow::Result<crate::parse_object_store::Opened> {
        Ok(crate::parse_object_store::open_store(
            &self.storage.url.parse()?,
            self.cloud_provider_env_vars(),
            Some(self.storage.connect_timeout()),
            Some(self.storage.request_timeout()),
            None,
        )?)
    }

    pub fn cloud_provider_env_vars(&self) -> Vec<(String, String)> {
        let mut env_vars = Vec::new();
        if let Some(aws) = &self.aws {
            for (k, v) in &aws.0 {
                env_vars.push((format!("aws_{}", k.to_lowercase()), v.clone()));
            }
        }
        if let Some(azure) = &self.azure {
            for (k, v) in &azure.0 {
                env_vars.push((format!("azure_{}", k.to_lowercase()), v.clone()));
            }
        }
        if let Some(gcp) = &self.gcp {
            for (k, v) in &gcp.0 {
                env_vars.push((format!("google_{}", k.to_lowercase()), v.clone()));
            }
        }
        env_vars
    }

    pub fn generate_default() -> Self {
        let mut aws_config = std::collections::HashMap::new();
        aws_config.insert(
            "access_key_id".to_string(),
            "${AWS_ACCESS_KEY_ID}".to_string(),
        );
        aws_config.insert(
            "secret_access_key".to_string(),
            "${AWS_SECRET_ACCESS_KEY}".to_string(),
        );

        Settings {
            cache: CacheConfig {
                dir: PathBuf::from("${HOME}/.cache/glidefs"),
                disk_size_gb: 10.0,
                memory_size_gb: Some(1.0),
                ssd_cache_size_gb: None,
                pack_index_memory_size_gb: None,
                pack_index_ssd_size_gb: None,
                direct: None,
                io_uring: None,
            },
            storage: StorageConfig {
                url: "s3://your-bucket/glidefs-data".to_string(),
                connect_timeout_secs: None,
                request_timeout_secs: None,
            },
            servers: ServerConfig {
                nbd: Some(NbdConfig {
                    addresses: Some(default_nbd_addresses()),
                    unix_socket: Some(PathBuf::from("/tmp/glidefs.nbd.sock")),
                    api_address: Some(default_api_address()),
                    block_size: None,
                    blocks_per_batch: None,
                    exports: vec![ExportConfig {
                        name: "default".to_string(),
                        size_gb: 100.0,
                        s3_prefix: None,
                        block_size: None,
                        flush_threshold: None,
                        flush_mode: None,
                        transport: None,
                        compaction_cooldown: None,
                        source: None,
                        kind: None,
                        ublk_queues: None,
                    }],
                    device_name: None,
                    device_size_gb: None,
                    flush_threshold: None,
                    scrubber_blocks_per_second: None,
                    shutdown_timeout_secs: None,
                    max_s3_uploads: None,
                    max_s3_downloads: None,
                    ublk_nr_queues: None,
                    nbd_dead_conn_timeout: None,
                    max_connections: None,
                    max_exports: None,
                    api_max_connections: None,
                }),
                ublk: None,
            },
            aws: Some(AwsConfig(aws_config)),
            azure: None,
            gcp: None,
            metastore: None,
            profile: None,
        }
    }

    pub fn write_default_config(path: impl AsRef<std::path::Path>) -> Result<()> {
        let default = Self::generate_default();
        let toml_string = toml::to_string_pretty(&default)?;

        let commented = format!(
            "# GlideFS Configuration File\n\
             # Generated by GlideFS v{}\n\
             #\n\
             # High-performance S3-backed block storage for ZFS\n\
             #\n\
             # Environment variables are supported: ${{VAR}} or $VAR\n\
             #\n\
             # NBD Server:\n\
             #   - FLUSH returns after local SSD fsync (<10ms)\n\
             #   - Background sync to S3 (continuous drain)\n\
             #   - Send SIGUSR1 to drain all dirty blocks (for VM migration)\n\
             #\n\
             \n{}",
            env!("CARGO_PKG_VERSION"),
            toml_string
        );

        fs::write(path, commented)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    /// A config naming no export has none: the daemon creates none at start (a phantom `glidefs` export 503'd every 30 s on a v5.2 node).
    #[test]
    fn no_configured_export_means_no_static_export() {
        let nbd: NbdConfig = toml::from_str("").expect("an empty [servers.nbd] parses");
        assert!(nbd.get_exports().is_empty());
    }

    use super::*;
    use std::env;
    use tempfile::NamedTempFile;

    /// An export's ublk queues are part of its definition: written to the head's definition, read back for the device a restart registers, and
    /// absent (not `null`) for an export that names none, so a definition written before the field existed reads as the server's default.
    #[test]
    fn an_exports_ublk_queues_survive_its_definition() {
        let mut c: ExportConfig = serde_json::from_str(r#"{"name":"vm-1","size_gb":1.0}"#).unwrap();
        assert_eq!(c.ublk_queues, None, "a definition without the field names none");
        assert!(!serde_json::to_string(&c).unwrap().contains("ublk_queues"));
        c.ublk_queues = Some(3);
        let back: ExportConfig = serde_json::from_str(&serde_json::to_string(&c).unwrap()).unwrap();
        assert_eq!(back.ublk_queues, Some(3));
    }

    #[test]
    fn test_env_var_expansion() {
        unsafe {
            env::set_var("GLIDEFS_TEST_BUCKET", "my-bucket");
        }

        let config_content = r#"
[cache]
dir = "/tmp/cache"
disk_size_gb = 1.0

[storage]
url = "s3://${GLIDEFS_TEST_BUCKET}/data"

[servers]
"#;

        let temp_file = NamedTempFile::new().unwrap();
        std::fs::write(temp_file.path(), config_content).unwrap();

        let settings = Settings::from_file(temp_file.path().to_str().unwrap()).unwrap();
        assert_eq!(settings.storage.url, "s3://my-bucket/data");
    }

    #[test]
    fn test_home_env_var() {
        let home_dir = env::home_dir().expect("HOME not set");
        unsafe {
            env::set_var("GLIDEFS_TEST_HOME", home_dir.to_str().unwrap());
        }

        let config_content = r#"
[cache]
dir = "${GLIDEFS_TEST_HOME}/test-cache"
disk_size_gb = 1.0

[storage]
url = "file://${GLIDEFS_TEST_HOME}/data"

[servers]

[servers.nbd]
unix_socket = "${GLIDEFS_TEST_HOME}/glidefs.sock"
"#;

        let temp_file = NamedTempFile::new().unwrap();
        std::fs::write(temp_file.path(), config_content).unwrap();

        let settings = Settings::from_file(temp_file.path().to_str().unwrap()).unwrap();

        assert_eq!(settings.cache.dir, home_dir.join("test-cache"));
        assert_eq!(
            settings.storage.url,
            format!("file://{}/data", home_dir.display())
        );
        if let Some(nbd) = settings.servers.nbd {
            assert_eq!(nbd.unix_socket.unwrap(), home_dir.join("glidefs.sock"));
        } else {
            panic!("Expected NBD config");
        }
    }

    #[test]
    fn test_undefined_env_var_error() {
        let config_content = r#"
[cache]
dir = "/tmp/cache"
disk_size_gb = 1.0

[storage]
url = "s3://${GLIDEFS_TEST_UNDEFINED_VAR_THAT_SHOULD_NOT_EXIST}/data"

[servers]
"#;

        let temp_file = NamedTempFile::new().unwrap();
        std::fs::write(temp_file.path(), config_content).unwrap();

        let result = Settings::from_file(temp_file.path().to_str().unwrap());
        assert!(result.is_err());
    }

    #[test]
    fn test_aws_config_expansion() {
        unsafe {
            env::set_var("GLIDEFS_TEST_AWS_KEY", "aws123");
            env::set_var("GLIDEFS_TEST_AWS_SECRET", "aws_secret");
        }

        let config_content = r#"
[cache]
dir = "/tmp/cache"
disk_size_gb = 1.0

[storage]
url = "s3://bucket/data"

[servers]

[aws]
access_key_id = "${GLIDEFS_TEST_AWS_KEY}"
secret_access_key = "${GLIDEFS_TEST_AWS_SECRET}"
"#;

        let temp_file = NamedTempFile::new().unwrap();
        std::fs::write(temp_file.path(), config_content).unwrap();

        let settings = Settings::from_file(temp_file.path().to_str().unwrap()).unwrap();

        let aws = settings.aws.unwrap();
        assert_eq!(aws.0.get("access_key_id").unwrap(), "aws123");
        assert_eq!(aws.0.get("secret_access_key").unwrap(), "aws_secret");
    }

    #[test]
    fn test_validation_rejects_bad_block_size() {
        let config_content = r#"
[cache]
dir = "/tmp/cache"
disk_size_gb = 1.0

[storage]
url = "s3://bucket/data"

[servers.nbd]
block_size = 7
"#;

        let temp_file = NamedTempFile::new().unwrap();
        std::fs::write(temp_file.path(), config_content).unwrap();

        let result = Settings::from_file(temp_file.path().to_str().unwrap());
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("block_size must be a power of 2"),
            "got: {err}"
        );
    }

    #[test]
    fn test_validation_rejects_zero_disk_size() {
        let config_content = r#"
[cache]
dir = "/tmp/cache"
disk_size_gb = 0.0

[storage]
url = "s3://bucket/data"

[servers]
"#;

        let temp_file = NamedTempFile::new().unwrap();
        std::fs::write(temp_file.path(), config_content).unwrap();

        let result = Settings::from_file(temp_file.path().to_str().unwrap());
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("disk_size_gb must be a finite number > 0"),
            "got: {err}"
        );
    }

    #[test]
    fn test_validation_rejects_zero_export_size() {
        let config_content = r#"
[cache]
dir = "/tmp/cache"
disk_size_gb = 1.0

[storage]
url = "s3://bucket/data"

[servers.nbd]

[[servers.nbd.exports]]
name = "vol1"
size_gb = 0.0
"#;

        let temp_file = NamedTempFile::new().unwrap();
        std::fs::write(temp_file.path(), config_content).unwrap();

        let result = Settings::from_file(temp_file.path().to_str().unwrap());
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("size_gb must be a finite number > 0"),
            "got: {err}"
        );
    }

    #[test]
    fn test_validation_rejects_empty_export_name() {
        let config_content = r#"
[cache]
dir = "/tmp/cache"
disk_size_gb = 1.0

[storage]
url = "s3://bucket/data"

[servers.nbd]

[[servers.nbd.exports]]
name = ""
size_gb = 10.0
"#;

        let temp_file = NamedTempFile::new().unwrap();
        std::fs::write(temp_file.path(), config_content).unwrap();

        let result = Settings::from_file(temp_file.path().to_str().unwrap());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("export name must not be empty"), "got: {err}");
    }

    #[test]
    fn test_deny_unknown_fields() {
        let config_content = r#"
[cache]
dir = "/tmp/cache"
disk_size_gb = 1.0
bogus_field = true

[storage]
url = "s3://bucket/data"

[servers]
"#;

        let temp_file = NamedTempFile::new().unwrap();
        std::fs::write(temp_file.path(), config_content).unwrap();

        let result = Settings::from_file(temp_file.path().to_str().unwrap());
        assert!(result.is_err(), "unknown fields should be rejected");
    }

    #[test]
    fn test_missing_required_sections() {
        // Missing [storage] section entirely
        let config_content = r#"
[cache]
dir = "/tmp/cache"
disk_size_gb = 1.0

[servers]
"#;

        let temp_file = NamedTempFile::new().unwrap();
        std::fs::write(temp_file.path(), config_content).unwrap();

        let result = Settings::from_file(temp_file.path().to_str().unwrap());
        assert!(result.is_err(), "missing [storage] section should fail");
    }

    #[test]
    fn test_validation_rejects_zero_connect_timeout() {
        let config_content = r#"
[cache]
dir = "/tmp/cache"
disk_size_gb = 1.0

[storage]
url = "s3://bucket/data"
connect_timeout_secs = 0

[servers]
"#;

        let temp_file = NamedTempFile::new().unwrap();
        std::fs::write(temp_file.path(), config_content).unwrap();

        let result = Settings::from_file(temp_file.path().to_str().unwrap());
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("connect_timeout_secs must be > 0"),
            "got: {err}"
        );
    }

    #[test]
    fn test_validation_rejects_duplicate_export_names() {
        let config_content = r#"
[cache]
dir = "/tmp/cache"
disk_size_gb = 1.0

[storage]
url = "s3://bucket/data"

[servers.nbd]

[[servers.nbd.exports]]
name = "vol1"
size_gb = 10.0

[[servers.nbd.exports]]
name = "vol1"
size_gb = 20.0
"#;

        let temp_file = NamedTempFile::new().unwrap();
        std::fs::write(temp_file.path(), config_content).unwrap();

        let result = Settings::from_file(temp_file.path().to_str().unwrap());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("duplicate export name"), "got: {err}");
    }
}
