pub mod api;
pub mod base_cache;
pub mod base_trailer;
#[allow(unsafe_code)] // Lock-free AtomicPtr page table requires raw pointer ops
pub mod block_map;
pub mod bounded_store;
pub mod cache;
pub mod cut_hold;
#[allow(unsafe_code)] // libc::statvfs FFI
pub mod capacity_monitor;
pub mod error;
pub mod detach;
pub mod fence;
pub mod flush_scheduler;
pub mod foyer_engine;
pub mod handler;
pub mod lease;
pub mod content_store;
pub mod manifest;
pub mod pack;
pub mod pack_ref;
pub mod pack_index_cache;
pub mod readahead;
mod read_window;
pub mod registry;
pub mod scrubber;

pub(crate) mod local_tmp;
pub mod local_record;
pub mod local_sync;
pub mod metrics;
pub mod owed;
pub mod protocol;
pub mod router;
pub mod server;
pub mod state;
pub mod sync;
#[allow(unsafe_code)] // O_APPEND + libc::write/ftruncate/fsync FFI
pub mod wal;
pub mod live_count;
pub mod volume_manifest;
#[allow(unsafe_code)] // SIMD zero-check, positional I/O, SyncFile
pub mod write_cache;
pub mod write_trace;

// NBD kernel device management via netlink (Linux 4.10+)
#[cfg(target_os = "linux")]
#[allow(unsafe_code)] // Netlink socket FFI
pub mod nbd;

// Opcode policy for ublk zero-copy no-payload ops. Lives outside the
// Linux/ublk cfg so the WRITE_ZEROES-must-run contract is testable here.
pub mod ublk_zc_policy;

// The device-id map file writer and loader: shared by the ublk and nbd managers, so not behind the ublk feature. The file stays in
// ublk/ beside its architecture notes and the gates' site registry.
#[cfg(target_os = "linux")]
#[path = "ublk/device_map.rs"]
pub(crate) mod device_map;

// The per-device-id claim a ublk register and the startup sweep share: outside the ublk feature so its mutant is swept in the default build.
#[path = "ublk/id_claim.rs"]
pub(crate) mod ublk_id_claim;

// ublk transport (Linux 6.0+, io_uring-based userspace block device)
#[cfg(all(target_os = "linux", feature = "ublk"))]
#[allow(unsafe_code)] // io_uring + eventfd FFI, single-threaded executor
pub mod ublk;

// Re-export protocol types for fuzzing
#[cfg(feature = "fuzz")]
pub use protocol::{
    NBDClientFlags, NBDCommand, NBDOptionHeader, NBDRequest, NBDServerHandshake,
    NBD_IHAVEOPT, NBD_MAGIC, NBD_REQUEST_MAGIC,
};

// Re-exports for library API
#[allow(unused_imports)]
pub use metrics::{ExportMetrics, MetricsSnapshot};
#[allow(unused_imports)]
pub use router::{ExportInfo, ExportRouter, RouterError};
#[allow(unused_imports)]
pub use server::NBDServer;
#[allow(unused_imports)]
pub use state::{Active, DeviceState, Draining, Initializing, Recovering};
#[allow(unused_imports)]
pub use write_cache::{CacheError, WriteCache, WriteCacheConfig};

/// What a `stat` of `path` found, for the decisions in `glidefs_kernels::local_files`: `NotFound` is `Absent`, any other error `Unknown` (nothing can be
/// said about the path), never `Absent`.
pub(crate) fn local_seen(path: &std::path::Path) -> glidefs_kernels::local_files::Seen {
    use glidefs_kernels::local_files::Seen;
    match std::fs::symlink_metadata(path) {
        Ok(_) => Seen::Present,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Seen::Absent,
        Err(_) => Seen::Unknown,
    }
}
