//! GlideFS's decision kernels: pure functions from inputs to decisions, with no I/O, no clock and no runtime. Depends on
//! `vstd` only (`tests/dependencies.rs` checks it), so Verus can verify it where it cannot verify `glidefs`. The proofs live
//! in each module's `verus!` block and `scripts/verify-kernels.sh` checks them.

pub mod attach_kernel;
pub mod attempts;
pub mod backfill_kernel;
pub mod block_counters;
pub mod claim_kernel;
pub mod compaction_kernel;
pub mod completion_kernel;
pub mod cut_hold;
pub mod cut_publish;
pub mod detach_handoff;
pub mod device_map_kernel;
pub mod device_teardown;
pub mod detach_kernel;
pub mod durability;
pub mod export_lifecycle;
pub mod fence_kernel;
pub mod flush_kernel;
pub mod manifest_cover;
pub mod manifest_decode;
pub mod manifest_publish;
pub mod multipart_abort;
pub mod marker_release;
pub mod pack_index;
pub mod copy_verdict;
<<<<<<< HEAD
pub mod create_kernel;
=======
pub mod pack_put;
>>>>>>> jared/copy-verdict
pub mod gc_liveness;
pub mod live_after;
pub mod manifest_names;
pub mod oci_blobs;
pub mod oci_layer;
pub mod object_owner;
pub mod handoff_phase;
pub mod flushing_file;
pub mod pack_liveness;
pub mod preimage;
pub mod promote;
pub mod promote_base;
pub mod purge_gate;
pub mod purge_index;
pub mod purge_tally;
pub mod read_locate;
pub mod seq_counter;
pub mod snapshot_objects;
pub mod snapshot_owner;
pub mod snapshot_put;
pub mod store_probe;
pub mod write_guard;
pub mod write_order;
pub mod ublk_admit_kernel;
pub mod ublk_ctrl_kernel;
