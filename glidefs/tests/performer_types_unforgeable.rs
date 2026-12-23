//! The compiler checks that no performer type (`scripts/gates/performer-types.txt`) can be copied: a go-ahead the kernel gave once licenses one effect.
//! Text matching cannot see a derive hidden behind a second attribute, a `cfg_attr`, a macro or a manual impl; `assert_not_impl_any!` can, because it asks the
//! trait solver. `scripts/gates/gate-sites.py` (PERFORMER-TYPES-TEST) requires this file to name every type of that list, once per type, or the type must
//! carry a `<Type>::derive` row in `scripts/gates/performer-mints.txt` (a reviewed reason it is data and not a licence). Add the line here when you list a type.
use static_assertions::assert_not_impl_any;

assert_not_impl_any!(glidefs_kernels::gc_pass::Gauge: Clone, Copy);
assert_not_impl_any!(glidefs_kernels::handoff_phase::WritesEnded: Clone, Copy);
assert_not_impl_any!(glidefs_kernels::durability::RecoverPlan: Clone, Copy);
assert_not_impl_any!(glidefs_kernels::socket_path::PathAct: Clone, Copy);
assert_not_impl_any!(glidefs_kernels::ublk_admit_kernel::DelCommand: Clone, Copy);
assert_not_impl_any!(glidefs::block::cut_hold::CutHold<'static>: Clone, Copy);
assert_not_impl_any!(glidefs_kernels::gc_liveness::Retract: Clone, Copy);
assert_not_impl_any!(glidefs_kernels::oci_layer::Removal: Clone, Copy);
assert_not_impl_any!(glidefs_kernels::gc_liveness::Release: Clone, Copy);
assert_not_impl_any!(glidefs_kernels::gc_liveness::PutMark: Clone, Copy);
assert_not_impl_any!(glidefs_kernels::nbd_queue::QueueParam: Clone, Copy);
assert_not_impl_any!(glidefs_kernels::ublk_ctrl_kernel::RunFileRemoval: Clone, Copy);
assert_not_impl_any!(glidefs_kernels::snapshot_delete::AfterTomb: Clone, Copy);
assert_not_impl_any!(glidefs_kernels::detach_handoff::SweepHeld: Clone, Copy);
assert_not_impl_any!(glidefs_kernels::purge_plan::Accepted: Clone, Copy);
assert_not_impl_any!(glidefs_kernels::local_files::RetiredDir: Clone, Copy);
assert_not_impl_any!(glidefs_kernels::local_files::ProbeFile: Clone, Copy);
assert_not_impl_any!(glidefs_kernels::device_map_kernel::MapRemoval: Clone, Copy);
assert_not_impl_any!(glidefs_kernels::local_files::OwnFile: Clone, Copy);
assert_not_impl_any!(glidefs_kernels::handoff_phase::CommitGoAhead: Clone, Copy);
assert_not_impl_any!(glidefs_kernels::manifest_names::SidecarKey: Clone, Copy);
assert_not_impl_any!(glidefs_kernels::purge_gate::PurgeTarget: Clone, Copy);
assert_not_impl_any!(glidefs_kernels::gc_liveness::Quiet: Clone, Copy);
assert_not_impl_any!(glidefs_kernels::gc_liveness::Reclaim<()>: Clone, Copy);
assert_not_impl_any!(glidefs_kernels::cache_loss::AttachGo: Clone, Copy);

#[test]
fn the_performer_types_cannot_be_copied() {
    // the assertions above are compile-time; this test exists so `cargo test` builds the file
}
assert_not_impl_any!(glidefs_kernels::socket_path::RemoveStale: Clone, Copy);
assert_not_impl_any!(glidefs_kernels::cache_loss::ClearGo: Clone, Copy);
assert_not_impl_any!(glidefs_kernels::local_debt::IdGone: Clone, Copy);
assert_not_impl_any!(glidefs_kernels::cache_loss::DiscardGo: Clone, Copy);
