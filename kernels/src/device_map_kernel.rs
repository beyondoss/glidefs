//! When a write of the ublk device-id map (`ublk_devices.json`) has covered a change, and when the writer has nothing left to write: pure
//! over the change counter, proven with Verus. Called by `glidefs`'s `ublk/device_map.rs`: the map is written off the `UblkServer` mutex, one
//! write for every change that arrived while the last one ran, and a caller that must not answer before its change is on disk (an add's 201,
//! a delete's kill) awaits it.
//!
//! * [`covered`]: a change numbered `rev` is on disk once a write of snapshot `written` landed with `written >= rev`; never before.
//! * [`needs_write`]: the writer writes while the newest change is past the last write, and only then.
//!
//! Theorems (the row's whole text, no bound on the counters):
//! * [`thm_a_flush_resolves_only_when_a_write_covers_its_change`]: `covered(written, rev)` implies the written snapshot holds change `rev`
//!   (`written >= rev`), so a caller answered is never answered ahead of the file.
//! * [`thm_the_writer_never_stops_with_an_uncovered_change`] (liveness): when `needs_write(latest, written)` is false, every change up to
//!   `latest` is `covered`, so every awaiting caller resolves; and when it is true a write of `latest` follows and covers them all.
//!
//! Mutations (`scripts/verify-kernels.sh --features <m>` must go red, and the glidefs test named beside it fail):
//! `mut_flush_unwritten` (a change is covered before any write: `device_map::tests::a_flush_waits_for_the_file_write`),
//! `mut_writer_stops_early` (the writer stops while the newest change is past the last write:
//! `device_map::tests::a_change_that_arrives_during_a_write_is_written_too`).

use vstd::prelude::*;

verus! {

/// Whether the file holds change `rev` once the write of snapshot `written` landed.
pub open spec fn covered_spec(written: u64, rev: u64) -> bool {
    written >= rev
}

#[cfg(not(feature = "mut_flush_unwritten"))]
pub fn covered(written: u64, rev: u64) -> (r: bool)
    ensures
        r == covered_spec(written, rev),
{
    written >= rev
}

/// Mutation: a change is covered before it is written.
#[cfg(feature = "mut_flush_unwritten")]
pub fn covered(written: u64, rev: u64) -> (r: bool)
    ensures
        r == covered_spec(written, rev),
{
    true
}

/// Whether the writer has a snapshot to write: the newest change `latest` is past the last write `written`.
pub open spec fn needs_write_spec(latest: u64, written: u64) -> bool {
    latest > written
}

#[cfg(not(feature = "mut_writer_stops_early"))]
pub fn needs_write(latest: u64, written: u64) -> (r: bool)
    ensures
        r == needs_write_spec(latest, written),
{
    latest > written
}

/// Mutation: the writer stops after one write whatever arrived while it ran.
#[cfg(feature = "mut_writer_stops_early")]
pub fn needs_write(latest: u64, written: u64) -> (r: bool)
    ensures
        r == needs_write_spec(latest, written),
{
    written == 0 && latest > 0
}

pub proof fn thm_a_flush_resolves_only_when_a_write_covers_its_change(written: u64, rev: u64)
    ensures
        covered_spec(written, rev) ==> written >= rev,
        // Liveness partner: the write of the newest snapshot covers every change up to it.
        forall|r: u64| r <= rev ==> covered_spec(rev, r),
{
}

pub proof fn thm_the_writer_never_stops_with_an_uncovered_change(latest: u64, written: u64)
    ensures
        !needs_write_spec(latest, written) ==> forall|r: u64| r <= latest ==> covered_spec(written, r),
        // A write of the newest snapshot leaves nothing to write.
        !needs_write_spec(latest, latest),
{
}

} // verus!
