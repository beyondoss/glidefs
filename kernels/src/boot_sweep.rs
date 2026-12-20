//! Whether an export's open removes a file it finds in its cache directory: a crash leaves the temporaries of a write that never finished
//! (`{name}.meta.tmp.{id}` of a checkpoint, `{name}.wal.tmp` and `{name}.wal.v2tmp` of a WAL rewrite), and a name that is never purged keeps them
//! forever unless the open sweeps them. Pure, proven with Verus; `local_files::stray_tmp` mints the go-ahead from it and `write_cache::init` performs.
//!
//! * [`Held`]: what the opener holds of the export's WAL lease. `Exclusive` is a cold open that took BOTH lockfiles (`wal_lock::claim`: a cold hold
//!   other than a refusal needs both slots acquired, so no other process writes the export's files and no earlier cache of this process is alive);
//!   `Shared` is a passive (handoff successor) open, whose predecessor still writes.
//! * [`removes`]: the sweep removes a file exactly when the lease is `Exclusive` and the file is a stray temporary.
//!
//! Theorem [`thm_a_sweep_removes_only_a_stray_under_an_exclusive_lease`]: no file is removed under a `Shared` lease (a live writer may own it) and
//! no file that is not a stray temporary is removed (the cache, the WAL, the metadata a restart needs); liveness: every stray temporary under an
//! `Exclusive` lease is removed.
//!
//! Mutation (`scripts/verify-kernels.sh --features mut_sweep_ignores_lease` must go red): `mut_sweep_ignores_lease` removes under a `Shared` lease too
//! (a handoff successor deletes the predecessor's in-flight temporary: `tests/boot_sweep.rs`).

use vstd::prelude::*;

verus! {

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Held {
    Exclusive,
    Shared,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// A temporary of a write that never finished.
    Stray,
    /// Any other file of the export.
    Other,
}

pub open spec fn removes_spec(held: Held, kind: Kind) -> bool {
    held == Held::Exclusive && kind == Kind::Stray
}

#[cfg(not(feature = "mut_sweep_ignores_lease"))]
#[allow(clippy::match_like_matches_macro)] // verus! code: the form the proof needs
pub fn removes(held: Held, kind: Kind) -> (r: bool)
    ensures
        r == removes_spec(held, kind),
{
    match (held, kind) {
        (Held::Exclusive, Kind::Stray) => true,
        _ => false,
    }
}

/// Mutation: the sweep ignores what the opener holds.
#[cfg(feature = "mut_sweep_ignores_lease")]
pub fn removes(held: Held, kind: Kind) -> (r: bool)
    ensures
        r == removes_spec(held, kind),
{
    kind == Kind::Stray
}

pub proof fn thm_a_sweep_removes_only_a_stray_under_an_exclusive_lease(held: Held, kind: Kind)
    ensures
        removes_spec(held, kind) ==> held == Held::Exclusive && kind == Kind::Stray,
        held == Held::Shared ==> !removes_spec(held, kind),
        kind == Kind::Other ==> !removes_spec(held, kind),
        // Liveness partner: a stray temporary under an exclusive lease is removed.
        (held == Held::Exclusive && kind == Kind::Stray) ==> removes_spec(held, kind),
{
}

} // verus!
