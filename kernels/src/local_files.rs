//! The files GlideFS removes or writes in its cache directory, named by a decision and not by a path a caller built. Each is a token with a
//! private field and no derive, minted by one fn here, and the performer that touches the disk takes the token (`scripts/gates/performer-types.txt`):
//! a local remove or write that has no token cannot be written, so it cannot name another export's file, the live pack-index tier or an
//! export's own file as a scratch.
//!
//! * [`own_file`]: `{export}.{ext}` for an `ext` an export owns ([`LOCAL_FILE_EXTS`]), or the checkpoint temporary `{export}.meta.tmp.{digits}`.
//!   Another export's file (`{x}.cache` for an export `x` that merely begins with this one's name) is not matched.
//! * [`retired_dir`]: a directory a past layout left that is there now, which a later release removes once. The live tier's directory is never one.
//! * [`probe_file`]: the scratch file a readiness probe writes and removes, unique per call and absent when the probe starts. Its name starts with a `.`, and an export's name starts
//!   alphanumeric (`manifest_names::export_name_admitted`), so no probe file is ever an export's file.
//!
//! Parsing and deciding are split. A string is read by plain Rust, unit-tested in `tests/local_files.rs`, into a class ([`DirClass`], [`Seen`], [`crate::boot_sweep::Kind`]);
//! the decision over the class is a Verus fn whose `ensures` states the rule, and production calls it:
//! * [`retired_licensed`]: a directory is removed only when its class is `Retired` and a stat found it `Present` (`thm_a_retired_dir_is_removed_only_when_retired_and_there`:
//!   never the live tier, never a directory nothing found; liveness: a retired directory that is there is removed).
//! * [`probe_licensed`]: the probe writes and removes only where a stat found nothing (`thm_a_probe_never_touches_a_file_it_did_not_create`; liveness: an absent name is licensed).
//! * [`crate::boot_sweep::removes`]: a stray temporary goes only under an exclusive lease (`own_file` classifies the name into a [`crate::boot_sweep::Kind`]).
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red, and `cargo test -p glidefs-kernels --features mut_x --test local_files` too):
//! `mut_retired_dirs_include_live` ([`retired_licensed`] licenses the live tier's directory too), `mut_retired_dir_unseen` (it licenses a directory nothing found),
//! `mut_probe_overwrites` ([`probe_licensed`] licenses a probe over whatever is there). Parsing mutants, red in a test only (a string is not in Verus's reach):
//! `mut_local_file_any` ([`own_file`] names any file), `mut_readiness_shared_probe` ([`probe_name`] ignores its sequence: every probe is the same file, so one's remove
//! fails the other's write).

use vstd::prelude::*;

verus! {

/// What a `stat` of a path found, read by the shell and handed to a decision: `Present` (any entry), `Absent` (`NotFound`), or `Unknown` (any other
/// error: nothing can be said about the path).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Seen {
    Absent,
    Present,
    Unknown,
}

/// What a directory name under the cache directory is: one an earlier layout left (`Retired`), the pack-index cache's live tier (`Live`), or neither.
/// Read from the name by [`known_dir`], never decided there.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DirClass {
    Retired,
    Live,
}

#[cfg(not(feature = "mut_retired_dir_never_removed"))]
pub open spec fn retired_licensed_spec(class: DirClass, seen: Seen) -> bool {
    class == DirClass::Retired && seen == Seen::Present
}

/// Mutation (the spec the exec early return implements): a retired directory is never licensed. The liveness lemma reads this spec, so it goes red in Verus.
#[cfg(feature = "mut_retired_dir_never_removed")]
pub open spec fn retired_licensed_spec(class: DirClass, seen: Seen) -> bool {
    false
}

/// Whether a directory of `class`, that a `stat` found as `seen`, is removed: only a retired one that is there. An absent directory is done (nothing to
/// remove) and an unknown one is the shell's error, so neither licenses a remove.
#[cfg(not(any(feature = "mut_retired_dirs_include_live", feature = "mut_retired_dir_unseen")))]
#[allow(clippy::match_like_matches_macro)] // verus! code: the form the proof needs
pub fn retired_licensed(class: DirClass, seen: Seen) -> (r: bool)
    ensures
        r == retired_licensed_spec(class, seen),
{
    // Mutation: a retired directory is never licensed (a later release never removes it).
    if cfg!(feature = "mut_retired_dir_never_removed") {
        return false;
    }
    match (class, seen) {
        (DirClass::Retired, Seen::Present) => true,
        _ => false,
    }
}

/// Mutation: the live tier's directory is retired too (removed with its contents).
#[cfg(feature = "mut_retired_dirs_include_live")]
pub fn retired_licensed(class: DirClass, seen: Seen) -> (r: bool)
    ensures
        r == retired_licensed_spec(class, seen),
{
    match (class, seen) {
        (DirClass::Retired, Seen::Present) => true,
        (DirClass::Live, Seen::Present) => true,
        _ => false,
    }
}

/// Mutation: a directory nothing found is licensed.
#[cfg(all(feature = "mut_retired_dir_unseen", not(feature = "mut_retired_dirs_include_live")))]
pub fn retired_licensed(class: DirClass, seen: Seen) -> (r: bool)
    ensures
        r == retired_licensed_spec(class, seen),
{
    match class {
        DirClass::Retired => true,
        _ => false,
    }
}

pub proof fn thm_a_retired_dir_is_removed_only_when_retired_and_there(class: DirClass, seen: Seen)
    ensures
        // The live tier is never removed, whatever a stat found; a directory neither retired nor live is never removed.
        class == DirClass::Live ==> !retired_licensed_spec(class, seen),
        retired_licensed_spec(class, seen) ==> class == DirClass::Retired && seen == Seen::Present,
        // Absent is done and unknown is an error, neither is a licence.
        seen != Seen::Present ==> !retired_licensed_spec(class, seen),
        // One-step completeness of the decision (the liveness proof is `lemma_a_fair_retired_stat_then_open_removes_the_dir`, over a run of opens).
        (class == DirClass::Retired && seen == Seen::Present) ==> retired_licensed_spec(class, seen),
{
}

/// Whether a retired directory is still there after one open that stat'ed it as `seen`: the open removes it exactly when [`retired_licensed_spec`] says so.
pub open spec fn retired_step(there: bool, class: DirClass, seen: Seen) -> bool {
    there && !retired_licensed_spec(class, seen)
}

/// Opens from the first of `evs` to the first that removes the directory ([`retired_licensed_spec`], so a mutant of the decision moves the distance);
/// `evs.len()` when none does.
pub open spec fn retired_dist(class: DirClass, evs: Seq<Seen>) -> nat
    decreases evs.len(),
{
    if evs.len() == 0 {
        0nat
    } else if retired_licensed_spec(class, evs[0]) {
        0nat
    } else {
        (1 + retired_dist(class, evs.skip(1))) as nat
    }
}

/// Ranking over the opens still to come: the opens until the one that removes the directory, plus the directory itself (1), or 0 once it is gone. EVERY
/// open from a state with the directory there lowers it ([`lemma_a_every_open_lowers_the_rank`]); none raises it.
pub open spec fn retired_rank(there: bool, class: DirClass, evs: Seq<Seen>) -> nat {
    if there { (1 + retired_dist(class, evs)) as nat } else { 0nat }
}

/// Every open (the removing one and each before it) strictly lowers the rank while the directory is there.
pub proof fn lemma_a_every_open_lowers_the_rank(there: bool, class: DirClass, evs: Seq<Seen>)
    requires
        there,
        evs.len() > 0,
    ensures
        retired_rank(retired_step(there, class, evs[0]), class, evs.skip(1)) < retired_rank(there, class, evs),
{
}

/// Whether the directory is there after the opens whose stats found `evs`, from `there`.
pub open spec fn retired_run(there: bool, class: DirClass, evs: Seq<Seen>) -> bool
    decreases evs.len(),
{
    if evs.len() == 0 { there } else { retired_run(retired_step(there, class, evs[0]), class, evs.skip(1)) }
}

/// The environment axiom **FA-stat-answers** (named; the same name in `models/ARCHITECTURE.md`): some stat of the path answers `Present` (a stat that
/// fails with an error other than `NotFound` is `Unknown`, and the open reports it, never skips it). For a class that is `Retired`.
pub open spec fn fair_stat_present(class: DirClass, evs: Seq<Seen>) -> bool {
    class == DirClass::Retired && exists|i: int| 0 <= i < evs.len() && (#[trigger] evs[i]) == Seen::Present
}

proof fn lemma_a_retired_gone_stays_gone(class: DirClass, evs: Seq<Seen>)
    ensures
        !retired_run(false, class, evs),
    decreases evs.len(),
{
    if evs.len() > 0 {
        lemma_a_retired_gone_stays_gone(class, evs.skip(1));
    }
}

/// Liveness partner of `retired_licensed`'s refusals: under FA-stat-answers (`requires`), the run of opens removes the retired directory ([`retired_rank`]
/// falls on every open, to 0 on the one whose stat found it; none raises it). Induction on the sequence. `mut_retired_dir_never_removed` cfgs
/// [`retired_licensed_spec`], which this lemma reads, so it fails in Verus.
pub proof fn lemma_a_fair_retired_stat_then_open_removes_the_dir(there: bool, class: DirClass, evs: Seq<Seen>)
    requires
        fair_stat_present(class, evs),
    ensures
        !retired_run(there, class, evs),
    decreases evs.len(),
{
    let i = choose|i: int| 0 <= i < evs.len() && (#[trigger] evs[i]) == Seen::Present;
    if there {
        lemma_a_every_open_lowers_the_rank(there, class, evs);
    }
    if i == 0 {
        assert(retired_rank(retired_step(there, class, evs[0]), class, evs.skip(1)) == 0);
        lemma_a_retired_gone_stays_gone(class, evs.skip(1));
    } else {
        assert(evs.skip(1)[i - 1] == evs[i]);
        lemma_a_fair_retired_stat_then_open_removes_the_dir(retired_step(there, class, evs[0]), class, evs.skip(1));
    }
}

#[cfg(not(feature = "mut_probe_never_licensed"))]
pub open spec fn probe_licensed_spec(seen: Seen) -> bool {
    seen == Seen::Absent
}

/// Mutation (the spec the exec early return implements): the probe is never licensed. The liveness lemma reads this spec, so it goes red in Verus.
#[cfg(feature = "mut_probe_never_licensed")]
pub open spec fn probe_licensed_spec(seen: Seen) -> bool {
    false
}

/// Whether the readiness probe writes and removes the file a `stat` found as `seen`: only where nothing is, so it never overwrites or removes a file it did
/// not create.
#[cfg(not(feature = "mut_probe_overwrites"))]
#[allow(clippy::match_like_matches_macro)] // verus! code: the form the proof needs
pub fn probe_licensed(seen: Seen) -> (r: bool)
    ensures
        r == probe_licensed_spec(seen),
{
    // Mutation: the probe is never licensed (readiness reports every cache directory unwritable).
    if cfg!(feature = "mut_probe_never_licensed") {
        return false;
    }
    match seen {
        Seen::Absent => true,
        _ => false,
    }
}

/// Mutation: a probe is licensed over whatever is there.
#[cfg(feature = "mut_probe_overwrites")]
pub fn probe_licensed(seen: Seen) -> (r: bool)
    ensures
        r == probe_licensed_spec(seen),
{
    true
}

pub proof fn thm_a_probe_never_touches_a_file_it_did_not_create(seen: Seen)
    ensures
        probe_licensed_spec(seen) ==> seen == Seen::Absent,
        seen == Seen::Present ==> !probe_licensed_spec(seen),
        seen == Seen::Unknown ==> !probe_licensed_spec(seen),
        // One-step completeness of the decision (the liveness proof is `lemma_a_fair_absent_stat_then_probe_runs`, over a run of probes).
        seen == Seen::Absent ==> probe_licensed_spec(seen),
{
}

/// Whether the probe still waits to run after one attempt whose stat of its file found `seen`: it runs exactly when [`probe_licensed_spec`] says so.
pub open spec fn probe_step(waiting: bool, seen: Seen) -> bool {
    waiting && !probe_licensed_spec(seen)
}

/// Attempts from the first of `evs` to the first that runs the probe ([`probe_licensed_spec`], so a mutant of the decision moves the distance); `evs.len()`
/// when none does.
pub open spec fn probe_dist(evs: Seq<Seen>) -> nat
    decreases evs.len(),
{
    if evs.len() == 0 {
        0nat
    } else if probe_licensed_spec(evs[0]) {
        0nat
    } else {
        (1 + probe_dist(evs.skip(1))) as nat
    }
}

/// Ranking over the attempts still to come: the attempts until the one that runs the probe, plus the probe itself (1), or 0 once it ran. EVERY attempt
/// from a state with the probe waiting lowers it ([`lemma_a_every_attempt_lowers_the_probe_rank`]); none raises it.
pub open spec fn probe_rank(waiting: bool, evs: Seq<Seen>) -> nat {
    if waiting { (1 + probe_dist(evs)) as nat } else { 0nat }
}

/// Every attempt (the one that runs the probe and each before it) strictly lowers the rank while the probe waits.
pub proof fn lemma_a_every_attempt_lowers_the_probe_rank(waiting: bool, evs: Seq<Seen>)
    requires
        waiting,
        evs.len() > 0,
    ensures
        probe_rank(probe_step(waiting, evs[0]), evs.skip(1)) < probe_rank(waiting, evs),
{
}

/// Whether the probe still waits after the attempts whose stats found `evs`, from `waiting`.
pub open spec fn probe_run(waiting: bool, evs: Seq<Seen>) -> bool
    decreases evs.len(),
{
    if evs.len() == 0 { waiting } else { probe_run(probe_step(waiting, evs[0]), evs.skip(1)) }
}

/// The environment axiom **FA-probe-name-free** (named; the same name in `models/ARCHITECTURE.md`): some attempt finds nothing at the probe's name (the name
/// is unique per `(pid, seq)`, so a probe of the next number does; a leftover at one name is reported unwritable, visibly, not licensed).
pub open spec fn fair_probe_name_free(evs: Seq<Seen>) -> bool {
    exists|i: int| 0 <= i < evs.len() && (#[trigger] evs[i]) == Seen::Absent
}

proof fn lemma_a_probe_ran_stays_ran(evs: Seq<Seen>)
    ensures
        !probe_run(false, evs),
    decreases evs.len(),
{
    if evs.len() > 0 {
        lemma_a_probe_ran_stays_ran(evs.skip(1));
    }
}

/// Liveness partner of `probe_licensed`'s refusals: under FA-probe-name-free (`requires`), the run of attempts runs the probe ([`probe_rank`] falls on every
/// attempt, to 0 on the one that finds the name free; none raises it). Induction on the sequence. `mut_probe_never_licensed` cfgs [`probe_licensed_spec`],
/// which this lemma reads, so it fails in Verus.
pub proof fn lemma_a_fair_absent_stat_then_probe_runs(waiting: bool, evs: Seq<Seen>)
    requires
        fair_probe_name_free(evs),
    ensures
        !probe_run(waiting, evs),
    decreases evs.len(),
{
    let i = choose|i: int| 0 <= i < evs.len() && (#[trigger] evs[i]) == Seen::Absent;
    if waiting {
        lemma_a_every_attempt_lowers_the_probe_rank(waiting, evs);
    }
    if i == 0 {
        assert(probe_rank(probe_step(waiting, evs[0]), evs.skip(1)) == 0);
        lemma_a_probe_ran_stays_ran(evs.skip(1));
    } else {
        assert(evs.skip(1)[i - 1] == evs[i]);
        lemma_a_fair_absent_stat_then_probe_runs(probe_step(waiting, evs[0]), evs.skip(1));
    }
}

} // verus!

/// The extensions of the files an export owns in `cache_dir` as `{name}.{ext}`: the cache, the flushing file, metadata, the WAL and its lockfiles, the WAL's
/// two rewrite temporaries (`init.rs`, `wal.rs`), the rotation marker, the token with its temporary, the pool record with its temporary, the attach id (bug 22) with its temporary and the boot record.
pub const LOCAL_FILE_EXTS: [&str; 16] = [
    "cache", "flushing", "meta", "wal", "wal.lock", "wal.handoff.lock", "wal.tmp", "wal.v2tmp", "rotation", "token", "token.tmp", "pool", "pool.tmp", "attach", "attach.tmp", "boot",
];

/// The extensions of the two WAL lockfiles. A purge removes them last, under the WAL's purge lock (`WalPurge::finish`), never as a file of the sweep:
/// [`OwnFile::is_wal_lock`].
pub const WAL_LOCK_EXTS: [&str; 2] = ["wal.lock", "wal.handoff.lock"];

/// The directory of the pack-index cache's live tier (`PackIndexCache::open_with_sizes`); never retired.
pub const LIVE_PACK_INDEX_DIR: &str = "foyer_pack_index_v3";

/// Directories an earlier layout left under `cache_dir`. The v2 layout kept one file per 16 MiB block (128 fds per cache); the tier is one file now.
const RETIRED: [&str; 1] = ["foyer_pack_index_v2"];

/// A file an export owns in its cache directory: minted only by [`own_file`].
pub struct OwnFile {
    name: String,
    wal_lock: bool,
    stray: bool,
}

impl OwnFile {
    /// Whether this is one of the two WAL lockfiles ([`WAL_LOCK_EXTS`]): removed last, under the purge lock, not by the sweep.
    pub fn is_wal_lock(&self) -> bool {
        self.wal_lock
    }

    /// The file's name in the cache directory.
    pub fn file_name(&self) -> &str {
        &self.name
    }

    /// Whether this is a temporary of a write that has to finish to matter ([`STRAY_EXTS`], or a checkpoint temporary), not a file a restart needs.
    pub fn kind(&self) -> crate::boot_sweep::Kind {
        if self.stray { crate::boot_sweep::Kind::Stray } else { crate::boot_sweep::Kind::Other }
    }
}

/// The extensions of the WAL's two rewrite temporaries: a write that never finished leaves one (`init.rs`, `wal.rs`).
pub const STRAY_EXTS: [&str; 2] = ["wal.tmp", "wal.v2tmp"];

/// `Some` for a file `export` owns: `{export}.{ext}` with `ext` in [`LOCAL_FILE_EXTS`], or `{export}.meta.tmp.{id}` with `id` all digits (one per
/// checkpoint, left by a failed or crashed one). `None` for any other name, another export's file included.
///
/// Mutation: `mut_local_file_any` names every file.
pub fn own_file(export: &str, file: &str) -> Option<OwnFile> {
    if cfg!(feature = "mut_local_file_any") {
        return Some(OwnFile { name: file.to_string(), wal_lock: WAL_LOCK_EXTS.iter().any(|e| file.ends_with(&format!(".{e}"))), stray: false });
    }
    let rest = file.strip_prefix(export)?.strip_prefix('.')?;
    let tmp_id = rest.strip_prefix("meta.tmp.").is_some_and(|id| !id.is_empty() && id.bytes().all(|b| b.is_ascii_digit()));
    if LOCAL_FILE_EXTS.contains(&rest) || tmp_id {
        Some(OwnFile { name: file.to_string(), wal_lock: WAL_LOCK_EXTS.contains(&rest), stray: tmp_id || STRAY_EXTS.contains(&rest) })
    } else {
        None
    }
}

/// The go-ahead to sweep `file` when an export opens: `Some` only for a stray temporary of `export` ([`own_file`] with [`OwnFile::kind`]) under an
/// open that holds the export's WAL lease exclusively (`boot_sweep::removes`, proven). A passive open (`Held::Shared`) sweeps nothing: the
/// predecessor's write may be in flight.
pub fn stray_tmp(export: &str, file: &str, held: crate::boot_sweep::Held) -> Option<OwnFile> {
    let own = own_file(export, file)?;
    if crate::boot_sweep::removes(held, own.kind()) { Some(own) } else { None }
}

/// A directory an earlier layout left: minted only by [`retired_dir`].
pub struct RetiredDir {
    name: &'static str,
}

impl RetiredDir {
    /// The directory's name under the cache directory.
    pub fn dir_name(&self) -> &'static str {
        self.name
    }
}

/// The names of the directories an earlier layout left. The live tier ([`LIVE_PACK_INDEX_DIR`]) is never among them.
pub fn retired_names() -> Vec<&'static str> {
    RETIRED.to_vec()
}

/// Read a directory name into its class: the live tier, a retired directory of an earlier layout, or neither (`None`: not a name this module knows).
/// Plain parsing: whether it is removed is [`retired_licensed`]'s.
pub fn known_dir(name: &str) -> Option<(&'static str, DirClass)> {
    if name == LIVE_PACK_INDEX_DIR {
        return Some((LIVE_PACK_INDEX_DIR, DirClass::Live));
    }
    RETIRED.iter().find(|n| **n == name).map(|n| (*n, DirClass::Retired))
}

/// The go-ahead to remove the directory `name`, from what a `stat` of it found: `Some` only when [`retired_licensed`] (proven) says its class is retired
/// and it is there. An absent directory is done (nothing to remove) and an unknown one is the shell's error, so neither licenses a remove. The live
/// tier is never licensed.
pub fn retired_dir(name: &str, seen: Seen) -> Option<RetiredDir> {
    let (dir, class) = known_dir(name)?;
    if retired_licensed(class, seen) { Some(RetiredDir { name: dir }) } else { None }
}

/// The scratch file a readiness probe writes and removes: minted only by [`probe_file`].
pub struct ProbeFile {
    name: String,
}

impl ProbeFile {
    /// The file's name in the cache directory.
    pub fn file_name(&self) -> &str {
        &self.name
    }
}

/// The name of process `pid`'s `seq`th probe file: distinct for every `(pid, seq)`, so two probes never share a file (one's remove would fail the
/// other's write and report a healthy node's cache as unwritable). A dot file: an export's name starts alphanumeric, so it is never an export's.
///
/// Mutation: `mut_readiness_shared_probe` ignores both: every probe is `.health-probe`.
pub fn probe_name(pid: u32, seq: u64) -> String {
    if cfg!(feature = "mut_readiness_shared_probe") {
        return ".health-probe".to_string();
    }
    format!(".health-probe.{pid}.{seq}")
}

/// The go-ahead to write and remove the probe file `name` (from [`probe_name`]), from what a `stat` of it found: `Some` only when [`probe_licensed`] (proven)
/// says nothing is there, so the probe never overwrites or removes a file it did not create (a leftover of a crashed probe is kept and the check reports
/// the directory unwritable, visibly, until the next probe uses its next number).
pub fn probe_file(name: String, seen: Seen) -> Option<ProbeFile> {
    if probe_licensed(seen) { Some(ProbeFile { name }) } else { None }
}
