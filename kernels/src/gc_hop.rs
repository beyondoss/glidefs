//! Theorem H: the collector's second scan cannot miss a pack that a chain of copies names. `gc_liveness` (Theorem G) reads each root class
//! in ONE event; production LISTs a class and then GETs each object over time, and a fork, a cut or a tag that lands after the LIST is not
//! read while the object it copied from may drop the pack before the GET. This module models what G abstracts away, one root at a time:
//!
//! * roots are a map of objects (heads and tags in `manifests/`, cuts in `snapshots/`) that name the pack or do not, each at a version;
//! * a pass LISTs a class (`HList`) and then reads each listed object separately (`HRead`), the classes in [`scan_after_spec`]'s order;
//! * a copy (`CpRead`, `CpLand`, `CpBump` for a cut, `CpFinish`) reads a root that names the pack, lands a new root naming it (a fork child, a
//!   cut, a tag, a promoted base: the destination may be a name that exists; a copy without the lock lands a manifest only), and commits
//!   after its bump (a cut) or after the re-read of its source (a fork);
//! * any root is a source, a child as well as a head, and any root may drop the pack (`Drop`) or go (`Del`: a snapshot delete, a purge).
//!
//! The rules (`mut_hop_*` in Cargo.toml turns each red):
//!
//! * **The re-LIST (forks, a snapshot's tag, a promote).** A copy that lands a manifest and does not hold its source's flush lock (`cut`
//!   false) commits only if its source is still found at the version it read ([`fork_verdict_spec`]: `mut_g3_no_recheck`) and writes nothing
//!   for the collector. After its last read the pass LISTs the manifests again ([`HRelist`]): a manifest it has not read at the listed version
//!   is read (`Reread`, [`needs_reread_spec`]; `mut_hop_relist_keys_only` compares keys only) until nothing is unread (`Done`, [`relist_next_spec`];
//!   `mut_hop_no_relist` is done whatever the LIST shows: today's collector) or [`MAX_RELIST_ROUNDS`] ran out (`GiveUp`: complete is false).
//!   `col_inv` says why that is enough: a manifest the pass read at the version it still has, and that names the pack, was found; so a verified
//!   pass with nothing found has no named manifest at all, and a copy that lands after it has a source that names the pack (a named manifest, or a
//!   snapshot, and both are read), which is a contradiction.
//! * **The copy epoch (cuts, live tags).** A copy that lands a snapshot, or overwrites a name under its head's flush lock (`cut` true), bumps
//!   a prefix-wide epoch AFTER its root lands and BEFORE the lock is released ([`CpBump`]); a pass reads the epoch BEFORE it LISTs any class and
//!   trusts its second scan only if the epoch is unchanged at the end ([`epoch_stable_spec`], passed to [`delete_decision_spec`] as part of
//!   `complete`). A snapshot that lands after the snapshots were LISTed is not found by the re-LIST (it does not list snapshots) and its bump
//!   falls inside the scan. `mut_hop_today`: a pass trusts its scan whatever landed. `mut_hop_epoch_late`: the epoch is read after the first
//!   LIST. `mut_hop_bump_before_land`: the copy bumps before its root lands. A cut holds its head's flush lock from its read to its bump, so the
//!   head cannot change in between (`mut_hop_cut_unlocked`).
//!
//! * [`thm_h_no_live_pack_is_deleted`]: along every sequence of events of any number of passes and any number of copies in flight, no
//!   committed root, and no copy that can still commit, names a pack that is not in the store.
//!
//! Scope, exactly. H is about ROOTS: it does not model writers (a root gains a pack from a writer only by `Pub`, and a writer publishes only
//! while no pass stands on the pack: Theorem G's marker and claim, [`crate::gc_liveness`], proves a pass with a writer in flight never
//! deletes), the claim itself and the marker listing (G), or the time the pass takes. The pass here is the one G allows to delete: its claim
//! stands, no marker blocks. An uncommitted child is not a source and is not dropped by anyone (its export is not defined yet). It does not
//! model a fork into the source's own name from a snapshot (a restore in place): glidefs refuses it with 409 (D29), no production state reaches it.
//! A LIST is one instant (axiom `E-list`): a manifest that lands while a paginated LIST runs and is missed by it is shown by the next one
//! (or is gone).
//!
//! The epoch values are distinct per bump (axiom `E-fresh`: production writes a fresh random 64-bit token; a repeat has probability 2^-64).
//!
//! Liveness: only a cut's bump moves the epoch ([`lemma_only_a_cuts_bump_moves_the_epoch`]), a fork never does, and when the forks landing in a
//! round are at most half of what the round reads the pass is verified within `log2` rounds ([`lemma_a_pass_under_forks_is_verified`]; the
//! Stateright model `tests/gc_hop_live.rs` checks it over the production kernels). A pass under cuts alone is refused whenever a cut lands
//! during its second scan: P(trusted) = exp(-L*T) for a cut rate L and a scan of T seconds.

#[cfg(verus_only)]
use crate::copy_verdict::{copy_spec, Head, Phase, SObs, Sameness, SourceRead, Verdict, Via};
#[cfg(verus_only)]
use crate::gc_liveness::{delete_decision_spec, scan_after_spec, FinalAction, Kind};
use crate::gc_liveness::Root;
use vstd::prelude::*;

verus! {

/// What a copy's recheck of its source decides (a fork, a snapshot's tag, a promote): `copy_verdict::copy_spec` over the fresh read of today's
/// layout (no tomb, a live head of the source's incarnation; `content_store::fork_source_read`). `mut_g3_no_recheck` makes it commit anyway.
pub enum ForkVerdict {
    Commit,
    Rollback,
}

pub open spec fn fork_verdict_spec(found: bool, same: bool) -> ForkVerdict {
    let read = SourceRead {
        s_inc: 0,
        s: if found {
            SObs::Present { sameness: if same { Sameness::Same } else { Sameness::Differs } }
        } else {
            SObs::Absent
        },
        tomb: false,
        head: Head::Present { inc: 0, purging: false },
    };
    if copy_spec(Via::Snapshot, Phase::Recheck, read) == Verdict::Commit {
        ForkVerdict::Commit
    } else {
        ForkVerdict::Rollback
    }
}

/// A root object: does it name the pack, at which version (every write takes a new one). Its class is its key's ([`is_snap`]).
pub struct Rt {
    pub names: bool,
    pub ver: int,
}

/// One copy. `src` is the root it read, at version `rv`; `dst` the root it lands. `cut`: a cut or a tag, which holds the source's flush
/// lock from its read until it bumps, and does not roll back.
pub enum Cp {
    Idle,
    Read { src: int, rv: int, cut: bool },
    Landed { src: int, rv: int, dst: int, cut: bool },
    Bumped { src: int, rv: int, dst: int, cut: bool },
}

#[derive(PartialEq, Eq)]
pub enum Gp {
    Idle,
    Scan,
    Pending,
}

/// One pass over the pack: the epoch it read, the classes it has LISTed, the listed objects it has not read yet.
pub struct HCol {
    pub gp: Gp,
    pub ep_set: bool,
    pub e0: int,
    pub prev: Option<Root>,
    pub cur: Option<Root>,
    pub pend: Set<int>,
    pub listed_s: bool,
    pub listed_m: bool,
    pub found_s: bool,
    pub found_m: bool,
    pub complete: bool,
    /// The version of each root the pass has read (a root it has not read, or read and found gone, is absent).
    pub rd: Map<int, int>,
    /// The manifests LISTed again after the last read found nothing the pass had not read at its current version.
    pub vm: bool,
    /// The rounds of re-reading the re-LIST asked for.
    pub rounds: int,
}

pub struct HS {
    pub roots: Map<int, Rt>,
    pub vc: int,
    pub ep: int,
    pub cps: Map<int, Cp>,
    pub exists: bool,
    pub cols: Map<int, HCol>,
}

pub enum HEv {
    /// A writer's publish of a root naming the pack (Theorem G: only while no pass stands on the pack).
    Pub { r: int },
    /// A root stops naming the pack (its writer flushed, an overwrite).
    Drop { r: int },
    /// A root goes: a snapshot delete, a purge, a head delete.
    Del { r: int },
    CpRead { c: int, src: int, cut: bool },
    CpLand { c: int, dst: int },
    CpBump { c: int },
    CpFinish { c: int },
    HStart { w: int },
    HEp { w: int },
    HList { w: int },
    HRead { w: int, r: int, readable: bool },
    HEnd { w: int },
    /// The manifests are LISTed again after the last read: what the pass has not read at its current version is read (`Reread`), or the
    /// pass is verified (`Done`) or gives up (`GiveUp`: nothing is deleted).
    HRelist { w: int },
    HFinal { w: int },
    HDelete { w: int },
    HCrash { w: int },
}

/// A pass trusts its second scan only if no copy landed during it: the copy epoch it read before it LISTed any root class is the one it reads
/// after its last read. A copy that landed after the LIST is not read, and the root it copied from may drop the pack before the pass reads
/// that: the copy's bump falls inside the scan. `mut_hop_today`: today's collector, which trusts its scan whatever landed.
pub open spec fn epoch_stable_spec(before: int, after: int) -> bool {
    before == after || cfg!(feature = "mut_hop_today")
}

pub fn epoch_stable(before: u64, after: u64) -> (r: bool)
    ensures
        r == epoch_stable_spec(before as int, after as int),
{
    before == after || cfg!(feature = "mut_hop_today")
}

/// Liveness partner: a pass over a store no copy touched is trusted (no refusal without a copy).
pub proof fn lemma_a_pass_no_copy_touched_is_trusted(e: int)
    ensures
        epoch_stable_spec(e, e),
{
}

/// The value a copy writes to the epoch object from a random 64-bit draw: never `0`, which is what a pool no copy touched reads
/// (`mut_hop_zero_token`: the first copy would leave the epoch where it was).
pub open spec fn epoch_token_spec(random: int) -> int {
    if random == 0 && !cfg!(feature = "mut_hop_zero_token") {
        1
    } else {
        random
    }
}

pub fn epoch_token(random: u64) -> (t: u64)
    ensures
        t as int == epoch_token_spec(random as int),
        !cfg!(feature = "mut_hop_zero_token") ==> t != 0,
{
    if random == 0 && !cfg!(feature = "mut_hop_zero_token") {
        1
    } else {
        random
    }
}

/// The most rounds of re-reading a pass takes before it gives up (nothing is deleted): a round reads what landed during the one before.
pub const MAX_RELIST_ROUNDS: u32 = 16;

#[derive(PartialEq, Eq, Debug, Clone, Copy)]
pub enum RelistStep {
    /// Every manifest the re-LIST names was read at the version the re-LIST shows: the pass is verified.
    Done,
    /// Read what the re-LIST shows and the pass has not read at that version, then LIST again.
    Reread,
    /// The rounds ran out (forks land faster than they are read): the pass keeps every pack.
    GiveUp,
}

/// What the pass does after a re-LIST of the manifests: `clean` means the re-LIST showed nothing unread. `mut_hop_no_relist`: the pass
/// trusts its scan whatever the re-LIST shows (today's collector).
pub open spec fn relist_next_spec(clean: bool, round: int) -> RelistStep {
    if clean || cfg!(feature = "mut_hop_no_relist") {
        RelistStep::Done
    } else if round >= 16 {
        RelistStep::GiveUp
    } else {
        RelistStep::Reread
    }
}

pub fn relist_next(clean: bool, round: u32) -> (r: RelistStep)
    ensures
        r == relist_next_spec(clean, round as int),
{
    if clean || cfg!(feature = "mut_hop_no_relist") {
        RelistStep::Done
    } else if round >= MAX_RELIST_ROUNDS {
        RelistStep::GiveUp
    } else {
        RelistStep::Reread
    }
}

/// Whether the pass reads a manifest again: it has not read it, or the re-LIST shows another version than the one it read (an overwrite).
/// `mut_hop_relist_keys_only`: only a manifest the pass has never read counts (an overwrite that lands after the read is missed).
pub open spec fn needs_reread_spec(have_read: bool, same_version: bool) -> bool {
    !have_read || (!same_version && !cfg!(feature = "mut_hop_relist_keys_only"))
}

pub fn needs_reread(have_read: bool, same_version: bool) -> (r: bool)
    ensures
        r == needs_reread_spec(have_read, same_version),
{
    !have_read || (!same_version && !cfg!(feature = "mut_hop_relist_keys_only"))
}

/// Liveness. Forks, a snapshot's tag and a promote bump nothing: only a cut (and a live tag) moves the epoch.
pub proof fn lemma_only_a_cuts_bump_moves_the_epoch(s: HS, e: HEv)
    requires
        !cfg!(feature = "mut_hop_bump_before_land"),
    ensures
        step(s, e).ep != s.ep ==> e is CpBump,
{
}

/// A fork lands, is rechecked and commits without the epoch moving: a pass under forks alone is never refused for the epoch.
pub proof fn lemma_a_fork_leaves_the_epoch(s: HS, c: int, dst: int)
    requires
        !cfg!(feature = "mut_hop_bump_before_land"),
    ensures
        step(s, HEv::CpLand { c, dst }).ep == s.ep,
        step(s, HEv::CpFinish { c }).ep == s.ep,
{
}

pub open spec fn p2(n: nat) -> nat
    decreases n,
{
    if n == 0 { 1 } else { 2 * p2((n - 1) as nat) }
}

/// What a round must read, round by round (`ms(i)`: the manifests the re-LIST of round `i` shows unread). If the forks that land during a
/// round are at most half of the ones that round reads, the rounds halve: `ms(k) * 2^k <= ms(0)`.
pub proof fn lemma_rounds_halve(ms: spec_fn(nat) -> nat, k: nat)
    requires
        forall|i: nat| 2 * #[trigger] ms(i + 1) <= ms(i),
    ensures
        ms(k) * p2(k) <= ms(0),
    decreases k,
{
    if k == 0 {
        assert(p2(0) == 1);
    }
    if k > 0 {
        lemma_rounds_halve(ms, (k - 1) as nat);
        let j = (k - 1) as nat;
        assert(2 * ms(j + 1) <= ms(j));
        assert(j + 1 == k);
        assert(2 * ms(k) <= ms((k - 1) as nat));
        assert(p2(k) == 2 * p2((k - 1) as nat));
        assert(ms(k) * p2(k) == (2 * ms(k)) * p2((k - 1) as nat)) by (nonlinear_arith)
            requires p2(k) == 2 * p2((k - 1) as nat);
        assert((2 * ms(k)) * p2((k - 1) as nat) <= ms((k - 1) as nat) * p2((k - 1) as nat)) by (nonlinear_arith)
            requires 2 * ms(k) <= ms((k - 1) as nat);
    }
}

/// A pass is verified after `k` rounds when `2^k` exceeds what the first scan missed, if the forks landing in a round are at most half of
/// what the round reads: with `k <= 16` (`MAX_RELIST_ROUNDS`), up to 65535 forks that landed during the scan are absorbed, never refused.
pub proof fn lemma_a_pass_under_forks_is_verified(ms: spec_fn(nat) -> nat, k: nat)
    requires
        forall|i: nat| 2 * #[trigger] ms(i + 1) <= ms(i),
        ms(0) < p2(k),
    ensures
        ms(k) == 0,
{
    lemma_rounds_halve(ms, k);
    assert(ms(k) * p2(k) <= ms(0));
    if ms(k) > 0 {
        assert(ms(k) * p2(k) >= p2(k)) by (nonlinear_arith)
            requires ms(k) >= 1;
    }
}

/// A round that finds nothing unread ends the pass.
pub proof fn lemma_a_quiet_round_is_verified(round: int)
    ensures
        relist_next_spec(true, round) == RelistStep::Done,
{
}

pub open spec fn new_col() -> HCol {
    HCol {
        gp: Gp::Idle,
        ep_set: false,
        e0: 0,
        prev: None,
        cur: None,
        pend: Set::empty(),
        listed_s: false,
        listed_m: false,
        found_s: false,
        found_m: false,
        complete: true,
        rd: Map::empty(),
        vm: false,
        rounds: 0,
    }
}

pub open spec fn col(s: HS, w: int) -> HCol {
    if s.cols.dom().contains(w) {
        s.cols[w]
    } else {
        new_col()
    }
}

pub open spec fn with_col(s: HS, w: int, c: HCol) -> HS {
    HS { cols: s.cols.insert(w, c), ..s }
}

pub open spec fn cp(s: HS, c: int) -> Cp {
    if s.cps.dom().contains(c) {
        s.cps[c]
    } else {
        Cp::Idle
    }
}

pub open spec fn with_cp(s: HS, c: int, k: Cp) -> HS {
    HS { cps: s.cps.insert(c, k), ..s }
}

pub open spec fn rt_named(s: HS, r: int) -> bool {
    s.roots.dom().contains(r) && s.roots[r].names
}

/// The class of a root is a function of its key: `snapshots/` or `manifests/`.
pub open spec fn is_snap(r: int) -> bool {
    r % 2 == 0
}

pub open spec fn class_of(snap: bool) -> Root {
    if snap {
        Root::Snapshots
    } else {
        Root::Manifests
    }
}

pub open spec fn k_src(k: Cp) -> int {
    match k { Cp::Read { src, .. } => src, Cp::Landed { src, .. } => src, Cp::Bumped { src, .. } => src, Cp::Idle => 0 }
}

pub open spec fn k_rv(k: Cp) -> int {
    match k { Cp::Read { rv, .. } => rv, Cp::Landed { rv, .. } => rv, Cp::Bumped { rv, .. } => rv, Cp::Idle => 0 }
}

pub open spec fn k_dst(k: Cp) -> int {
    match k { Cp::Landed { dst, .. } => dst, Cp::Bumped { dst, .. } => dst, _ => 0 }
}

pub open spec fn k_cut(k: Cp) -> bool {
    match k { Cp::Read { cut, .. } => cut, Cp::Landed { cut, .. } => cut, Cp::Bumped { cut, .. } => cut, Cp::Idle => false }
}

/// A copy that has nothing left to do but commit or roll back: a cut after its bump, a copy without a bump after it landed.
pub open spec fn finishable(k: Cp) -> bool {
    match k {
        Cp::Bumped { .. } => true,
        Cp::Landed { cut, .. } => !cut,
        _ => false,
    }
}

/// The copy `k` has landed (or bumped) and its destination is `r`: `r` is not committed yet.
pub open spec fn dst_of(k: Cp, r: int) -> bool {
    match k {
        Cp::Landed { dst, .. } => dst == r,
        Cp::Bumped { dst, .. } => dst == r,
        _ => false,
    }
}

pub open spec fn landed_dst_of(k: Cp, r: int) -> bool {
    match k {
        Cp::Landed { dst, .. } => dst == r,
        _ => false,
    }
}

pub open spec fn is_dst(s: HS, r: int) -> bool {
    exists|c: int| #[trigger] dst_of(cp(s, c), r)
}

pub open spec fn landed_dst(s: HS, r: int) -> bool {
    exists|c: int| #[trigger] landed_dst_of(cp(s, c), r)
}

/// A cut or tag holds `r`'s flush lock from its read to its bump (`mut_hop_cut_unlocked`: it does not).
pub open spec fn locked_cp(k: Cp, r: int) -> bool {
    !cfg!(feature = "mut_hop_cut_unlocked") && match k {
        Cp::Read { src, cut, .. } => cut && src == r,
        Cp::Landed { src, cut, .. } => cut && src == r,
        _ => false,
    }
}

pub open spec fn locked(s: HS, r: int) -> bool {
    exists|c: int| #[trigger] locked_cp(cp(s, c), r)
}

pub open spec fn unchanged(s: HS, src: int, rv: int) -> bool {
    s.roots.dom().contains(src) && s.roots[src].ver == rv
}

/// The copy `k` can still commit: a cut always does once it has landed; a fork only if its source is still at the version it read.
pub open spec fn can_commit(s: HS, k: Cp) -> bool {
    match k {
        Cp::Landed { src, rv, cut, .. } => cut || unchanged(s, src, rv),
        Cp::Bumped { src, rv, cut, .. } => cut || unchanged(s, src, rv),
        _ => false,
    }
}

pub open spec fn live_root(s: HS) -> bool {
    exists|r: int| #[trigger] rt_named(s, r) && !is_dst(s, r)
}

pub open spec fn live_copy(s: HS) -> bool {
    exists|c: int| #[trigger] can_commit(s, cp(s, c))
}

/// Something names the pack and counts: a committed root, or a copy that can still commit.
pub open spec fn live(s: HS) -> bool {
    live_root(s) || live_copy(s)
}

pub open spec fn any_on(s: HS) -> bool {
    exists|w: int| #[trigger] col(s, w).gp != Gp::Idle
}

pub open spec fn listed(c: HCol, snap: bool) -> bool {
    if snap {
        c.listed_s
    } else {
        c.listed_m
    }
}

pub open spec fn unread(c: HCol, r: int) -> bool {
    c.cur == Some(class_of(is_snap(r))) && c.pend.contains(r)
}

/// The manifests a re-LIST shows that the pass must read: not read yet, or read at another version.
pub open spec fn reread_set(s: HS, c: HCol) -> Set<int> {
    s.roots.dom().filter(|r: int| !is_snap(r) && needs_reread_spec(c.rd.dom().contains(r), c.rd.dom().contains(r) && c.rd[r] == s.roots[r].ver))
}

/// The pass after a re-LIST: verified, reading what the re-LIST showed, or given up.
pub open spec fn relist_col(s: HS, c: HCol) -> HCol {
    let k = relist_next_spec(relist_clean(s, c), c.rounds);
    if k == RelistStep::Done {
        HCol { vm: true, ..c }
    } else if k == RelistStep::Reread {
        HCol { cur: Some(Root::Manifests), pend: reread_set(s, c), rounds: c.rounds + 1, ..c }
    } else {
        HCol { vm: true, complete: false, ..c }
    }
}

pub open spec fn relist_clean(s: HS, c: HCol) -> bool {
    forall|r: int| !(#[trigger] reread_set(s, c).contains(r))
}

pub open spec fn step(s: HS, e: HEv) -> HS {
    match e {
        HEv::Pub { r } => if s.exists && !any_on(s) && !is_dst(s, r) && !locked(s, r) {
            HS { roots: s.roots.insert(r, Rt { names: true, ver: s.vc + 1 }), vc: s.vc + 1, ..s }
        } else {
            s
        },
        HEv::Drop { r } => if rt_named(s, r) && !is_dst(s, r) && !locked(s, r) {
            HS { roots: s.roots.insert(r, Rt { names: false, ver: s.vc + 1 }), vc: s.vc + 1, ..s }
        } else {
            s
        },
        HEv::Del { r } => if s.roots.dom().contains(r) && !is_dst(s, r) && !locked(s, r) {
            HS { roots: s.roots.remove(r), ..s }
        } else {
            s
        },
        HEv::CpRead { c, src, cut } => if cp(s, c) == Cp::Idle && rt_named(s, src) && !is_dst(s, src) && (!cut || !is_snap(src)) {
            // `mut_hop_bump_before_land`: the copy bumps the epoch here, before its root lands.
            let ep = if cfg!(feature = "mut_hop_bump_before_land") && cut { s.ep + 1 } else { s.ep };
            HS { ep, ..with_cp(s, c, Cp::Read { src, rv: s.roots[src].ver, cut }) }
        } else {
            s
        },
        HEv::CpLand { c, dst } => match cp(s, c) {
            Cp::Read { src, rv, cut } => if dst != src && !is_dst(s, dst) && !locked(s, dst) && (!cut || unchanged(s, src, rv)) && (cut || !is_snap(dst)) {
                HS {
                    roots: s.roots.insert(dst, Rt { names: true, ver: s.vc + 1 }),
                    vc: s.vc + 1,
                    ..with_cp(s, c, Cp::Landed { src, rv, dst, cut })
                }
            } else {
                s
            },
            _ => s,
        },
        HEv::CpBump { c } => match cp(s, c) {
            Cp::Landed { src, rv, dst, cut } => if cut {
                let ep = if cfg!(feature = "mut_hop_bump_before_land") { s.ep } else { s.ep + 1 };
                HS { ep, ..with_cp(s, c, Cp::Bumped { src, rv, dst, cut }) }
            } else {
                s
            },
            _ => s,
        },
        // A cut or a live tag finishes after its bump (it always commits); a fork, a snapshot's tag or a promote (no bump) right after its
        // recheck: it commits only if its source is still found at the version it read.
        HEv::CpFinish { c } => if finishable(cp(s, c)) {
            let k = cp(s, c);
            let verdict = if k_cut(k) {
                ForkVerdict::Commit
            } else {
                fork_verdict_spec(s.roots.dom().contains(k_src(k)), unchanged(s, k_src(k), k_rv(k)))
            };
            if verdict == ForkVerdict::Commit {
                with_cp(s, c, Cp::Idle)
            } else {
                HS { roots: s.roots.remove(k_dst(k)), ..with_cp(s, c, Cp::Idle) }
            }
        } else {
            s
        },
        HEv::HStart { w } => if col(s, w).gp == Gp::Idle && s.exists {
            with_col(s, w, HCol { gp: Gp::Scan, ep_set: !cfg!(feature = "mut_hop_epoch_late"), e0: s.ep, ..new_col() })
        } else {
            s
        },
        HEv::HEp { w } => if col(s, w).gp == Gp::Scan && !col(s, w).ep_set {
            with_col(s, w, HCol { ep_set: true, e0: s.ep, ..col(s, w) })
        } else {
            s
        },
        HEv::HList { w } => {
            let c = col(s, w);
            if c.gp == Gp::Scan && c.cur == None::<Root> && !c.vm && (c.ep_set || cfg!(feature = "mut_hop_epoch_late")) {
                match scan_after_spec(Kind::Pack, c.prev) {
                    Some(root) => with_col(s, w, HCol {
                        cur: Some(root),
                        pend: s.roots.dom().filter(|r: int| is_snap(r) == (root == Root::Snapshots)),
                        listed_s: c.listed_s || root == Root::Snapshots,
                        listed_m: c.listed_m || root == Root::Manifests,
                        ..c
                    }),
                    None => s,
                }
            } else {
                s
            }
        },
        HEv::HRead { w, r, readable } => {
            let c = col(s, w);
            if c.gp == Gp::Scan && c.cur != None::<Root> && c.pend.contains(r) {
                let named = readable && rt_named(s, r);
                with_col(s, w, HCol {
                    pend: c.pend.remove(r),
                    rd: if readable && s.roots.dom().contains(r) { c.rd.insert(r, s.roots[r].ver) } else { c.rd },
                    complete: c.complete && readable,
                    found_s: c.found_s || (named && c.cur == Some(Root::Snapshots)),
                    found_m: c.found_m || (named && c.cur == Some(Root::Manifests)),
                    ..c
                })
            } else {
                s
            }
        },
        HEv::HEnd { w } => {
            let c = col(s, w);
            if c.gp == Gp::Scan && c.cur != None::<Root> && c.pend == Set::<int>::empty() {
                with_col(s, w, HCol { prev: c.cur, cur: None, ..c })
            } else {
                s
            }
        },
        HEv::HRelist { w } => {
            let c = col(s, w);
            if c.gp == Gp::Scan && c.cur == None::<Root> && c.listed_s && c.listed_m && !c.vm {
                with_col(s, w, relist_col(s, c))
            } else {
                s
            }
        },
        HEv::HFinal { w } => {
            let c = col(s, w);
            if c.gp == Gp::Scan && c.cur == None::<Root> && c.listed_s && c.listed_m && c.vm {
                // The claim stands and no marker blocks (G); the scans are complete only if every read answered and no copy landed.
                match delete_decision_spec(true, false, c.found_m, c.found_s, c.complete && c.ep_set && epoch_stable_spec(c.e0, s.ep)) {
                    FinalAction::Delete => with_col(s, w, HCol { gp: Gp::Pending, ..c }),
                    FinalAction::Release => with_col(s, w, new_col()),
                }
            } else {
                s
            }
        },
        HEv::HDelete { w } => if col(s, w).gp == Gp::Pending {
            HS { exists: false, ..with_col(s, w, new_col()) }
        } else {
            s
        },
        HEv::HCrash { w } => with_col(s, w, new_col()),
    }
}

/// The theorem's statement: nothing live names a pack that is not in the store.
pub open spec fn no_live_pack_missing(s: HS) -> bool {
    live(s) ==> s.exists
}

/// What one pass guarantees (whatever the others do):
/// * a root the pass read at the version it still has, and that names the pack, is a root the pass found (`rd`);
/// * while the epoch has not moved and nothing was found, every snapshot that names the pack and sits in a class the pass has LISTed is
///   still to be read, or is a cut's landed root (whose bump will move the epoch): a snapshot is landed by a cut only (a fork lands a manifest);
/// * once the manifests were LISTed again and showed nothing unread (`vm`), under the same conditions nothing at all is live, and nothing
///   can become live: the copies that land after it have a source that no longer names the pack;
/// * a pass that decided to delete leaves nothing live.
pub open spec fn col_inv(s: HS, c: HCol) -> bool {
    (c.gp == Gp::Scan ==> c.ep_set)
    && (c.gp == Gp::Scan && c.ep_set ==> c.e0 <= s.ep)
    && (c.gp == Gp::Scan ==> forall|r: int| #[trigger] c.pend.contains(r) ==> c.cur == Some(class_of(is_snap(r))))
    && (c.gp == Gp::Idle ==> c == new_col())
    && (c.cur == None::<Root> ==> c.pend == Set::<int>::empty())
    && (forall|r: int| #[trigger] c.rd.dom().contains(r) ==> c.rd[r] <= s.vc)
    && (forall|r: int| #[trigger] c.rd.dom().contains(r) && s.roots.dom().contains(r) && c.rd[r] == s.roots[r].ver && s.roots[r].names
        ==> if is_snap(r) { c.found_s } else { c.found_m })
    && (c.vm ==> c.gp != Gp::Idle && c.cur == None::<Root> && c.listed_s && c.listed_m)
    && (c.gp == Gp::Scan && c.ep_set && c.e0 == s.ep && c.complete && !c.found_s && !c.found_m ==> forall|r: int|
        #[trigger] rt_named(s, r) && is_snap(r) && c.listed_s ==> unread(c, r) || landed_dst(s, r))
    && (c.vm && c.gp == Gp::Scan && c.ep_set && c.e0 == s.ep && c.complete && !c.found_s && !c.found_m ==> !live(s))
    && (c.gp == Gp::Pending ==> !live(s))
}

pub open spec fn cp_inv(s: HS, k: Cp) -> bool {
    match k {
        Cp::Idle => true,
        Cp::Read { src, rv, cut } => rv <= s.vc && (unchanged(s, src, rv) ==> rt_named(s, src) && !is_dst(s, src))
            && (cut ==> unchanged(s, src, rv)),
        Cp::Landed { src, rv, dst, cut } => rv <= s.vc && (unchanged(s, src, rv) ==> rt_named(s, src) && !is_dst(s, src))
            && (cut ==> unchanged(s, src, rv)) && rt_named(s, dst) && (cut || !is_snap(dst)),
        Cp::Bumped { src, rv, dst, cut } => rv <= s.vc && (unchanged(s, src, rv) ==> rt_named(s, src) && !is_dst(s, src))
            && rt_named(s, dst) && cut,
    }
}

pub open spec fn inv(s: HS) -> bool {
    no_live_pack_missing(s)
    && s.vc >= 0
    && s.ep >= 0
    && (forall|r: int| #[trigger] s.roots.dom().contains(r) ==> s.roots[r].ver <= s.vc)
    && (forall|c: int| #[trigger] cp_inv(s, cp(s, c)))
    // one copy per destination
    && (forall|c1: int, c2: int, r: int| #[trigger] dst_of(cp(s, c1), r) && #[trigger] dst_of(cp(s, c2), r) ==> c1 == c2)
    && (forall|w: int| #[trigger] col_inv(s, col(s, w)))
}

pub open spec fn run(s: HS, t: Seq<HEv>) -> HS
    decreases t.len(),
{
    if t.len() == 0 {
        s
    } else {
        run(step(s, t[0]), t.subrange(1, t.len() as int))
    }
}

pub open spec fn init_state() -> HS {
    HS { roots: Map::empty(), vc: 0, ep: 0, cps: Map::empty(), exists: true, cols: Map::empty() }
}

// ---- The proof ----

/// With the copies unchanged, the questions asked of them have the same answers.
proof fn lemma_same_cps(s: HS, s2: HS)
    requires
        s2.cps == s.cps,
    ensures
        forall|c: int| #[trigger] cp(s2, c) == cp(s, c),
        forall|r: int| is_dst(s2, r) == is_dst(s, r),
        forall|r: int| landed_dst(s2, r) == landed_dst(s, r),
        forall|r: int| locked(s2, r) == locked(s, r),
{
    assert forall|c: int| #[trigger] cp(s2, c) == cp(s, c) by {}
    assert forall|r: int| is_dst(s2, r) == is_dst(s, r) by {
        if is_dst(s, r) {
            let c = choose|c: int| #[trigger] dst_of(cp(s, c), r);
            assert(dst_of(cp(s2, c), r));
        }
        if is_dst(s2, r) {
            let c = choose|c: int| #[trigger] dst_of(cp(s2, c), r);
            assert(dst_of(cp(s, c), r));
        }
    }
    assert forall|r: int| landed_dst(s2, r) == landed_dst(s, r) by {
        if landed_dst(s, r) {
            let c = choose|c: int| #[trigger] landed_dst_of(cp(s, c), r);
            assert(landed_dst_of(cp(s2, c), r));
        }
        if landed_dst(s2, r) {
            let c = choose|c: int| #[trigger] landed_dst_of(cp(s2, c), r);
            assert(landed_dst_of(cp(s, c), r));
        }
    }
    assert forall|r: int| locked(s2, r) == locked(s, r) by {
        if locked(s, r) {
            let c = choose|c: int| #[trigger] locked_cp(cp(s, c), r);
            assert(locked_cp(cp(s2, c), r));
        }
        if locked(s2, r) {
            let c = choose|c: int| #[trigger] locked_cp(cp(s2, c), r);
            assert(locked_cp(cp(s, c), r));
        }
    }
}

/// Same roots, same copies: the same things are live.
proof fn lemma_live_same(s: HS, s2: HS)
    requires
        s2.roots == s.roots,
        s2.cps == s.cps,
    ensures
        live(s2) == live(s),
{
    lemma_same_cps(s, s2);
    if live_root(s) {
        let x = choose|x: int| #[trigger] rt_named(s, x) && !is_dst(s, x);
        assert(rt_named(s2, x) && !is_dst(s2, x));
    }
    if live_root(s2) {
        let x = choose|x: int| #[trigger] rt_named(s2, x) && !is_dst(s2, x);
        assert(rt_named(s, x) && !is_dst(s, x));
    }
    if live_copy(s) {
        let c = choose|c: int| #[trigger] can_commit(s, cp(s, c));
        assert(can_commit(s2, cp(s2, c)));
    }
    if live_copy(s2) {
        let c = choose|c: int| #[trigger] can_commit(s2, cp(s2, c));
        assert(can_commit(s, cp(s, c)));
    }
}

/// A pass's guarantees move to a state with the same epoch, fewer named roots, no fewer landed roots, only new versions for what changed and
/// nothing more live.
proof fn lemma_col_inv_transfer(s: HS, s2: HS, c: HCol)
    requires
        s2.ep == s.ep,
        s.vc <= s2.vc,
        forall|x: int| rt_named(s2, x) ==> rt_named(s, x),
        forall|x: int| s2.roots.dom().contains(x) ==> (s.roots.dom().contains(x) && s2.roots[x] == s.roots[x]) || s2.roots[x].ver > s.vc,
        forall|x: int| is_snap(x) && landed_dst(s, x) ==> landed_dst(s2, x),
        live(s2) ==> live(s),
        col_inv(s, c),
    ensures
        col_inv(s2, c),
{
    if c.gp == Gp::Scan && c.ep_set && c.e0 == s2.ep && c.complete && !c.found_s && !c.found_m {
        assert forall|r: int| #[trigger] rt_named(s2, r) && is_snap(r) && c.listed_s implies unread(c, r) || landed_dst(s2, r) by {
            assert(rt_named(s, r) && is_snap(r) && c.listed_s);
        }
    }
    assert forall|r: int| #[trigger] c.rd.dom().contains(r) && s2.roots.dom().contains(r) && c.rd[r] == s2.roots[r].ver && s2.roots[r].names
        implies if is_snap(r) { c.found_s } else { c.found_m } by {
        assert(c.rd[r] <= s.vc);
    }
}

/// A write to one key (a drop, a delete, a publish) that no cut holds and no uncommitted child is: the copies' own guarantees stay.
proof fn lemma_cp_inv_one_key(s: HS, s2: HS, r: int)
    requires
        s2.cps == s.cps,
        s.vc <= s2.vc,
        forall|x: int| x != r ==> (s2.roots.dom().contains(x) == s.roots.dom().contains(x)),
        forall|x: int| x != r && s2.roots.dom().contains(x) ==> s2.roots[x] == s.roots[x],
        s2.roots.dom().contains(r) ==> s2.roots[r].ver > s.vc,
        !is_dst(s, r),
        !locked(s, r),
        forall|c: int| #[trigger] cp_inv(s, cp(s, c)),
    ensures
        forall|c: int| #[trigger] cp_inv(s2, cp(s2, c)),
{
    lemma_same_cps(s, s2);
    assert forall|c: int| #[trigger] cp_inv(s2, cp(s2, c)) by {
        assert(cp_inv(s, cp(s, c)));
        let k = cp(s, c);
        match k {
            Cp::Read { src, rv, cut } => {
                assert(rv <= s.vc);
                assert(locked_cp(k, src) || !cut) by { if cut { assert(locked_cp(cp(s, c), src)); } }
                if cut { assert(src != r) by { if src == r { assert(locked(s, r)); } } }
            },
            Cp::Landed { src, rv, dst, cut } => {
                assert(rv <= s.vc);
                assert(dst_of(cp(s, c), dst));
                assert(dst != r) by { if dst == r { assert(is_dst(s, r)); } }
                if cut { assert(src != r) by { if src == r { assert(locked_cp(cp(s, c), r)); assert(locked(s, r)); } } }
            },
            Cp::Bumped { src, rv, dst, cut } => {
                assert(rv <= s.vc);
                assert(dst_of(cp(s, c), dst));
                assert(dst != r) by { if dst == r { assert(is_dst(s, r)); } }
            },
            _ => {},
        }
    }
}

proof fn ev_drop(s: HS, r: int)
    requires
        inv(s),
    ensures
        inv(step(s, HEv::Drop { r })),
{
    let s2 = step(s, HEv::Drop { r });
    if rt_named(s, r) && !is_dst(s, r) && !locked(s, r) {
        lemma_cp_inv_one_key(s, s2, r);
        lemma_same_cps(s, s2);
        assert(live(s2) ==> live(s)) by {
            if live_root(s2) {
                let x = choose|x: int| #[trigger] rt_named(s2, x) && !is_dst(s2, x);
                assert(rt_named(s, x) && !is_dst(s, x));
            }
            if live_copy(s2) {
                let c = choose|c: int| #[trigger] can_commit(s2, cp(s2, c));
                assert(cp_inv(s, cp(s, c)));
                assert(can_commit(s, cp(s, c)));
            }
        }
        assert forall|w: int| #[trigger] col_inv(s2, col(s2, w)) by {
            assert(col_inv(s, col(s, w)));
            lemma_col_inv_transfer(s, s2, col(s, w));
        }
        assert forall|x: int| s2.roots.dom().contains(x) implies s2.roots[x].ver <= s2.vc by {}
    }
}

proof fn ev_del(s: HS, r: int)
    requires
        inv(s),
    ensures
        inv(step(s, HEv::Del { r })),
{
    let s2 = step(s, HEv::Del { r });
    if s.roots.dom().contains(r) && !is_dst(s, r) && !locked(s, r) {
        lemma_cp_inv_one_key(s, s2, r);
        lemma_same_cps(s, s2);
        assert(live(s2) ==> live(s)) by {
            if live_root(s2) {
                let x = choose|x: int| #[trigger] rt_named(s2, x) && !is_dst(s2, x);
                assert(rt_named(s, x) && !is_dst(s, x));
            }
            if live_copy(s2) {
                let c = choose|c: int| #[trigger] can_commit(s2, cp(s2, c));
                assert(cp_inv(s, cp(s, c)));
                assert(can_commit(s, cp(s, c)));
            }
        }
        assert forall|w: int| #[trigger] col_inv(s2, col(s2, w)) by {
            assert(col_inv(s, col(s, w)));
            lemma_col_inv_transfer(s, s2, col(s, w));
        }
    }
}

proof fn lemma_new_col_inv(s: HS)
    ensures
        col_inv(s, new_col()),
{
}

proof fn ev_pub(s: HS, r: int)
    requires
        inv(s),
    ensures
        inv(step(s, HEv::Pub { r })),
{
    let s2 = step(s, HEv::Pub { r });
    if s.exists && !any_on(s) && !is_dst(s, r) && !locked(s, r) {
        lemma_cp_inv_one_key(s, s2, r);
        lemma_same_cps(s, s2);
        assert forall|w: int| #[trigger] col_inv(s2, col(s2, w)) by {
            let c = col(s, w);
            assert(col(s2, w) == c);
            if c.gp != Gp::Idle {
                assert(any_on(s));
            }
            assert(c.gp == Gp::Idle);
            assert(col_inv(s, c));
            assert(c == new_col());
            lemma_new_col_inv(s2);
        }
        assert forall|x: int| s2.roots.dom().contains(x) implies s2.roots[x].ver <= s2.vc by {}
    }
}

proof fn ev_cpread(s: HS, c: int, src: int, cut: bool)
    requires
        inv(s),
    ensures
        inv(step(s, HEv::CpRead { c, src, cut })),
{
    let s2 = step(s, HEv::CpRead { c, src, cut });
    if cp(s, c) == Cp::Idle && rt_named(s, src) && !is_dst(s, src) && (!cut || !is_snap(src)) {
        let k = Cp::Read { src, rv: s.roots[src].ver, cut };
        assert forall|c2: int| #[trigger] cp(s2, c2) == if c2 == c { k } else { cp(s, c2) } by {}
        assert forall|r: int| is_dst(s2, r) == is_dst(s, r) by {
            if is_dst(s, r) {
                let c3 = choose|c3: int| #[trigger] dst_of(cp(s, c3), r);
                assert(c3 != c);
                assert(dst_of(cp(s2, c3), r));
            }
            if is_dst(s2, r) {
                let c3 = choose|c3: int| #[trigger] dst_of(cp(s2, c3), r);
                assert(dst_of(cp(s, c3), r));
            }
        }
        assert forall|r: int| landed_dst(s2, r) == landed_dst(s, r) by {
            if landed_dst(s, r) {
                let c3 = choose|c3: int| #[trigger] landed_dst_of(cp(s, c3), r);
                assert(c3 != c);
                assert(landed_dst_of(cp(s2, c3), r));
            }
            if landed_dst(s2, r) {
                let c3 = choose|c3: int| #[trigger] landed_dst_of(cp(s2, c3), r);
                assert(landed_dst_of(cp(s, c3), r));
            }
        }
        assert(live(s2) ==> live(s)) by {
            if live_root(s2) {
                let x = choose|x: int| #[trigger] rt_named(s2, x) && !is_dst(s2, x);
                assert(rt_named(s, x) && !is_dst(s, x));
            }
            if live_copy(s2) {
                let c3 = choose|c3: int| #[trigger] can_commit(s2, cp(s2, c3));
                assert(c3 != c);
                assert(can_commit(s, cp(s, c3)));
            }
        }
        assert forall|c2: int| #[trigger] cp_inv(s2, cp(s2, c2)) by {
            assert(cp_inv(s, cp(s, c2)));
        }
        assert forall|w: int| #[trigger] col_inv(s2, col(s2, w)) by {
            let cl = col(s, w);
            assert(col(s2, w) == cl);
            assert(col_inv(s, cl));
            lemma_col_inv_transfer(s, s2, cl);
        }
        assert forall|c1: int, c2: int, r: int| #[trigger] dst_of(cp(s2, c1), r) && #[trigger] dst_of(cp(s2, c2), r) implies c1 == c2 by {
            assert(dst_of(cp(s, c1), r) && dst_of(cp(s, c2), r));
        }
    }
}

proof fn ev_cpland(s: HS, c: int, dst: int)
    requires
        inv(s),
    ensures
        inv(step(s, HEv::CpLand { c, dst })),
{
    let s2 = step(s, HEv::CpLand { c, dst });
    match cp(s, c) {
        Cp::Read { src, rv, cut } => {
            if dst != src && !is_dst(s, dst) && !locked(s, dst) && (!cut || unchanged(s, src, rv)) && (cut || !is_snap(dst)) {
                let k = Cp::Landed { src, rv, dst, cut };
                assert(cp_inv(s, cp(s, c)));
                assert forall|c2: int| #[trigger] cp(s2, c2) == if c2 == c { k } else { cp(s, c2) } by {}
                assert forall|x: int| s2.roots.dom().contains(x) && x != dst implies s2.roots[x] == s.roots[x] by {}
                assert forall|r: int| is_dst(s2, r) == (r == dst || is_dst(s, r)) by {
                    if is_dst(s, r) {
                        let c3 = choose|c3: int| #[trigger] dst_of(cp(s, c3), r);
                        assert(c3 != c);
                        assert(dst_of(cp(s2, c3), r));
                    }
                    if r == dst {
                        assert(dst_of(cp(s2, c), r));
                    }
                    if is_dst(s2, r) {
                        let c3 = choose|c3: int| #[trigger] dst_of(cp(s2, c3), r);
                        if c3 != c {
                            assert(dst_of(cp(s, c3), r));
                        }
                    }
                }
                assert forall|r: int| landed_dst(s2, r) == (r == dst || landed_dst(s, r)) by {
                    if landed_dst(s, r) {
                        let c3 = choose|c3: int| #[trigger] landed_dst_of(cp(s, c3), r);
                        assert(c3 != c);
                        assert(landed_dst_of(cp(s2, c3), r));
                    }
                    if r == dst {
                        assert(landed_dst_of(cp(s2, c), r));
                    }
                    if landed_dst(s2, r) {
                        let c3 = choose|c3: int| #[trigger] landed_dst_of(cp(s2, c3), r);
                        if c3 != c {
                            assert(landed_dst_of(cp(s, c3), r));
                        }
                    }
                }
                assert forall|r: int| locked(s2, r) == locked(s, r) by {
                    if locked(s, r) {
                        let c3 = choose|c3: int| #[trigger] locked_cp(cp(s, c3), r);
                        assert(locked_cp(cp(s2, c3), r));
                    }
                    if locked(s2, r) {
                        let c3 = choose|c3: int| #[trigger] locked_cp(cp(s2, c3), r);
                        assert(locked_cp(cp(s, c3), r));
                    }
                }
                // Nothing newly live: a copy that can commit has a source that names the pack.
                assert(live(s2) ==> live(s)) by {
                    if live_root(s2) {
                        let x = choose|x: int| #[trigger] rt_named(s2, x) && !is_dst(s2, x);
                        assert(x != dst);
                        assert(rt_named(s, x) && !is_dst(s, x));
                    }
                    if live_copy(s2) {
                        let c3 = choose|c3: int| #[trigger] can_commit(s2, cp(s2, c3));
                        if c3 == c {
                            assert(unchanged(s, src, rv));
                            assert(rt_named(s, src) && !is_dst(s, src));
                        } else {
                            assert(cp_inv(s, cp(s, c3)));
                            assert(can_commit(s, cp(s, c3)));
                        }
                    }
                }
                assert forall|c2: int| #[trigger] cp_inv(s2, cp(s2, c2)) by {
                    assert(cp_inv(s, cp(s, c2)));
                    if c2 != c {
                        match cp(s, c2) {
                            Cp::Read { src: s3, rv: r3, cut: cut3 } => {
                                if cut3 { assert(s3 != dst) by { if s3 == dst { assert(locked_cp(cp(s, c2), dst)); assert(locked(s, dst)); } } }
                            },
                            Cp::Landed { src: s3, rv: r3, dst: d3, cut: cut3 } => {
                                assert(dst_of(cp(s, c2), d3));
                                assert(d3 != dst) by { if d3 == dst { assert(is_dst(s, dst)); } }
                                if cut3 { assert(s3 != dst) by { if s3 == dst { assert(locked_cp(cp(s, c2), dst)); assert(locked(s, dst)); } } }
                            },
                            Cp::Bumped { src: s3, rv: r3, dst: d3, cut: cut3 } => {
                                assert(dst_of(cp(s, c2), d3));
                                assert(d3 != dst) by { if d3 == dst { assert(is_dst(s, dst)); } }
                            },
                            _ => {},
                        }
                    } else {
                        assert(rv <= s.vc);
                    }
                }
                assert forall|c1: int, c2: int, r: int| #[trigger] dst_of(cp(s2, c1), r) && #[trigger] dst_of(cp(s2, c2), r) implies c1 == c2 by {
                    if r == dst {
                        if c1 != c { assert(dst_of(cp(s, c1), r)); assert(is_dst(s, dst)); }
                        if c2 != c { assert(dst_of(cp(s, c2), r)); assert(is_dst(s, dst)); }
                    } else {
                        if c1 != c && c2 != c { assert(dst_of(cp(s, c1), r) && dst_of(cp(s, c2), r)); }
                    }
                }
                assert forall|w: int| #[trigger] col_inv(s2, col(s2, w)) by {
                    let cl = col(s, w);
                    assert(col(s2, w) == cl);
                    assert(col_inv(s, cl));
                    if cl.gp == Gp::Scan && cl.ep_set && cl.e0 == s2.ep && cl.complete && !cl.found_s && !cl.found_m {
                        assert forall|r: int| #[trigger] rt_named(s2, r) && is_snap(r) && cl.listed_s implies unread(cl, r) || landed_dst(s2, r) by {
                            if r != dst {
                                assert(rt_named(s, r) && is_snap(r) && cl.listed_s);
                            }
                        }
                    }
                    assert forall|r: int| #[trigger] cl.rd.dom().contains(r) && s2.roots.dom().contains(r) && cl.rd[r] == s2.roots[r].ver && s2.roots[r].names
                        implies if is_snap(r) { cl.found_s } else { cl.found_m } by {
                        assert(cl.rd[r] <= s.vc);
                        if r == dst { assert(s2.roots[r].ver == s.vc + 1); } else { assert(s.roots.dom().contains(r)); }
                    }
                    if cl.gp == Gp::Pending {
                        assert(!live(s));
                    }
                }
                assert forall|x: int| s2.roots.dom().contains(x) implies s2.roots[x].ver <= s2.vc by {}
            }
        },
        _ => {},
    }
}

proof fn ev_cpbump(s: HS, c: int)
    requires
        inv(s),
    ensures
        inv(step(s, HEv::CpBump { c })),
{
    let s2 = step(s, HEv::CpBump { c });
    match cp(s, c) {
        Cp::Landed { src, rv, dst, cut } => if cut {
            let k = Cp::Bumped { src, rv, dst, cut };
            assert(cp_inv(s, cp(s, c)));
            assert forall|c2: int| #[trigger] cp(s2, c2) == if c2 == c { k } else { cp(s, c2) } by {}
            assert forall|r: int| is_dst(s2, r) == is_dst(s, r) by {
                if is_dst(s, r) {
                    let c3 = choose|c3: int| #[trigger] dst_of(cp(s, c3), r);
                    if c3 == c { assert(dst_of(cp(s2, c), r)); } else { assert(dst_of(cp(s2, c3), r)); }
                }
                if is_dst(s2, r) {
                    let c3 = choose|c3: int| #[trigger] dst_of(cp(s2, c3), r);
                    if c3 == c { assert(dst_of(cp(s, c), r)); } else { assert(dst_of(cp(s, c3), r)); }
                }
            }
            assert(live(s2) ==> live(s)) by {
                if live_root(s2) {
                    let x = choose|x: int| #[trigger] rt_named(s2, x) && !is_dst(s2, x);
                    assert(rt_named(s, x) && !is_dst(s, x));
                }
                if live_copy(s2) {
                    let c3 = choose|c3: int| #[trigger] can_commit(s2, cp(s2, c3));
                    if c3 == c { assert(can_commit(s, cp(s, c))); } else { assert(can_commit(s, cp(s, c3))); }
                }
            }
            assert(live(s) ==> live(s2)) by {
                if live_root(s) {
                    let x = choose|x: int| #[trigger] rt_named(s, x) && !is_dst(s, x);
                    assert(rt_named(s2, x) && !is_dst(s2, x));
                }
                if live_copy(s) {
                    let c3 = choose|c3: int| #[trigger] can_commit(s, cp(s, c3));
                    if c3 == c { assert(can_commit(s2, cp(s2, c))); } else { assert(can_commit(s2, cp(s2, c3))); }
                }
            }
            assert forall|c2: int| #[trigger] cp_inv(s2, cp(s2, c2)) by {
                assert(cp_inv(s, cp(s, c2)));
            }
            assert forall|c1: int, c2: int, r: int| #[trigger] dst_of(cp(s2, c1), r) && #[trigger] dst_of(cp(s2, c2), r) implies c1 == c2 by {
                assert(dst_of(cp(s, c1), r) && dst_of(cp(s, c2), r));
            }
            assert forall|w: int| #[trigger] col_inv(s2, col(s2, w)) by {
                let cl = col(s, w);
                assert(col(s2, w) == cl);
                assert(col_inv(s, cl));
                if cl.gp == Gp::Scan && cl.ep_set {
                    assert(cl.e0 <= s.ep);
                }
                assert forall|r: int| #[trigger] cl.rd.dom().contains(r) && s2.roots.dom().contains(r) && cl.rd[r] == s2.roots[r].ver && s2.roots[r].names
                    implies if is_snap(r) { cl.found_s } else { cl.found_m } by {}
                if cl.gp == Gp::Scan && cl.ep_set && cl.e0 == s2.ep && cl.complete && !cl.found_s && !cl.found_m {
                    assert forall|r: int| #[trigger] rt_named(s2, r) && is_snap(r) && cl.listed_s implies unread(cl, r) || landed_dst(s2, r) by {}
                }
            }
        } else {
        },
        _ => {},
    }
}

proof fn ev_cpfinish(s: HS, c: int)
    requires
        inv(s),
    ensures
        inv(step(s, HEv::CpFinish { c })),
{
    let s2 = step(s, HEv::CpFinish { c });
    if finishable(cp(s, c)) {
        {
            let src = k_src(cp(s, c));
            let rv = k_rv(cp(s, c));
            let dst = k_dst(cp(s, c));
            let cut = k_cut(cp(s, c));
            assert(cp_inv(s, cp(s, c)));
            assert(dst_of(cp(s, c), dst));
            assert forall|c2: int| #[trigger] cp(s2, c2) == if c2 == c { Cp::Idle } else { cp(s, c2) } by {}
            assert forall|r: int| is_dst(s2, r) ==> is_dst(s, r) by {
                if is_dst(s2, r) {
                    let c3 = choose|c3: int| #[trigger] dst_of(cp(s2, c3), r);
                    assert(dst_of(cp(s, c3), r));
                }
            }
            assert forall|r: int| is_snap(r) && landed_dst(s, r) ==> landed_dst(s2, r) by {
                if is_snap(r) && landed_dst(s, r) {
                    let c3 = choose|c3: int| #[trigger] landed_dst_of(cp(s, c3), r);
                    assert(dst_of(cp(s, c3), r));
                    if c3 == c { assert(r == dst); assert(!cut); assert(!is_snap(dst)); }
                    assert(c3 != c);
                    assert(landed_dst_of(cp(s2, c3), r));
                }
            }
            let verdict = if cut { ForkVerdict::Commit } else { fork_verdict_spec(s.roots.dom().contains(src), unchanged(s, src, rv)) };
            assert(cp(s, c) == Cp::Landed { src, rv, dst, cut } || cp(s, c) == Cp::Bumped { src, rv, dst, cut });
            if verdict == ForkVerdict::Commit {
                // A commit needs `can_commit`: a cut always commits, a fork only with its source unchanged (`fork_verdict_spec`).
                assert(can_commit(s, cp(s, c)));
                assert(live_copy(s));
            }
            assert(live(s2) ==> live(s)) by {
                if live_root(s2) {
                    let x = choose|x: int| #[trigger] rt_named(s2, x) && !is_dst(s2, x);
                    assert(rt_named(s, x));
                    if x != dst {
                        assert(!is_dst(s, x)) by {
                            if is_dst(s, x) {
                                let c3 = choose|c3: int| #[trigger] dst_of(cp(s, c3), x);
                                if c3 == c { assert(x == dst); } else { assert(dst_of(cp(s2, c3), x)); }
                            }
                        }
                    } else {
                        assert(verdict == ForkVerdict::Commit);
                    }
                }
                if live_copy(s2) {
                    let c3 = choose|c3: int| #[trigger] can_commit(s2, cp(s2, c3));
                    assert(c3 != c);
                    assert(cp_inv(s, cp(s, c3)));
                    assert(can_commit(s, cp(s, c3)));
                }
            }
            assert forall|c1: int, c2: int, r: int| #[trigger] dst_of(cp(s2, c1), r) && #[trigger] dst_of(cp(s2, c2), r) implies c1 == c2 by {
                assert(dst_of(cp(s, c1), r) && dst_of(cp(s, c2), r));
            }
            assert forall|x: int| s2.roots.dom().contains(x) implies s2.roots[x].ver <= s2.vc by {}
            assert forall|c2: int| #[trigger] cp_inv(s2, cp(s2, c2)) by {
                assert(cp_inv(s, cp(s, c2)));
                if c2 != c {
                    match cp(s, c2) {
                        Cp::Read { src: s3, rv: r3, cut: cut3 } => {
                            if cut3 { assert(unchanged(s, s3, r3)); assert(is_dst(s, dst)); assert(s3 != dst); }
                        },
                        Cp::Landed { src: s3, rv: r3, dst: d3, cut: cut3 } => {
                            assert(dst_of(cp(s, c2), d3));
                            assert(d3 != dst) by { if d3 == dst { assert(c2 == c); } }
                            if cut3 { assert(unchanged(s, s3, r3)); assert(is_dst(s, dst)); assert(s3 != dst); }
                        },
                        Cp::Bumped { src: s3, rv: r3, dst: d3, cut: cut3 } => {
                            assert(dst_of(cp(s, c2), d3));
                            assert(d3 != dst) by { if d3 == dst { assert(c2 == c); } }
                        },
                        _ => {},
                    }
                }
            }
            assert forall|w: int| #[trigger] col_inv(s2, col(s2, w)) by {
                let cl = col(s, w);
                assert(col(s2, w) == cl);
                assert(col_inv(s, cl));
                assert forall|x: int| rt_named(s2, x) implies rt_named(s, x) by {}
                lemma_col_inv_transfer(s, s2, cl);
            }
        }
    }
}


/// An event that changes only the passes (and the store's existence of the pack): the roots, the copies and the epoch stand.
proof fn lemma_cols_only(s: HS, s2: HS)
    requires
        inv(s),
        s2.roots == s.roots,
        s2.cps == s.cps,
        s2.vc == s.vc,
        s2.ep == s.ep,
    ensures
        live(s2) == live(s),
        s2.vc >= 0,
        s2.ep >= 0,
        forall|r: int| #[trigger] s2.roots.dom().contains(r) ==> s2.roots[r].ver <= s2.vc,
        forall|c: int| #[trigger] cp_inv(s2, cp(s2, c)),
        forall|c1: int, c2: int, r: int| #[trigger] dst_of(cp(s2, c1), r) && #[trigger] dst_of(cp(s2, c2), r) ==> c1 == c2,
        forall|cl: HCol| col_inv(s, cl) ==> col_inv(s2, cl),
{
    lemma_live_same(s, s2);
    lemma_same_cps(s, s2);
    assert forall|c: int| #[trigger] cp_inv(s2, cp(s2, c)) by {
        assert(cp_inv(s, cp(s, c)));
    }
    assert forall|cl: HCol| col_inv(s, cl) implies col_inv(s2, cl) by {
        assert forall|x: int| rt_named(s2, x) implies rt_named(s, x) by {}
        assert forall|x: int| landed_dst(s, x) implies landed_dst(s2, x) by {}
        lemma_col_inv_transfer(s, s2, cl);
    }
    assert forall|c1: int, c2: int, r: int| #[trigger] dst_of(cp(s2, c1), r) && #[trigger] dst_of(cp(s2, c2), r) implies c1 == c2 by {
        assert(dst_of(cp(s, c1), r) && dst_of(cp(s, c2), r));
    }
}

proof fn ev_hstart(s: HS, w: int)
    requires
        inv(s),
    ensures
        inv(step(s, HEv::HStart { w })),
{
    let s2 = step(s, HEv::HStart { w });
    if col(s, w).gp == Gp::Idle && s.exists {
        lemma_cols_only(s, s2);
        assert forall|x: int| #[trigger] col_inv(s2, col(s2, x)) by {
            if x == w {
                assert(col(s2, x) == s2.cols[w]);
            } else {
                assert(col(s2, x) == col(s, x));
                assert(col_inv(s, col(s, x)));
            }
        }
    }
}

proof fn ev_hep(s: HS, w: int)
    requires
        inv(s),
    ensures
        inv(step(s, HEv::HEp { w })),
{
    assert(col_inv(s, col(s, w)));
}

proof fn ev_hlist(s: HS, w: int)
    requires
        inv(s),
    ensures
        inv(step(s, HEv::HList { w })),
{
    let s2 = step(s, HEv::HList { w });
    let c = col(s, w);
    if c.gp == Gp::Scan && c.cur == None::<Root> && !c.vm && (c.ep_set || cfg!(feature = "mut_hop_epoch_late")) {
        match scan_after_spec(Kind::Pack, c.prev) {
            Some(root) => {
                let c2 = HCol {
                    cur: Some(root),
                    pend: s.roots.dom().filter(|r: int| is_snap(r) == (root == Root::Snapshots)),
                    listed_s: c.listed_s || root == Root::Snapshots,
                    listed_m: c.listed_m || root == Root::Manifests,
                    ..c
                };
                assert(s2 == with_col(s, w, c2));
                lemma_cols_only(s, s2);
                assert(col_inv(s, c));
                assert forall|x: int| #[trigger] col_inv(s2, col(s2, x)) by {
                    if x == w {
                        assert(col(s2, x) == c2);
                        assert forall|r: int| #[trigger] c2.pend.contains(r) implies c2.cur == Some(class_of(is_snap(r))) by {
                            assert(s.roots.dom().contains(r) && is_snap(r) == (root == Root::Snapshots));
                        }
                        if c2.gp == Gp::Scan && c2.ep_set && c2.e0 == s.ep && c2.complete && !c2.found_s && !c2.found_m {
                            assert forall|r: int| #[trigger] rt_named(s, r) && is_snap(r) && c2.listed_s implies unread(c2, r) || landed_dst(s, r) by {
                                if is_snap(r) == (root == Root::Snapshots) {
                                    assert(s.roots.dom().contains(r));
                                    assert(c2.pend.contains(r));
                                } else {
                                    assert(c.listed_s);
                                }
                            }
                        }
                    } else {
                        assert(col(s2, x) == col(s, x));
                        assert(col_inv(s, col(s, x)));
                    }
                }
            },
            None => {},
        }
    }
}

proof fn ev_hread(s: HS, w: int, r: int, readable: bool)
    requires
        inv(s),
    ensures
        inv(step(s, HEv::HRead { w, r, readable })),
{
    let s2 = step(s, HEv::HRead { w, r, readable });
    let c = col(s, w);
    if c.gp == Gp::Scan && c.cur != None::<Root> && c.pend.contains(r) {
        let named = readable && rt_named(s, r);
        let c2 = HCol {
            pend: c.pend.remove(r),
            rd: if readable && s.roots.dom().contains(r) { c.rd.insert(r, s.roots[r].ver) } else { c.rd },
            complete: c.complete && readable,
            found_s: c.found_s || (named && c.cur == Some(Root::Snapshots)),
            found_m: c.found_m || (named && c.cur == Some(Root::Manifests)),
            ..c
        };
        assert(s2 == with_col(s, w, c2));
        lemma_cols_only(s, s2);
        assert(col_inv(s, c));
        assert forall|x: int| #[trigger] col_inv(s2, col(s2, x)) by {
            if x == w {
                assert(col(s2, x) == c2);
                assert forall|y: int| #[trigger] c2.pend.contains(y) implies c2.cur == Some(class_of(is_snap(y))) by {
                    assert(c.pend.contains(y));
                }
                if c2.gp == Gp::Scan && c2.ep_set && c2.e0 == s.ep && c2.complete && !c2.found_s && !c2.found_m {
                    assert forall|y: int| #[trigger] rt_named(s, y) && is_snap(y) && c2.listed_s implies unread(c2, y) || landed_dst(s, y) by {
                        assert(c.listed_s);
                        if unread(c, y) && y == r {
                            assert(c.cur == Some(class_of(is_snap(r))));
                            assert(readable && rt_named(s, r));
                        }
                    }
                }
            } else {
                assert(col(s2, x) == col(s, x));
                assert(col_inv(s, col(s, x)));
            }
        }
    }
}

proof fn ev_hend(s: HS, w: int)
    requires
        inv(s),
    ensures
        inv(step(s, HEv::HEnd { w })),
{
    let s2 = step(s, HEv::HEnd { w });
    let c = col(s, w);
    if c.gp == Gp::Scan && c.cur != None::<Root> && c.pend == Set::<int>::empty() {
        let c2 = HCol { prev: c.cur, cur: None, ..c };
        assert(s2 == with_col(s, w, c2));
        lemma_cols_only(s, s2);
        assert(col_inv(s, c));
        assert forall|x: int| #[trigger] col_inv(s2, col(s2, x)) by {
            if x == w {
                assert(col(s2, x) == c2);
                assert forall|y: int| #[trigger] c2.pend.contains(y) implies c2.cur == Some(class_of(is_snap(y))) by {
                    assert(!c.pend.contains(y));
                }
                if c2.gp == Gp::Scan && c2.ep_set && c2.e0 == s.ep && c2.complete && !c2.found_s && !c2.found_m {
                    assert forall|y: int| #[trigger] rt_named(s, y) && is_snap(y) && c2.listed_s implies unread(c2, y) || landed_dst(s, y) by {
                        assert(c.listed_s);
                        assert(!c.pend.contains(y));
                    }
                }
            } else {
                assert(col(s2, x) == col(s, x));
                assert(col_inv(s, col(s, x)));
            }
        }
    }
}

/// The verified pass leaves nothing live: every manifest the re-LIST showed was read at the version it still has (so, naming the pack, it
/// would have been found), the snapshots are all read or are a cut's landed root (whose source then names the pack, and was found).
proof fn lemma_a_verified_clean_scan_leaves_nothing_live(s: HS, c: HCol)
    requires
        inv(s),
        col_inv(s, c),
        c.gp == Gp::Scan,
        c.cur == None::<Root>,
        c.listed_s,
        c.listed_m,
        c.ep_set,
        c.e0 == s.ep,
        c.complete,
        !c.found_s,
        !c.found_m,
        relist_clean(s, c),
    ensures
        !live(s),
{
    assert forall|x: int| rt_named(s, x) && is_snap(x) implies landed_dst(s, x) by {
        assert(c.listed_s);
        assert(!unread(c, x));
    }
    assert forall|x: int| !(rt_named(s, x) && !is_snap(x)) by {
        if rt_named(s, x) && !is_snap(x) {
            assert(!reread_set(s, c).contains(x));
            assert(s.roots.dom().contains(x));
            assert(c.rd.dom().contains(x) && c.rd[x] == s.roots[x].ver);
            assert(c.found_m);
        }
    }
    if live_root(s) {
        let x = choose|x: int| #[trigger] rt_named(s, x) && !is_dst(s, x);
        assert(is_snap(x));
        assert(landed_dst(s, x));
        let c3 = choose|c3: int| #[trigger] landed_dst_of(cp(s, c3), x);
        assert(dst_of(cp(s, c3), x));
        assert(is_dst(s, x));
    }
    if live_copy(s) {
        let c3 = choose|c3: int| #[trigger] can_commit(s, cp(s, c3));
        assert(cp_inv(s, cp(s, c3)));
        match cp(s, c3) {
            Cp::Landed { src, rv, dst, cut } => {
                assert(unchanged(s, src, rv));
                assert(rt_named(s, src) && !is_dst(s, src));
                assert(is_snap(src));
                assert(landed_dst(s, src));
                let c4 = choose|c4: int| #[trigger] landed_dst_of(cp(s, c4), src);
                assert(dst_of(cp(s, c4), src));
                assert(is_dst(s, src));
            },
            Cp::Bumped { src, rv, dst, cut } => {
                assert(rt_named(s, dst));
                assert(dst_of(cp(s, c3), dst));
                assert(is_snap(dst));
                assert(landed_dst(s, dst));
                let c4 = choose|c4: int| #[trigger] landed_dst_of(cp(s, c4), dst);
                assert(dst_of(cp(s, c4), dst));
                assert(c4 == c3);
            },
            _ => {},
        }
    }
}

proof fn ev_hfinal(s: HS, w: int)
    requires
        inv(s),
    ensures
        inv(step(s, HEv::HFinal { w })),
{
    let s2 = step(s, HEv::HFinal { w });
    let c = col(s, w);
    if c.gp == Gp::Scan && c.cur == None::<Root> && c.listed_s && c.listed_m && c.vm {
        assert(col_inv(s, c));
        let ok = c.complete && c.ep_set && epoch_stable_spec(c.e0, s.ep);
        match delete_decision_spec(true, false, c.found_m, c.found_s, ok) {
            FinalAction::Delete => {
                let c2 = HCol { gp: Gp::Pending, ..c };
                assert(s2 == with_col(s, w, c2));
                assert(ok && !c.found_m && !c.found_s);
                assert(!live(s));
                lemma_cols_only(s, s2);
                assert forall|x: int| #[trigger] col_inv(s2, col(s2, x)) by {
                    if x == w {
                        assert(col(s2, x) == c2);
                    } else {
                        assert(col(s2, x) == col(s, x));
                        assert(col_inv(s, col(s, x)));
                    }
                }
            },
            FinalAction::Release => {
                assert(s2 == with_col(s, w, new_col()));
                lemma_cols_only(s, s2);
                assert forall|x: int| #[trigger] col_inv(s2, col(s2, x)) by {
                    if x == w {
                        assert(col(s2, x) == new_col());
                    } else {
                        assert(col(s2, x) == col(s, x));
                        assert(col_inv(s, col(s, x)));
                    }
                }
            },
        }
    }
}

proof fn ev_hdelete(s: HS, w: int)
    requires
        inv(s),
    ensures
        inv(step(s, HEv::HDelete { w })),
{
    let s2 = step(s, HEv::HDelete { w });
    if col(s, w).gp == Gp::Pending {
        assert(col_inv(s, col(s, w)));
        lemma_cols_only(s, s2);
        assert(!live(s));
        assert forall|x: int| #[trigger] col_inv(s2, col(s2, x)) by {
            if x == w {
                assert(col(s2, x) == new_col());
            } else {
                assert(col(s2, x) == col(s, x));
                assert(col_inv(s, col(s, x)));
            }
        }
    }
}

proof fn ev_hcrash(s: HS, w: int)
    requires
        inv(s),
    ensures
        inv(step(s, HEv::HCrash { w })),
{
    let s2 = step(s, HEv::HCrash { w });
    lemma_cols_only(s, s2);
    assert forall|x: int| #[trigger] col_inv(s2, col(s2, x)) by {
        if x == w {
            assert(col(s2, x) == new_col());
        } else {
            assert(col(s2, x) == col(s, x));
            assert(col_inv(s, col(s, x)));
        }
    }
}

proof fn ev_hrelist(s: HS, w: int)
    requires
        inv(s),
    ensures
        inv(step(s, HEv::HRelist { w })),
{
    let s2 = step(s, HEv::HRelist { w });
    let c = col(s, w);
    if c.gp == Gp::Scan && c.cur == None::<Root> && c.listed_s && c.listed_m && !c.vm {
        assert(col_inv(s, c));
        let step_kind = relist_next_spec(relist_clean(s, c), c.rounds);
        let c2 = relist_col(s, c);
        assert(s2 == with_col(s, w, c2));
        lemma_cols_only(s, s2);
        assert forall|x: int| #[trigger] col_inv(s2, col(s2, x)) by {
            if x == w {
                assert(col(s2, x) == c2);
                match step_kind {
                    RelistStep::Done => {
                        if c2.vm && c2.gp == Gp::Scan && c2.ep_set && c2.e0 == s.ep && c2.complete && !c2.found_s && !c2.found_m {
                            assert(relist_clean(s, c));
                            lemma_a_verified_clean_scan_leaves_nothing_live(s, c);
                        }
                    },
                    RelistStep::Reread => {
                        assert forall|r: int| #[trigger] c2.pend.contains(r) implies c2.cur == Some(class_of(is_snap(r))) by {
                            assert(s.roots.dom().contains(r) && !is_snap(r));
                        }
                        if c2.gp == Gp::Scan && c2.ep_set && c2.e0 == s.ep && c2.complete && !c2.found_s && !c2.found_m {
                            assert forall|r: int| #[trigger] rt_named(s, r) && is_snap(r) && c2.listed_s implies unread(c2, r) || landed_dst(s, r) by {
                                assert(!unread(c, r));
                            }
                        }
                    },
                    RelistStep::GiveUp => {},
                }
            } else {
                assert(col(s2, x) == col(s, x));
                assert(col_inv(s, col(s, x)));
            }
        }
    }
}

pub proof fn lemma_every_event_keeps_the_invariant(s: HS, e: HEv)
    requires
        inv(s),
    ensures
        inv(step(s, e)),
{
    match e {
        HEv::Pub { r } => ev_pub(s, r),
        HEv::Drop { r } => ev_drop(s, r),
        HEv::Del { r } => ev_del(s, r),
        HEv::CpRead { c, src, cut } => ev_cpread(s, c, src, cut),
        HEv::CpLand { c, dst } => ev_cpland(s, c, dst),
        HEv::CpBump { c } => ev_cpbump(s, c),
        HEv::CpFinish { c } => ev_cpfinish(s, c),
        HEv::HStart { w } => ev_hstart(s, w),
        HEv::HEp { w } => ev_hep(s, w),
        HEv::HList { w } => ev_hlist(s, w),
        HEv::HRead { w, r, readable } => ev_hread(s, w, r, readable),
        HEv::HEnd { w } => ev_hend(s, w),
        HEv::HRelist { w } => ev_hrelist(s, w),
        HEv::HFinal { w } => ev_hfinal(s, w),
        HEv::HDelete { w } => ev_hdelete(s, w),
        HEv::HCrash { w } => ev_hcrash(s, w),
    }
}

pub proof fn lemma_the_initial_state_is_in_the_invariant()
    ensures
        inv(init_state()),
{
    let s = init_state();
    assert(!live(s)) by {
        if live_root(s) {
            let x = choose|x: int| #[trigger] rt_named(s, x) && !is_dst(s, x);
        }
        if live_copy(s) {
            let c = choose|c: int| #[trigger] can_commit(s, cp(s, c));
        }
    }
    assert forall|c: int| #[trigger] cp_inv(s, cp(s, c)) by {}
    assert forall|w: int| #[trigger] col_inv(s, col(s, w)) by {}
}

/// Theorem H: along every sequence of events, of any number of passes and copies in flight, no committed root and no copy that can still
/// commit names a pack that is not in the store.
pub proof fn thm_h_no_live_pack_is_deleted(s: HS, t: Seq<HEv>)
    requires
        inv(s),
    ensures
        no_live_pack_missing(run(s, t)),
    decreases t.len(),
{
    if t.len() > 0 {
        lemma_every_event_keeps_the_invariant(s, t[0]);
        thm_h_no_live_pack_is_deleted(step(s, t[0]), t.subrange(1, t.len() as int));
    }
}

pub proof fn thm_h_from_the_empty_store(t: Seq<HEv>)
    ensures
        no_live_pack_missing(run(init_state(), t)),
{
    lemma_the_initial_state_is_in_the_invariant();
    thm_h_no_live_pack_is_deleted(init_state(), t);
}

// ---------------------------------------------------------------------------------------------------------------------------------
// A root the epoch never covered. A cut lands its snapshot and then moves the epoch; if the bump fails, or the process dies between the
// two, the snapshot is a root a pass that LISTed the snapshots before it landed has not seen, and the head may drop the pack it names.
// ---------------------------------------------------------------------------------------------------------------------------------

/// Whether the store owes the epoch a bump for a root it landed: a cut whose bump failed (whatever happened to its take-back: a delete
/// that is not confirmed leaves the root there), or a store opened on a head that already exists (the process that held it may have died
/// between a landing and its bump). `mut_hop_cut_failure_forgotten`: a failed bump owes nothing once the take-back was tried.
/// `mut_hop_open_trusted`: an existing head is trusted to have bumped.
pub open spec fn unfenced_after_cut_spec(bump_ok: bool) -> bool {
    !bump_ok && !cfg!(feature = "mut_hop_cut_failure_forgotten")
}

pub fn unfenced_after_cut(bump_ok: bool) -> (r: bool)
    ensures
        r == unfenced_after_cut_spec(bump_ok),
{
    !bump_ok && !cfg!(feature = "mut_hop_cut_failure_forgotten")
}

pub open spec fn unfenced_on_open_spec(existing_head: bool) -> bool {
    existing_head && !cfg!(feature = "mut_hop_open_trusted")
}

pub fn unfenced_on_open(existing_head: bool) -> (r: bool)
    ensures
        r == unfenced_on_open_spec(existing_head),
{
    existing_head && !cfg!(feature = "mut_hop_open_trusted")
}

/// A failed bump owes the epoch, a new head owes nothing, an existing head owes it (no `requires` on the mutants: red under
/// `mut_hop_cut_failure_forgotten` and `mut_hop_open_trusted`).
pub proof fn lemma_a_root_the_epoch_never_covered_is_owed()
    ensures
        unfenced_after_cut_spec(false),
        !unfenced_after_cut_spec(true),
        unfenced_on_open_spec(true),
        !unfenced_on_open_spec(false),
{
}

#[derive(PartialEq, Eq, Debug, Clone, Copy)]
pub enum Fence {
    /// Nothing is owed: publish.
    Publish,
    /// A root is owed a bump: move the epoch, then ask again with its result.
    BumpFirst,
    /// The bump failed: the head publishes nothing (it could drop a pack the unfenced root names).
    Refuse,
}

/// What a head does before it publishes a manifest: `owed` is [`unfenced_after_cut`] or [`unfenced_on_open`] and not yet cleared; `bump`
/// is the result of the bump this publish already tried. `mut_hop_unfenced_published`: a head publishes whatever it owes.
pub open spec fn publish_fence_spec(owed: bool, bump: Option<bool>) -> Fence {
    if !owed || cfg!(feature = "mut_hop_unfenced_published") {
        Fence::Publish
    } else {
        match bump {
            None => Fence::BumpFirst,
            Some(true) => Fence::Publish,
            Some(false) => Fence::Refuse,
        }
    }
}

pub fn publish_fence(owed: bool, bump: Option<bool>) -> (r: Fence)
    ensures
        r == publish_fence_spec(owed, bump),
{
    if !owed || cfg!(feature = "mut_hop_unfenced_published") {
        Fence::Publish
    } else {
        match bump {
            None => Fence::BumpFirst,
            Some(true) => Fence::Publish,
            Some(false) => Fence::Refuse,
        }
    }
}

/// Whether a head still owes the epoch a bump after a publish attempt that tried `bump`: only a bump the store took clears it.
pub open spec fn owed_after_spec(owed: bool, bump: Option<bool>) -> bool {
    if bump == Some(true) { false } else { owed }
}

/// The quantity that falls: 1 while a bump is owed, 0 once it is not.
pub open spec fn owed_rank(owed: bool) -> nat {
    if owed { 1nat } else { 0nat }
}

/// Liveness partner of the refusal above, a ranking under the fairness axiom FA-bump: the epoch PUT of a head that owes one is retried at
/// every publish, and a store that is retried without end eventually takes it (`copy.epoch` is one small object in the pool's own store; a
/// store that never answers a PUT also stops every manifest publish, which is the storage layer's own fairness axiom, not this one's). So a
/// refusal (`Some(false)`) is not permanent: the first attempt that lands (`Some(true)`) publishes and lowers the rank of owed bumps from 1 to 0.
/// A mutant that publishes whatever is owed (`mut_hop_unfenced_published`) fails the refusal clause, which is why the lemma has no
/// `requires` on the feature.
pub proof fn lemma_an_owed_bump_that_lands_lets_the_head_publish()
    ensures
        publish_fence_spec(true, Some(true)) == Fence::Publish,
        publish_fence_spec(true, None) == Fence::BumpFirst,
        publish_fence_spec(true, Some(false)) == Fence::Refuse,
        owed_rank(owed_after_spec(true, Some(true))) < owed_rank(true),
        owed_after_spec(true, Some(false)) == true,
{
}

// ---------------------------------------------------------------------------------------------------------------------------------
// A cut the epoch never covered is invisible. Whatever became of its take-back (a delete the store did not confirm leaves the object there),
// the snapshot is not listed and not forked while it is owed, so no head, fork or restore starts from a root a collector was not told of.
// ---------------------------------------------------------------------------------------------------------------------------------

/// Whether a snapshot may be listed, read for a fork or restored from: not while its take-back delete is owed.
/// `mut_hop_refused_listed`: a refused snapshot is listed and forkable like any other.
pub open spec fn snapshot_visible_spec(take_back_owed: bool) -> bool {
    !take_back_owed || cfg!(feature = "mut_hop_refused_listed")
}

pub fn snapshot_visible(take_back_owed: bool) -> (r: bool)
    ensures
        r == snapshot_visible_spec(take_back_owed),
{
    !take_back_owed || cfg!(feature = "mut_hop_refused_listed")
}

/// A refused snapshot is invisible, and an ordinary one is not hidden.
pub proof fn lemma_a_refused_snapshot_is_invisible()
    ensures
        !snapshot_visible_spec(true),
        snapshot_visible_spec(false),
{
}


} // verus!
