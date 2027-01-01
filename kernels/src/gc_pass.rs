//! The collector's pass as a state machine (storage layout v5.1, s5 and s9, K9): `Gc::step(obs) -> next`. Production's loop performs the one request
//! `next` names and feeds the reply back; it holds no set, chooses no order and decides nothing. The Stateright collector calls the same `step`.
//!
//! One pass, in phases (each a [`Ph`] variant; `step` refuses an observation that does not belong to the current one):
//!
//! ```text
//! pair check -> (process start: list and delete the own records of earlier boots) -> PUT the pass record (create-only)
//!   -> 0 list p/ and m/ (the candidates) -> 1 list h/, GET every head -> 2 list s/ (snapshots, tombs, inc tombs), GET every snapshot
//!   -> 3 list manifests/, GET every object -> 4 GET the own record, list gc.pass/ (the open records) -> decide -> delete -> delete the own record
//! ```
//!
//! * A listing is complete or the pass has no verdict ([`Reason::ListErr`]): a page error, or a page that does not answer the request made.
//! * A GET names a key listed earlier in the same phase (list before get). Heads are all read before the `s/` LIST is issued (CE-D3).
//! * The pass begins only when its own record is in the store (PUT applied, or an ambiguous PUT whose GET shows it).
//! * Every data delete follows a GET of the own record in phase 4 that found it ([`Ph::Gc`] is entered from [`Ph::ListRec`] only).
//! * A pack or spill is deleted only if `pack_window::dead_exec` says so over the names THIS pass decoded and the heads THIS pass read.
//! * A snapshot object is removed (object first, then its tomb) only when it is persistent (its tomb or its incarnation's tomb is in THIS pass's
//!   `s/` listing) and the set of open records recorded when it was first seen persistent has no member in this pass's phase-4 listing (s9.4).
//! * No snapshot deletion barrier is trusted for reclamation until its age at the start of the inventory exceeds the cut write window.
//! * An incarnation tomb is deleted only when this pass's `s/` listing has no key under that incarnation.
//! * With `margin` on (always, in [`Gc::new`]; s5.2, until M3 is green with the one-pass feature) a pack is deleted only if the last pass of this process was complete and found it dead too
//!   (`prev`); a pass that decides nothing clears `prev`, and a process restart starts with none (later, never earlier).
//! * A pass that decides nothing deletes its own record (so it does not block removals until the next boot) and reports why.
//!
//! Scope of this kernel (S3 Standard): the DynamoDB spill re-read (s9.6) and the `ETag` memo (a pass re-GETs every root) are not here; an
//! unreadable root without an operator quarantine is [`Reason::GetErr`] for the whole pool (s5.4). The two-pass margin is `margin` and `prev`; it is always on in [`Gc::new`] (s5.2 forbids the one-pass rule in production), the caller runs two passes.

use crate::ddb_meta::{HeadNow, PairVerdict, Spill, after_404};
use crate::key_grammar::{Fam, KeyArgs, Parsed, build, parse};
use crate::key_map::KeyMap;
use crate::pack_window::{HeadX, PackX, dead_exec};
use vstd::prelude::*;
use vstd::slice::slice_to_vec;

verus! {

/// The head record a pass read: the numbers `pack_window` decides over.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct HeadRec {
    pub inc: u128,
    pub tok: u128,
    pub published: u64,
}

/// What a GET decoded to (the production decoders: `manifest_decode`, the head codec).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Dec {
    /// A head: its numbers and every pack key it names.
    /// `spill`: the key of the `m/` object the head names (DynamoDB, s9.6); `None`: the manifest is inline (always, on S3).
    Head { rec: HeadRec, names: Vec<Vec<u8>>, spill: Option<Vec<u8>> },
    /// An `m/` spill object: every pack key it names (DynamoDB).
    Spill { names: Vec<Vec<u8>> },
    /// A snapshot object: every pack key it names.
    Snap { names: Vec<Vec<u8>> },
    /// A `manifests/` object (a base, a bless scratch): every pack key it names.
    Base { names: Vec<Vec<u8>> },
    /// A pass record.
    Record,
    /// Bytes no decoder reads.
    Undecodable,
}

/// How a create-only PUT of the pass record ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PutEnd {
    Applied,
    Exists,
    Refused,
    Ambiguous,
    Err,
}

/// One key of a listing.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Listed {
    pub key: Vec<u8>,
    /// The object's size in bytes, as the LIST answered it (0 where a store gives none): the pending-unnamed metric's bytes (s4.6).
    pub size: u64,
    /// Whole seconds at the start of the listing, zero if unknown. Never the age at delete time.
    pub age_secs: u64,
}

/// What the store answered (or the operator's start).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Obs {
    /// Begin a pass. `quarantine`: root keys the operator declared lost (s5.4). `pool_drained`: the operator input of s9.2.
    Start { quarantine: Vec<Vec<u8>>, pool_drained: bool, buckets: usize },
    /// Begin a pass on a DynamoDB pool: the pair check is `ddb_meta::pair_verdict` (the TableId, both sentinel copies, the backend), answered by `PairVerdict`.
    StartDdb { quarantine: Vec<Vec<u8>>, pool_drained: bool, buckets: usize },
    /// The verdict of the DynamoDB pair check `Next::PairCheck` asked for.
    PairVerdict { v: PairVerdict },
    Put { key: Vec<u8>, end: PutEnd },
    /// One page of the LIST `prefix`: its keys, and the continuation token when more follow.
    Page { prefix: Vec<u8>, keys: Vec<Listed>, next: Option<Vec<u8>> },
    ListErr { prefix: Vec<u8> },
    Got { key: Vec<u8>, dec: Dec },
    NotFound { key: Vec<u8> },
    GetErr { key: Vec<u8> },
    /// A bulk DELETE answered: the keys that failed (the rest are gone).
    Deleted { failed: Vec<Vec<u8>> },
}

/// What a delete is for (the caller needs it only for metrics; the kernel's guarantees are per kind).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DelKind {
    /// The own records of earlier boots (process start).
    Stale,
    Pack,
    Snapshot,
    Tomb,
    IncTomb,
    /// The pass's own record.
    Record,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Reason {
    /// An observation that does not belong to the phase, or a key the request did not name.
    Protocol,
    /// `P/store.pair` exists or could not be read (S3); the DynamoDB pairing check did not say `Paired`.
    Pair,
    /// The DynamoDB pairing check could not be completed (a read failed): no verdict this pass, retried at the next.
    PairUnknown,
    /// A head names an `m/` that is gone and the current head still names it (s9.6, CE-J): the volume's lineage is lost, the pass decides nothing.
    SpillLost,
    /// A head's `m/` could not be read after the bounded re-reads (the head kept moving, or the re-read failed): no verdict this pass.
    SpillRetry,
    /// The own record could not be created or seen.
    RecordNotBegun,
    ListErr,
    /// A root could not be read and the operator has not quarantined it.
    GetErr,
    /// A root the decoder does not read and the operator has not quarantined it.
    Undecodable,
    /// The own record was gone at the phase-4 recheck (F5).
    OwnRecordLost,
    /// No head, yet packs or snapshots (D24's total-wipe guard).
    TotalWipe,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct Report {
    pub candidates: usize,
    pub heads: usize,
    pub packs_deleted: usize,
    pub snapshots_removed: usize,
    pub tombs_removed: usize,
    pub inc_tombs_removed: usize,
    /// Keys a DELETE failed on (a leak until the next pass, never a loss).
    pub delete_failed: usize,
    /// Snapshots persistently tombed whose removal waits for an open pass record to end.
    pub snapshots_waiting: usize,
    /// Packs and spills no root names that this pass did not select for deletion (pending under their holder's slot, held by quarantine, or waiting
    /// out the margin): the `glidefs_gc_pending_unnamed_packs` count (s4.6, row 2.8). Candidates, not deletions.
    pub pending_unnamed: usize,
    /// Their sizes summed (saturating): `glidefs_gc_pending_unnamed_pack_bytes`.
    pub pending_unnamed_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Next {
    /// Create-only PUT of the pass record.
    PutCreate { key: Vec<u8> },
    List { prefix: Vec<u8>, continuation: Option<Vec<u8>> },
    Get { key: Vec<u8> },
    Head { key: Vec<u8> },
    /// DynamoDB: read both sentinel copies and the table's TableId and answer with `Obs::PairVerdict`.
    PairCheck,
    Delete { kind: DelKind, keys: Vec<Vec<u8>> },
    Done { report: Report },
    NoVerdict { reason: Reason },
}

/// Where a pass is. `usize` fields index the vector the phase walks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Ph {
    Idle,
    /// HEAD `store.pair`.
    Pair,
    /// DynamoDB: the pair check is out.
    PairDdb,
    /// Phase 1, DynamoDB: the `m/` the head at `head_keys[i - 1]` names is out.
    Spill(usize),
    /// Phase 1, DynamoDB: that head is read again after its `m/` answered 404 (s9.6).
    Reread(usize),
    /// Process start: listing the own records of earlier boots.
    StaleList,
    StaleDel(usize),
    PutRec,
    /// The PUT of the record was ambiguous: GET it.
    AmbRec,
    /// Phase 0: `p/` then `m/`.
    List0(u8),
    List1,
    Get1(usize),
    List2,
    Get2(usize),
    List3,
    Get3(usize),
    /// Phase 4: GET the own record.
    OwnGet,
    /// Phase 4: list every open pass record.
    ListRec,
    /// Phase 4: the deletes. 0 packs, 1 snapshot objects, 2 tombs, 3 incarnation tombs; the index walks that stage's vector.
    Gc(u8, usize),
    /// The pass ends: delete the own record.
    DelRec,
    /// The pass has no verdict: delete the own record, then report.
    Abort(Reason),
    Done,
    Dead,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Hold {
    pub vol: Vec<u8>,
    /// `None`: every incarnation of the volume.
    pub inc: Option<u128>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Gc {
    pub p: Vec<u8>,
    pub d: Vec<u8>,
    pub collector: Vec<u8>,
    pub boot: u128,
    pub pass: u64,
    pub stale_done: bool,
    /// This pass is on a DynamoDB pool (set by `Obs::StartDdb`).
    pub ddb: bool,
    /// The `m/` key phase 1 is reading, and how many re-reads of its head it took (`ddb_meta::K_M`).
    pub spill_key: Vec<u8>,
    pub spill_tried: u32,
    pub ph: Ph,
    // --- this pass ---
    pub quarantine: Vec<Vec<u8>>,
    pub pool_drained: bool,
    pub buckets: usize,
    pub own: Vec<u8>,
    pub rec_attempted: bool,
    /// Phase 4 read the own record and found it (set nowhere else, reset at `Start`): every data delete needs it.
    pub rec_checked: bool,
    pub req: Vec<u8>,
    pub cont_prefix: Vec<u8>,
    pub stale: Vec<Vec<u8>>,
    pub cands: Vec<Vec<u8>>,
    /// `cands[i]`'s size (the LIST's), one for one.
    pub cand_bytes: Vec<u64>,
    pub head_keys: Vec<Vec<u8>>,
    pub snap_keys: Vec<Vec<u8>>,
    pub tomb_keys: Vec<Vec<u8>>,
    pub inc_keys: Vec<Vec<u8>>,
    pub base_keys: Vec<Vec<u8>>,
    pub rec_keys: Vec<Vec<u8>>,
    pub s_listed: usize,
    pub named: KeyMap<()>,
    pub heads: KeyMap<HeadRec>,
    pub holds: Vec<Hold>,
    pub snap_set: KeyMap<()>,
    pub tomb_set: KeyMap<()>,
    pub inc_set: KeyMap<()>,
    pub inc_groups: KeyMap<()>,
    pub rec_now: KeyMap<()>,
    pub del_packs: Vec<Vec<u8>>,
    pub del_snaps: Vec<Vec<u8>>,
    pub del_tombs: Vec<Vec<u8>>,
    pub del_incs: Vec<Vec<u8>>,
    /// Indexes into `del_snaps` of the snapshots the store confirmed removed this pass.
    pub snaps_gone: Vec<usize>,
    pub last_sent: usize,
    /// The last snapshot delete was `del_snaps[chunk_at .. chunk_at + snap_sent]`.
    pub chunk_at: usize,
    pub snap_sent: usize,
    pub report: Report,
    // --- across passes of this process (lost at restart: A(S) is then recomputed, later, never earlier) ---
    pub a_gen: KeyMap<usize>,
    pub a_gens: Vec<Vec<Vec<u8>>>,
    /// The two-pass margin (s5.2: "until M3 is green with the one-pass feature, production requires two consecutive complete passes of the same
    /// collector"). On: a pack is deleted only if it was also dead in the last pass of this process, and that pass completed.
    /// [`Gc::new`] sets [`Margin::On`] and `Margin::Off` does not exist without the feature `gc_one_pass` (models and kernel tests only), so
    /// production cannot express the one-pass rule s5.2 forbids.
    pub margin: Margin,
    /// The `p/` and `m/` keys the last COMPLETE pass of this process found dead (and not held); empty after any pass that decided nothing.
    pub prev: KeyMap<()>,
    /// This pass's dead keys, collected at the decision; becomes `prev` when the pass is done.
    pub dead_now: KeyMap<()>,
}

/// The total-wipe guard (D24): no head listed, yet packs or snapshots, and the pool not drained. A pass over such a pool has no verdict: an empty head
/// register (a mis-scoped store, a pool written before the register moved) would otherwise read every pack as unreferenced.
pub fn total_wipe(heads: usize, packs: usize, snapshots: usize, pool_drained: bool) -> (r: bool)
    ensures r == (heads == 0 && (packs > 0 || snapshots > 0) && !pool_drained),
{
    heads == 0 && (packs > 0 || snapshots > 0) && !pool_drained
}

/// `gc.pass`.
fn l_gcpass() -> (r: Vec<u8>) {
    let a: [u8; 7] = [103u8, 99u8, 46u8, 112u8, 97u8, 115u8, 115u8];
    slice_to_vec(a.as_slice())
}

/// `p`.
fn l_p() -> (r: Vec<u8>) {
    let a: [u8; 1] = [112u8];
    slice_to_vec(a.as_slice())
}

/// `m`.
fn l_m() -> (r: Vec<u8>) {
    let a: [u8; 1] = [109u8];
    slice_to_vec(a.as_slice())
}

/// `h`.
fn l_h() -> (r: Vec<u8>) {
    let a: [u8; 1] = [104u8];
    slice_to_vec(a.as_slice())
}

/// `s`.
fn l_s() -> (r: Vec<u8>) {
    let a: [u8; 1] = [115u8];
    slice_to_vec(a.as_slice())
}

/// `manifests`.
fn l_manifests() -> (r: Vec<u8>) {
    let a: [u8; 9] = [109u8, 97u8, 110u8, 105u8, 102u8, 101u8, 115u8, 116u8, 115u8];
    slice_to_vec(a.as_slice())
}

/// The bytes of `.tomb`.
pub open spec fn tomb_lit() -> Seq<u8> {
    seq![46u8, 116u8, 111u8, 109u8, 98u8]
}

/// `.tomb`.
fn l_tomb() -> (r: Vec<u8>)
    ensures r@ == tomb_lit(),
{
    let a: [u8; 5] = [46u8, 116u8, 111u8, 109u8, 98u8];
    slice_to_vec(a.as_slice())
}

/// `a + b`, saturating (a counter in a report never wraps and never panics).
fn sat(a: usize, b: usize) -> (r: usize)
    ensures r >= a || r == usize::MAX,
{
    if a > usize::MAX - b { usize::MAX } else { a + b }
}

// ---- the pending-unnamed gauge (s4.6, row 2.8) ----

/// Whether a run's `glidefs_gc_pending_unnamed_packs` and `..._pack_bytes` are a number to report: some pool's pass had a verdict, and none had none or was
/// refused by the total-wipe guard. A pool without a verdict has no count (its `Report` was never made), so a sum over the others would read as the whole.
#[cfg(not(feature = "mut_gauge_reported_without_a_verdict"))]
pub open spec fn gauge_reported_spec(passes_done: usize, no_verdict: usize, wipe_refused: usize) -> bool {
    passes_done > 0 && no_verdict == 0 && wipe_refused == 0
}

#[cfg(feature = "mut_gauge_reported_without_a_verdict")]
pub open spec fn gauge_reported_spec(passes_done: usize, no_verdict: usize, wipe_refused: usize) -> bool {
    passes_done > 0
}

pub fn gauge_reported(passes_done: usize, no_verdict: usize, wipe_refused: usize) -> (r: bool)
    ensures r == gauge_reported_spec(passes_done, no_verdict, wipe_refused),
{
    #[cfg(not(feature = "mut_gauge_reported_without_a_verdict"))]
    { passes_done > 0 && no_verdict == 0 && wipe_refused == 0 }
    #[cfg(feature = "mut_gauge_reported_without_a_verdict")]
    { passes_done > 0 }
}

/// The two numbers of a gauge a run reports: what the writer of the metrics file is handed, so it writes exactly what the kernel licensed.
pub struct Gauge {
    pub packs: usize,
    pub bytes: u64,
}

/// The gauge of a run, or none: `Some` iff [`gauge_reported`], carrying the counts as given.
pub fn gauge(passes_done: usize, no_verdict: usize, wipe_refused: usize, packs: usize, bytes: u64) -> (g: Option<Gauge>)
    ensures
        (g is Some) == gauge_reported_spec(passes_done, no_verdict, wipe_refused),
        g is Some ==> g->Some_0.packs == packs && g->Some_0.bytes == bytes,
{
    if gauge_reported(passes_done, no_verdict, wipe_refused) { Some(Gauge { packs, bytes }) } else { None }
}

/// A gauge is never reported while a pool's pass had no verdict or was refused.
pub proof fn thm_a_gauge_is_never_reported_for_a_pool_without_a_verdict(passes_done: usize, no_verdict: usize, wipe_refused: usize)
    ensures
        gauge_reported_spec(passes_done, no_verdict, wipe_refused) ==> no_verdict == 0 && wipe_refused == 0 && passes_done > 0,
{
}

/// Liveness partner: a run in which every pool's last pass had a verdict reports its gauge (the metric is not withheld for ever).
pub proof fn lemma_a_run_with_a_verdict_everywhere_reports(passes_done: usize, no_verdict: usize, wipe_refused: usize)
    requires
        passes_done > 0,
        no_verdict == 0,
        wipe_refused == 0,
    ensures
        gauge_reported_spec(passes_done, no_verdict, wipe_refused),
{
}

fn bytes(s: &[u8]) -> (r: Vec<u8>)
    ensures r@ == s@,
{
    slice_to_vec(s)
}

fn same(a: &[u8], b: &[u8]) -> (r: bool)
    ensures r == (a@ == b@),
{
    crate::purge_gate::slices_eq(a, b)
}

/// `a ++ b`.
fn cat(a: &[u8], b: &[u8]) -> (r: Vec<u8>)
    ensures r@ == a@ + b@,
{
    let mut r = slice_to_vec(a);
    r.extend_from_slice(b);
    r
}

/// `p/seg/`.
fn pre(p: &[u8], seg: &[u8]) -> (r: Vec<u8>)
    ensures r@ == p@ + seq![47u8] + seg@ + seq![47u8],
{
    let mut r = slice_to_vec(p);
    r.push(47u8);
    r.extend_from_slice(seg);
    r.push(47u8);
    r
}

/// `v[i..min(i + 1000, len)]`, cloned.
#[allow(clippy::ptr_arg)] // verus! code: the form the proof needs
fn chunk(v: &Vec<Vec<u8>>, i: usize) -> (r: Vec<Vec<u8>>)
    requires i < v.len(),
    ensures
        r.len() <= 1000,
        r.len() >= 1,
        i + r.len() <= v.len(),
        forall|a: int| 0 <= a < r.len() ==> #[trigger] r@[a]@ == v@[i as int + a]@,
{
    let n = if v.len() - i > 1000 { 1000 } else { v.len() - i };
    let mut r: Vec<Vec<u8>> = Vec::new();
    let mut k: usize = 0;
    while k < n
        invariant
            k <= n, n <= 1000, i + n <= v.len(),
            r.len() == k,
            forall|a: int| 0 <= a < k ==> r@[a]@ == v@[i as int + a]@,
        decreases n - k,
    {
        r.push(bytes(v[i + k].as_slice()));
        k += 1;
    }
    r
}



/// The head of a volume as a pass read it (`None`: no head).
pub open spec fn head_f(heads: KeyMap<HeadRec>, vol: Seq<u8>) -> Option<crate::pack_window::HeadV> {
    if heads.has(vol) {
        let h = heads.val(vol);
        Some(crate::pack_window::HeadV { vol, inc: h.inc as int, tok: h.tok as int, published: h.published as int })
    } else {
        None
    }
}

/// `pack_window::dead` over the names and heads a pass read. Over fields, not the whole `Gc`, so a write to an unrelated field keeps every quantified fact about it.
pub open spec fn dead_f(p: Seq<u8>, d: Seq<u8>, named: KeyMap<()>, heads: KeyMap<HeadRec>, k: Seq<u8>) -> bool {
    let kk = crate::key_grammar::key_of(p, d, k);
    crate::pack_window::dead(kk, named.has(k), head_f(heads, kk.vol))
}

/// The two-pass margin of s5.2. Production has only `On`: `Off` (one complete pass licenses a delete) exists under `gc_one_pass`, for models and tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Margin {
    On,
    #[cfg(feature = "gc_one_pass")]
    Off,
}

/// The two-pass margin (s5.2): with it on, the key was dead in the last complete pass too.
#[cfg(not(feature = "mut_pack_margin_never_goes"))]
pub open spec fn margin_f(margin: Margin, prev: KeyMap<()>, k: Seq<u8>) -> bool {
    margin is On ==> prev.has(k)
}

/// `mut_pack_margin_never_goes`: the margin is never met, so a pack never goes (safe, and red under [`thm_a_pack_dead_in_two_passes_goes`]).
#[cfg(feature = "mut_pack_margin_never_goes")]
pub open spec fn margin_f(margin: Margin, prev: KeyMap<()>, k: Seq<u8>) -> bool {
    !(margin is On)
}

/// A pack key may go: dead over what this pass read, and (margin on) dead in the last complete pass too.
pub open spec fn pack_f(p: Seq<u8>, d: Seq<u8>, named: KeyMap<()>, heads: KeyMap<HeadRec>, margin: Margin, prev: KeyMap<()>, k: Seq<u8>) -> bool {
    &&& dead_f(p, d, named, heads, k)
    &&& margin_f(margin, prev, k)
}

/// Liveness partner of the margin refusal in `decide_packs` (s5.2). A pack no root names (`dead_f`: no name, no head that may name it) that the last
/// complete pass also found dead (`prev`) is licensed with the margin ON, so the refusal is never permanent: a pack dead in one complete pass is
/// licensed in the next. No bound on the pack's age or the number of keys. Fairness axiom: passes keep running and the roots stay unnamed
/// (a root that names it again makes it not dead, which is the safety side). The pass-to-pass step is `on_del_rec`'s ensures: a pass that ends `Done` leaves `prev == dead_now` (the keys it found dead).
pub proof fn thm_a_pack_dead_in_two_passes_goes(p: Seq<u8>, d: Seq<u8>, named: KeyMap<()>, heads: KeyMap<HeadRec>, prev: KeyMap<()>, k: Seq<u8>)
    requires dead_f(p, d, named, heads, k), prev.has(k),
    ensures pack_f(p, d, named, heads, Margin::On, prev, k),
{
}

pub open spec fn persistent_f(tomb_set: KeyMap<()>, inc_set: KeyMap<()>, k: Seq<u8>) -> bool {
    tomb_set.has(k + tomb_lit()) || (k.len() >= 21 && inc_set.has(k.subrange(0, k.len() - 21)))
}

pub open spec fn snap_f(tomb_set: KeyMap<()>, inc_set: KeyMap<()>, a_gen: KeyMap<usize>, a_gens: Vec<Vec<Vec<u8>>>, rec_now: KeyMap<()>, k: Seq<u8>) -> bool {
    &&& persistent_f(tomb_set, inc_set, k)
    &&& a_gen.has(k)
    &&& a_gen.val(k) < a_gens.len()
    &&& forall|j: int| 0 <= j < a_gens[a_gen.val(k) as int]@.len() ==> !rec_now.has(#[trigger] a_gens[a_gen.val(k) as int]@[j]@)
}

pub open spec fn tomb_f(snap_set: KeyMap<()>, snaps_gone: Seq<usize>, del_snaps: Seq<Vec<u8>>, k: Seq<u8>) -> bool {
    &&& k.len() >= 5
    &&& (!snap_set.has(k.subrange(0, k.len() - 5)) || exists|j: int| 0 <= j < snaps_gone.len() && snaps_gone[j] < del_snaps.len() && #[trigger] del_snaps[snaps_gone[j] as int]@ + tomb_lit() == k)
}

pub open spec fn inc_f(inc_groups: KeyMap<()>, k: Seq<u8>) -> bool {
    k.len() >= 7 && !inc_groups.has(k.subrange(0, k.len() - 7))
}


/// `del_inv` reads only these fields: a state equal in them keeps it.
proof fn del_inv_frame(a: Gc, b: Gc)
    requires
        a.del_inv(),
        a.rec_checked == b.rec_checked, a.p == b.p, a.d == b.d, a.named == b.named, a.heads == b.heads,
        a.tomb_set == b.tomb_set, a.inc_set == b.inc_set, a.a_gen == b.a_gen, a.a_gens == b.a_gens,
        a.rec_now == b.rec_now, a.snap_set == b.snap_set, a.inc_groups == b.inc_groups, a.margin == b.margin, a.prev == b.prev,
        a.snaps_gone == b.snaps_gone, a.chunk_at == b.chunk_at, a.snap_sent == b.snap_sent,
        a.del_packs == b.del_packs, a.del_snaps == b.del_snaps, a.del_tombs == b.del_tombs, a.del_incs == b.del_incs,
    ensures b.del_inv(),
{
    assert(a.p@ == b.p@ && a.d@ == b.d@ && a.snaps_gone@ == b.snaps_gone@);
    assert(a.del_packs@ == b.del_packs@ && a.del_snaps@ == b.del_snaps@ && a.del_tombs@ == b.del_tombs@ && a.del_incs@ == b.del_incs@);
    assert forall|i: int| 0 <= i < b.del_packs@.len() implies pack_f(b.p@, b.d@, b.named, b.heads, b.margin, b.prev, #[trigger] b.del_packs@[i]@) by {
        assert(a.del_packs@[i]@ == b.del_packs@[i]@);
    }
    assert forall|i: int| 0 <= i < b.del_snaps@.len() implies snap_f(b.tomb_set, b.inc_set, b.a_gen, b.a_gens, b.rec_now, #[trigger] b.del_snaps@[i]@) by {
        assert(a.del_snaps@[i]@ == b.del_snaps@[i]@);
    }
    assert forall|i: int| 0 <= i < b.del_tombs@.len() implies tomb_f(b.snap_set, b.snaps_gone@, b.del_snaps@, #[trigger] b.del_tombs@[i]@) by {
        assert(a.del_tombs@[i]@ == b.del_tombs@[i]@);
    }
    assert forall|i: int| 0 <= i < b.del_incs@.len() implies inc_f(b.inc_groups, #[trigger] b.del_incs@[i]@) by {
        assert(a.del_incs@[i]@ == b.del_incs@[i]@);
    }
    assert forall|j: int| 0 <= j < b.snaps_gone@.len() implies #[trigger] b.snaps_gone@[j] < b.del_snaps@.len() by {
        assert(a.snaps_gone@[j] == b.snaps_gone@[j]);
    }
}

/// The sets a pass reads its decisions from are the same in both states.
pub open spec fn sets_eq(a: Gc, b: Gc) -> bool {
    &&& a.p == b.p
    &&& a.d == b.d
    &&& a.collector == b.collector
    &&& a.named == b.named
    &&& a.heads == b.heads
    &&& a.snap_set == b.snap_set
    &&& a.tomb_set == b.tomb_set
    &&& a.inc_set == b.inc_set
    &&& a.inc_groups == b.inc_groups
    &&& a.rec_now == b.rec_now
    &&& a.margin == b.margin
    &&& a.prev == b.prev
}

impl Gc {
    /// Every set is a well-formed map, and the collector id is a key segment.
    pub open spec fn wf(&self) -> bool {
        &&& crate::key_grammar::no_slash(self.collector@)
        &&& self.collector@.len() > 0
        &&& self.named.wf()
        &&& self.heads.wf()
        &&& self.snap_set.wf()
        &&& self.tomb_set.wf()
        &&& self.inc_set.wf()
        &&& self.inc_groups.wf()
        &&& self.rec_now.wf()
        &&& self.a_gen.wf()
        &&& self.prev.wf()
        &&& self.dead_now.wf()
        &&& self.cand_bytes@.len() == self.cands@.len()
        &&& (self.ph is ListRec ==> self.rec_checked)
        &&& (self.ph is Gc ==> self.del_inv())
    }

    /// The head of volume `vol` as this pass read it (`None`: no head).
    pub open spec fn head_of(&self, vol: Seq<u8>) -> Option<crate::pack_window::HeadV> {
        head_f(self.heads, vol)
    }

    /// `pack_window::dead` over the names and heads this pass read, and (margin on) dead in the last complete pass too: what a pack delete is licensed by.
    pub open spec fn dead_ok(&self, k: Seq<u8>) -> bool {
        pack_f(self.p@, self.d@, self.named, self.heads, self.margin, self.prev, k)
    }

    /// S is persistently tombed in this pass's `s/` listing: its tomb object, or its incarnation's tomb (s9.4).
    pub open spec fn persistent(&self, k: Seq<u8>) -> bool {
        persistent_f(self.tomb_set, self.inc_set, k)
    }

    /// A snapshot object may go: persistent, first seen so in an earlier pass, and none of the records open then is open now (s9.4).
    pub open spec fn snap_ok(&self, k: Seq<u8>) -> bool {
        snap_f(self.tomb_set, self.inc_set, self.a_gen, self.a_gens, self.rec_now, k)
    }

    /// A tomb may go: its snapshot object is not in this pass's listing, or this pass removed it.
    pub open spec fn tomb_ok(&self, k: Seq<u8>) -> bool {
        tomb_f(self.snap_set, self.snaps_gone@, self.del_snaps@, k)
    }

    /// An incarnation tomb may go: no snapshot or tomb of its incarnation is in this pass's listing.
    pub open spec fn inc_ok(&self, k: Seq<u8>) -> bool {
        inc_f(self.inc_groups, k)
    }


    /// What a request the pass emits is licensed by: a data delete needs the own-record recheck, and each key is licensed by what this pass read.
    pub open spec fn licensed(&self, n: &Next) -> bool {
        match n {
            Next::Delete { kind, keys } => match kind {
                DelKind::Pack => self.rec_checked && keys@.len() <= 1000 && forall|i: int| 0 <= i < keys@.len() ==> pack_f(self.p@, self.d@, self.named, self.heads, self.margin, self.prev, #[trigger] keys@[i]@),
                DelKind::Snapshot => self.rec_checked && keys@.len() <= 1000 && forall|i: int| 0 <= i < keys@.len() ==> snap_f(self.tomb_set, self.inc_set, self.a_gen, self.a_gens, self.rec_now, #[trigger] keys@[i]@),
                DelKind::Tomb => self.rec_checked && keys@.len() <= 1000 && forall|i: int| 0 <= i < keys@.len() ==> tomb_f(self.snap_set, self.snaps_gone@, self.del_snaps@, #[trigger] keys@[i]@),
                DelKind::IncTomb => self.rec_checked && keys@.len() <= 1000 && forall|i: int| 0 <= i < keys@.len() ==> inc_f(self.inc_groups, #[trigger] keys@[i]@),
                DelKind::Stale | DelKind::Record => true,
            },
            _ => true,
        }
    }

    /// What the delete stages hold while the pass is in phase 4: every key to delete is licensed by this pass's reads.
    pub open spec fn del_inv(&self) -> bool {
        &&& self.rec_checked
        &&& forall|i: int| 0 <= i < self.del_packs@.len() ==> pack_f(self.p@, self.d@, self.named, self.heads, self.margin, self.prev, #[trigger] self.del_packs@[i]@)
        &&& forall|i: int| 0 <= i < self.del_snaps@.len() ==> snap_f(self.tomb_set, self.inc_set, self.a_gen, self.a_gens, self.rec_now, #[trigger] self.del_snaps@[i]@)
        &&& forall|i: int| 0 <= i < self.del_tombs@.len() ==> tomb_f(self.snap_set, self.snaps_gone@, self.del_snaps@, #[trigger] self.del_tombs@[i]@)
        &&& forall|i: int| 0 <= i < self.del_incs@.len() ==> inc_f(self.inc_groups, #[trigger] self.del_incs@[i]@)
        &&& forall|j: int| 0 <= j < self.snaps_gone@.len() ==> #[trigger] self.snaps_gone@[j] < self.del_snaps@.len()
        &&& self.chunk_at + self.snap_sent <= self.del_snaps@.len()
    }

    /// A collector process: `collector` is its configured id (a key segment), `boot` a fresh 128-bit nonce.
    pub fn new(p: &[u8], d: &[u8], collector: &[u8], boot: u128) -> (r: Gc)
        requires collector@.len() > 0, crate::key_grammar::no_slash(collector@),
        ensures r.wf(),
    {
        Gc {
            p: bytes(p),
            d: bytes(d),
            collector: bytes(collector),
            boot,
            pass: 0,
            stale_done: false,
            ddb: false,
            spill_key: Vec::new(),
            spill_tried: 0,
            ph: Ph::Idle,
            quarantine: Vec::new(),
            pool_drained: false,
            buckets: 1,
            own: Vec::new(),
            rec_attempted: false,
            rec_checked: false,
            req: Vec::new(),
            cont_prefix: Vec::new(),
            stale: Vec::new(),
            cands: Vec::new(),
            cand_bytes: Vec::new(),
            head_keys: Vec::new(),
            snap_keys: Vec::new(),
            tomb_keys: Vec::new(),
            inc_keys: Vec::new(),
            base_keys: Vec::new(),
            rec_keys: Vec::new(),
            s_listed: 0,
            named: KeyMap::new(1),
            heads: KeyMap::new(1),
            holds: Vec::new(),
            snap_set: KeyMap::new(1),
            tomb_set: KeyMap::new(1),
            inc_set: KeyMap::new(1),
            inc_groups: KeyMap::new(1),
            rec_now: KeyMap::new(1),
            del_packs: Vec::new(),
            del_snaps: Vec::new(),
            del_tombs: Vec::new(),
            del_incs: Vec::new(),
            snaps_gone: Vec::new(),
            last_sent: 0,
            chunk_at: 0,
            snap_sent: 0,
            report: Report {
                candidates: 0,
                heads: 0,
                packs_deleted: 0,
                snapshots_removed: 0,
                tombs_removed: 0,
                inc_tombs_removed: 0,
                delete_failed: 0,
                snapshots_waiting: 0,
                pending_unnamed: 0,
                pending_unnamed_bytes: 0,
            },
            a_gen: KeyMap::new(1),
            a_gens: Vec::new(),
            #[cfg(not(feature = "mut_gc_new_without_margin"))]
            margin: Margin::On,
            #[cfg(feature = "mut_gc_new_without_margin")]
            margin: Margin::Off,
            prev: KeyMap::new(1),
            dead_now: KeyMap::new(1),
        }
    }

    /// The pass has no verdict: the own record goes (if one may exist), then `NoVerdict`. Never a delete of data.
    #[allow(clippy::vec_init_then_push)] // verus! code: the form the proof needs
    fn no_verdict(&mut self, r: Reason) -> (n: Next)
        requires old(self).wf(),
        ensures final(self).wf(), final(self).licensed(&n),
    {
        // A pass that decides nothing is not a complete pass: the next one has no margin to lean on (s5.2).
        self.prev = KeyMap::new(1);
        if self.rec_attempted {
            self.rec_attempted = false;
            self.ph = Ph::Abort(r);
            let k = bytes(self.own.as_slice());
            let mut keys: Vec<Vec<u8>> = Vec::new();
            keys.push(k);
            Next::Delete { kind: DelKind::Record, keys }
        } else {
            self.ph = Ph::Dead;
            Next::NoVerdict { reason: r }
        }
    }

    fn quarantined(&self, key: &[u8]) -> (r: bool) {
        let mut i: usize = 0;
        while i < self.quarantine.len()
            invariant i <= self.quarantine.len(),
            decreases self.quarantine.len() - i,
        {
            if same(self.quarantine[i].as_slice(), key) {
                return true;
            }
            i += 1;
        }
        false
    }

    fn list_first(&mut self, prefix: Vec<u8>) -> (n: Next)
        requires old(self).wf(), !(old(self).ph is Gc),
        ensures final(self).wf(), final(self).ph == old(self).ph,
    {
        self.cont_prefix = bytes(prefix.as_slice());
        Next::List { prefix, continuation: None }
    }

    fn get(&mut self, key: Vec<u8>) -> (n: Next)
        requires old(self).wf(), !(old(self).ph is Gc),
        ensures final(self).wf(), final(self).ph == old(self).ph,
    {
        self.req = bytes(key.as_slice());
        Next::Get { key }
    }

    /// The key of the pass record: `P/gc.pass/{collector}/{boot}/{pass}`.
    fn own_key(&self) -> (k: Vec<u8>)
        requires crate::key_grammar::no_slash(self.collector@), self.collector@.len() > 0,
    {
        let a = KeyArgs { fam: Fam::GcPass, h: 0, vol: &[], inc: self.boot, tok: 0, seq: self.pass, cid: 0, x: self.collector.as_slice() };
        build(self.p.as_slice(), self.d.as_slice(), &a)
    }

    fn pair_key(&self) -> (k: Vec<u8>) {
        let a = KeyArgs { fam: Fam::StorePair, h: 0, vol: &[], inc: 0, tok: 0, seq: 0, cid: 0, x: &[] };
        build(self.p.as_slice(), self.d.as_slice(), &a)
    }

    fn reset_pass(&mut self, quarantine: Vec<Vec<u8>>, pool_drained: bool, buckets: usize)
        requires old(self).wf(), old(self).ph is Idle || old(self).ph is Done || old(self).ph is Dead,
        ensures final(self).wf(), final(self).ph == old(self).ph,
    {
        let n = if buckets == 0 { 1 } else { buckets };
        self.quarantine = quarantine;
        self.pool_drained = pool_drained;
        self.buckets = n;
        self.rec_attempted = false;
        self.rec_checked = false;
        self.stale = Vec::new();
        self.cands = Vec::new();
        self.cand_bytes = Vec::new();
        self.head_keys = Vec::new();
        self.snap_keys = Vec::new();
        self.tomb_keys = Vec::new();
        self.inc_keys = Vec::new();
        self.base_keys = Vec::new();
        self.rec_keys = Vec::new();
        self.s_listed = 0;
        self.named = KeyMap::new(n);
        self.heads = KeyMap::new(n);
        self.holds = Vec::new();
        self.snap_set = KeyMap::new(n);
        self.tomb_set = KeyMap::new(n);
        self.inc_set = KeyMap::new(n);
        self.inc_groups = KeyMap::new(n);
        self.rec_now = KeyMap::new(n);
        self.dead_now = KeyMap::new(n);
        self.del_packs = Vec::new();
        self.del_snaps = Vec::new();
        self.del_tombs = Vec::new();
        self.del_incs = Vec::new();
        self.snaps_gone = Vec::new();
        self.last_sent = 0;
        self.chunk_at = 0;
        self.snap_sent = 0;
        self.report = Report {
            candidates: 0,
            heads: 0,
            packs_deleted: 0,
            snapshots_removed: 0,
            tombs_removed: 0,
            inc_tombs_removed: 0,
            delete_failed: 0,
            snapshots_waiting: 0,
            pending_unnamed: 0,
            pending_unnamed_bytes: 0,
        };
    }

    /// The one entry point: feed the store's answer (or `Start`), get the next request.
    pub fn step(&mut self, obs: Obs) -> (n: Next)
        requires old(self).wf(),
        ensures final(self).wf(),
    {
        match self.ph {
            Ph::Idle | Ph::Done | Ph::Dead => match obs {
                Obs::Start { quarantine, pool_drained, buckets } => self.start(quarantine, pool_drained, buckets, false),
                Obs::StartDdb { quarantine, pool_drained, buckets } => self.start(quarantine, pool_drained, buckets, true),
                _ => {
                    self.ph = Ph::Dead;
                    Next::NoVerdict { reason: Reason::Protocol }
                }
            },
            Ph::Pair => self.on_pair(obs),
            Ph::PairDdb => self.on_pair_ddb(obs),
            Ph::Spill(i) => self.on_spill(obs, i),
            Ph::Reread(i) => self.on_reread(obs, i),
            Ph::StaleList => self.on_stale_list(obs),
            Ph::StaleDel(i) => self.on_stale_del(obs, i),
            Ph::PutRec => self.on_put_rec(obs),
            Ph::AmbRec => self.on_amb_rec(obs),
            Ph::List0(w) => self.on_list0(obs, w),
            Ph::List1 => self.on_list1(obs),
            Ph::Get1(i) => self.on_get1(obs, i),
            Ph::List2 => self.on_list2(obs),
            Ph::Get2(i) => self.on_get2(obs, i),
            Ph::List3 => self.on_list3(obs),
            Ph::Get3(i) => self.on_get3(obs, i),
            Ph::OwnGet => self.on_own_get(obs),
            Ph::ListRec => self.on_list_rec(obs),
            Ph::Gc(st, _) => self.on_deleted(obs, st),
            Ph::DelRec => self.on_del_rec(obs),
            Ph::Abort(r) => {
                self.ph = Ph::Dead;
                Next::NoVerdict { reason: r }
            },
        }
    }

    fn start(&mut self, quarantine: Vec<Vec<u8>>, pool_drained: bool, buckets: usize, ddb: bool) -> (n: Next)
        requires old(self).wf(), old(self).ph is Idle || old(self).ph is Done || old(self).ph is Dead,
        ensures final(self).wf(),
    {
        self.reset_pass(quarantine, pool_drained, buckets);
        self.pass = if self.pass == u64::MAX { self.pass } else { self.pass + 1 };
        self.own = self.own_key();
        self.ddb = ddb;
        if ddb {
            self.ph = Ph::PairDdb;
            return Next::PairCheck;
        }
        self.ph = Ph::Pair;
        let key = self.pair_key();
        self.req = bytes(key.as_slice());
        Next::Head { key }
    }

    fn after_pair(&mut self) -> (n: Next)
        requires old(self).wf(), !(old(self).ph is Gc),
        ensures final(self).wf(),
    {
        if self.stale_done {
            self.put_rec()
        } else {
            self.ph = Ph::StaleList;
            let prefix = pre(self.p.as_slice(), l_gcpass().as_slice());
            let prefix = cat(prefix.as_slice(), self.collector.as_slice());
            let mut prefix = prefix;
            prefix.push(47u8);
            self.list_first(prefix)
        }
    }

    fn put_rec(&mut self) -> (n: Next)
        requires old(self).wf(), !(old(self).ph is Gc),
        ensures final(self).wf(),
    {
        self.ph = Ph::PutRec;
        self.rec_attempted = true;
        let key = bytes(self.own.as_slice());
        self.req = bytes(key.as_slice());
        Next::PutCreate { key }
    }

    /// DynamoDB: the pair check's verdict is `ddb_meta::pair_verdict`'s. Only `Paired` lets the pass begin; a failed read is no verdict this pass.
    fn on_pair_ddb(&mut self, obs: Obs) -> (n: Next)
        requires old(self).wf(), !(old(self).ph is Gc),
        ensures final(self).wf(),
    {
        match obs {
            Obs::PairVerdict { v } => match v {
                PairVerdict::Paired => self.after_pair(),
                PairVerdict::Unpaired => self.no_verdict(Reason::Pair),
                PairVerdict::Unknown => self.no_verdict(Reason::PairUnknown),
            },
            _ => self.no_verdict(Reason::Protocol),
        }
    }

    fn on_pair(&mut self, obs: Obs) -> (n: Next)
        requires old(self).wf(), !(old(self).ph is Gc),
        ensures final(self).wf(),
    {
        match obs {
            // The pair record must be absent on an S3 pool: it names a DynamoDB table.
            Obs::NotFound { key } => if same(key.as_slice(), self.req.as_slice()) { self.after_pair() } else { self.no_verdict(Reason::Protocol) },
            Obs::Got { .. } => self.no_verdict(Reason::Pair),
            Obs::GetErr { .. } => self.no_verdict(Reason::Pair),
            _ => self.no_verdict(Reason::Protocol),
        }
    }

    /// Accepts a page of the LIST in flight: the keys of family `fam` are returned (others are none of this phase's business); `None` on a page
    /// that is not the answer to the request.
    /// The sizes of a page's keys, in the page's order.
    #[allow(clippy::ptr_arg)] // verus! code: the form the proof needs
    fn page_sizes(keys: &Vec<Listed>) -> (r: Vec<u64>)
        ensures r.len() == keys.len(),
    {
        let mut out: Vec<u64> = Vec::new();
        let mut i: usize = 0;
        while i < keys.len()
            invariant i <= keys.len(), out.len() == i,
            decreases keys.len() - i,
        {
            out.push(keys[i].size);
            i += 1;
        }
        out
    }

    fn page_keys(&mut self, prefix: &[u8], keys: Vec<Listed>) -> (r: Option<Vec<Vec<u8>>>)
        requires old(self).wf(), !(old(self).ph is Gc),
        ensures final(self).wf(), final(self).ph == old(self).ph, r is Some ==> r->Some_0.len() == keys.len(),
    {
        if !same(prefix, self.cont_prefix.as_slice()) {
            return None;
        }
        let mut out: Vec<Vec<u8>> = Vec::new();
        let mut i: usize = 0;
        while i < keys.len()
            invariant i <= keys.len(), self.wf(), !(self.ph is Gc), out.len() == i, self.ph == old(self).ph,
            decreases keys.len() - i,
        {
            out.push(bytes(keys[i].key.as_slice()));
            i += 1;
        }
        Some(out)
    }

    #[allow(clippy::match_like_matches_macro)] // verus! code: the form the proof needs
    fn on_stale_list(&mut self, obs: Obs) -> (n: Next)
        requires old(self).wf(), !(old(self).ph is Gc),
        ensures final(self).wf(),
    {
        match obs {
            Obs::Page { prefix, keys, next } => {
                let Some(ks) = self.page_keys(prefix.as_slice(), keys) else { return self.no_verdict(Reason::Protocol); };
                let mut i: usize = 0;
                while i < ks.len()
                    invariant i <= ks.len(), self.wf(), !(self.ph is Gc),
                    decreases ks.len() - i,
                {
                    let r: Parsed = parse(self.p.as_slice(), self.d.as_slice(), ks[i].as_slice());
                    let own_family = match r.fam {
                        Fam::GcPass => true,
                        _ => false,
                    };
                    let k = ks[i].as_slice();
                    if own_family && r.x.a <= r.x.b && r.x.b <= k.len() && same(vstd::slice::slice_subrange(k, r.x.a, r.x.b), self.collector.as_slice()) {
                        self.stale.push(bytes(k));
                    }
                    i += 1;
                }
                match next {
                    Some(t) => {
                        let prefix = bytes(self.cont_prefix.as_slice());
                        Next::List { prefix, continuation: Some(t) }
                    },
                    None => self.stale_next(0),
                }
            },
            Obs::ListErr { .. } => self.no_verdict(Reason::ListErr),
            _ => self.no_verdict(Reason::Protocol),
        }
    }

    /// The next delete of earlier boots' records from index `i`, or on to the pass record.
    fn stale_next(&mut self, i: usize) -> (n: Next)
        requires old(self).wf(), !(old(self).ph is Gc),
        ensures final(self).wf(),
    {
        if i < self.stale.len() {
            let keys = chunk(&self.stale, i);
            let j = i + keys.len();
            self.ph = Ph::StaleDel(j);
            Next::Delete { kind: DelKind::Stale, keys }
        } else {
            self.stale_done = true;
            self.put_rec()
        }
    }

    #[allow(clippy::len_zero)] // verus! code: the form the proof needs
    fn on_stale_del(&mut self, obs: Obs, i: usize) -> (n: Next)
        requires old(self).wf(), !(old(self).ph is Gc),
        ensures final(self).wf(),
    {
        match obs {
            Obs::Deleted { failed } => {
                if failed.len() > 0 {
                    // A record of an earlier boot stays: it blocks snapshot removal, never data; the pass goes on only when it is gone.
                    return self.no_verdict(Reason::RecordNotBegun);
                }
                self.stale_next(i)
            },
            _ => self.no_verdict(Reason::Protocol),
        }
    }

    fn on_put_rec(&mut self, obs: Obs) -> (n: Next)
        requires old(self).wf(), !(old(self).ph is Gc),
        ensures final(self).wf(),
    {
        match obs {
            Obs::Put { key, end } => {
                if !same(key.as_slice(), self.own.as_slice()) {
                    return self.no_verdict(Reason::Protocol);
                }
                match end {
                    PutEnd::Applied => self.begin_pass(),
                    PutEnd::Ambiguous => {
                        self.ph = Ph::AmbRec;
                        let k = bytes(self.own.as_slice());
                        self.get(k)
                    },
                    _ => self.no_verdict(Reason::RecordNotBegun),
                }
            },
            _ => self.no_verdict(Reason::Protocol),
        }
    }

    fn on_amb_rec(&mut self, obs: Obs) -> (n: Next)
        requires old(self).wf(), !(old(self).ph is Gc),
        ensures final(self).wf(),
    {
        match obs {
            Obs::Got { key, dec } => match dec {
                Dec::Record => if same(key.as_slice(), self.own.as_slice()) { self.begin_pass() } else { self.no_verdict(Reason::Protocol) },
                _ => self.no_verdict(Reason::RecordNotBegun),
            },
            Obs::NotFound { .. } => self.no_verdict(Reason::RecordNotBegun),
            Obs::GetErr { .. } => self.no_verdict(Reason::RecordNotBegun),
            _ => self.no_verdict(Reason::Protocol),
        }
    }

    /// The record is in the store: phase 0.
    fn begin_pass(&mut self) -> (n: Next)
        requires old(self).wf(), !(old(self).ph is Gc),
        ensures final(self).wf(),
    {
        self.ph = Ph::List0(0);
        let prefix = pre(self.p.as_slice(), l_p().as_slice());
        self.list_first(prefix)
    }

    #[allow(clippy::match_like_matches_macro)] // verus! code: the form the proof needs
    fn on_list0(&mut self, obs: Obs, which: u8) -> (n: Next)
        requires old(self).wf(), !(old(self).ph is Gc),
        ensures final(self).wf(),
    {
        match obs {
            Obs::Page { prefix, keys, next } => {
                let sizes = Gc::page_sizes(&keys);
                let Some(ks) = self.page_keys(prefix.as_slice(), keys) else { return self.no_verdict(Reason::Protocol); };
                let mut i: usize = 0;
                while i < ks.len()
                    invariant i <= ks.len(), self.wf(), !(self.ph is Gc), sizes.len() == ks.len(),
                    decreases ks.len() - i,
                {
                    let r: Parsed = parse(self.p.as_slice(), self.d.as_slice(), ks[i].as_slice());
                    let cand = match r.fam {
                        Fam::Pack => true,
                        Fam::Spill => true,
                        _ => false,
                    };
                    if cand {
                        self.cands.push(bytes(ks[i].as_slice()));
                        self.cand_bytes.push(sizes[i]);
                    }
                    i += 1;
                }
                match next {
                    Some(t) => {
                        let prefix = bytes(self.cont_prefix.as_slice());
                        Next::List { prefix, continuation: Some(t) }
                    },
                    None => if which == 0 {
                        self.ph = Ph::List0(1);
                        let prefix = pre(self.p.as_slice(), l_m().as_slice());
                        self.list_first(prefix)
                    } else {
                        self.report.candidates = self.cands.len();
                        self.ph = Ph::List1;
                        let prefix = pre(self.p.as_slice(), l_h().as_slice());
                        self.list_first(prefix)
                    },
                }
            },
            Obs::ListErr { .. } => self.no_verdict(Reason::ListErr),
            _ => self.no_verdict(Reason::Protocol),
        }
    }

    #[allow(clippy::match_like_matches_macro)] // verus! code: the form the proof needs
    fn on_list1(&mut self, obs: Obs) -> (n: Next)
        requires old(self).wf(), !(old(self).ph is Gc),
        ensures final(self).wf(),
    {
        match obs {
            Obs::Page { prefix, keys, next } => {
                let Some(ks) = self.page_keys(prefix.as_slice(), keys) else { return self.no_verdict(Reason::Protocol); };
                let mut i: usize = 0;
                while i < ks.len()
                    invariant i <= ks.len(), self.wf(), !(self.ph is Gc),
                    decreases ks.len() - i,
                {
                    let r: Parsed = parse(self.p.as_slice(), self.d.as_slice(), ks[i].as_slice());
                    let is_head = match r.fam {
                        Fam::Head => true,
                        _ => false,
                    };
                    if is_head {
                        self.head_keys.push(bytes(ks[i].as_slice()));
                    }
                    i += 1;
                }
                match next {
                    Some(t) => {
                        let prefix = bytes(self.cont_prefix.as_slice());
                        Next::List { prefix, continuation: Some(t) }
                    },
                    None => self.next_get1(0),
                }
            },
            Obs::ListErr { .. } => self.no_verdict(Reason::ListErr),
            _ => self.no_verdict(Reason::Protocol),
        }
    }

    /// Every head is read before the `s/` LIST is issued.
    fn next_get1(&mut self, i: usize) -> (n: Next)
        requires old(self).wf(), !(old(self).ph is Gc),
        ensures final(self).wf(),
    {
        if i < self.head_keys.len() {
            self.ph = Ph::Get1(i + 1);
            let k = bytes(self.head_keys[i].as_slice());
            self.get(k)
        } else {
            self.ph = Ph::List2;
            let prefix = pre(self.p.as_slice(), l_s().as_slice());
            self.list_first(prefix)
        }
    }

    /// Adds every name to the set the pass read.
    fn add_names(&mut self, names: Vec<Vec<u8>>)
        requires old(self).wf(), !(old(self).ph is Gc),
        ensures final(self).wf(), final(self).ph == old(self).ph,
    {
        let mut i: usize = 0;
        while i < names.len()
            invariant i <= names.len(), self.wf(), !(self.ph is Gc),
            decreases names.len() - i,
        {
            self.named.insert(bytes(names[i].as_slice()), ());
            i += 1;
        }
    }

    /// A root that cannot be read: held when the operator quarantined it, else the pass decides nothing.
    fn unreadable(&mut self, key: &[u8], why: Reason) -> Option<Reason>
        requires old(self).wf(), !(old(self).ph is Gc),
        ensures final(self).wf(), final(self).ph == old(self).ph,
    {
        if !self.quarantined(key) {
            return Some(why);
        }
        let r: Parsed = parse(self.p.as_slice(), self.d.as_slice(), key);
        if r.vol.a <= r.vol.b && r.vol.b <= key.len() {
            let vol = bytes(vstd::slice::slice_subrange(key, r.vol.a, r.vol.b));
            match r.fam {
                Fam::Head => self.holds.push(Hold { vol, inc: None }),
                Fam::Snap | Fam::Tomb => self.holds.push(Hold { vol, inc: Some(r.inc) }),
                _ => {},
            }
        }
        None
    }

    fn on_get1(&mut self, obs: Obs, i: usize) -> (n: Next)
        requires old(self).wf(), !(old(self).ph is Gc),
        ensures final(self).wf(),
    {
        match obs {
            Obs::Got { key, dec } => {
                if !same(key.as_slice(), self.req.as_slice()) {
                    return self.no_verdict(Reason::Protocol);
                }
                match dec {
                    Dec::Head { rec, names, spill } => {
                        let r: Parsed = parse(self.p.as_slice(), self.d.as_slice(), key.as_slice());
                        if r.vol.a <= r.vol.b && r.vol.b <= key.len() {
                            let vol = bytes(vstd::slice::slice_subrange(key.as_slice(), r.vol.a, r.vol.b));
                            self.heads.insert(vol, rec);
                            self.report.heads = sat(self.report.heads, 1);
                        }
                        self.add_names(names);
                        match spill {
                            // a head that names an `m/` is read in the same step (s9.6); only a DynamoDB pool has spills
                            Some(m) => if self.ddb { self.begin_spill(m, i) } else { self.no_verdict(Reason::Protocol) },
                            None => self.next_get1(i),
                        }
                    },
                    Dec::Undecodable => match self.unreadable(key.as_slice(), Reason::Undecodable) {
                        Some(r) => self.no_verdict(r),
                        None => self.next_get1(i),
                    },
                    _ => self.no_verdict(Reason::Protocol),
                }
            },
            // Listed, then gone: the volume was purged after the listing; it names nothing now.
            Obs::NotFound { key } => if same(key.as_slice(), self.req.as_slice()) { self.next_get1(i) } else { self.no_verdict(Reason::Protocol) },
            Obs::GetErr { key } => match self.unreadable(key.as_slice(), Reason::GetErr) {
                Some(r) => self.no_verdict(r),
                None => self.next_get1(i),
            },
            _ => self.no_verdict(Reason::Protocol),
        }
    }

    /// The `m/` the head at `head_keys[i - 1]` names is a root: named at once (whatever the reads answer, it is not deleted this pass), then read.
    fn begin_spill(&mut self, m: Vec<u8>, i: usize) -> (n: Next)
        requires old(self).wf(), !(old(self).ph is Gc),
        ensures final(self).wf(),
    {
        self.named.insert(bytes(m.as_slice()), ());
        self.spill_key = bytes(m.as_slice());
        self.spill_tried = 0;
        self.ph = Ph::Spill(i);
        self.get(m)
    }

    /// Phase 1, DynamoDB: the answer for the `m/` a head names. Read: its names are roots. 404: read the head again (s9.6). Any other failure:
    /// the pool has no verdict (the head names a spill nothing can read: s5.4).
    fn on_spill(&mut self, obs: Obs, i: usize) -> (n: Next)
        requires old(self).wf(), !(old(self).ph is Gc),
        ensures final(self).wf(),
    {
        match obs {
            Obs::Got { key, dec } => {
                if !same(key.as_slice(), self.req.as_slice()) {
                    return self.no_verdict(Reason::Protocol);
                }
                match dec {
                    Dec::Spill { names } => {
                        self.add_names(names);
                        self.next_get1(i)
                    },
                    Dec::Undecodable => self.no_verdict(Reason::Undecodable),
                    _ => self.no_verdict(Reason::Protocol),
                }
            },
            Obs::NotFound { key } => {
                if !same(key.as_slice(), self.req.as_slice()) || i == 0 || i > self.head_keys.len() {
                    return self.no_verdict(Reason::Protocol);
                }
                self.ph = Ph::Reread(i);
                let k = bytes(self.head_keys[i - 1].as_slice());
                self.get(k)
            },
            Obs::GetErr { .. } => self.no_verdict(Reason::GetErr),
            _ => self.no_verdict(Reason::Protocol),
        }
    }

    /// Phase 1, DynamoDB: the head read again after its `m/` answered 404. `ddb_meta::after_404` decides: the spill is lost only if this head STILL
    /// names it; a head that moved is followed (bounded); the rest is no verdict for this pass, never a loss.
    fn on_reread(&mut self, obs: Obs, i: usize) -> (n: Next)
        requires old(self).wf(), !(old(self).ph is Gc),
        ensures final(self).wf(),
    {
        match obs {
            Obs::Got { key, dec } => {
                if !same(key.as_slice(), self.req.as_slice()) {
                    return self.no_verdict(Reason::Protocol);
                }
                match dec {
                    Dec::Head { rec, names, spill } => {
                        let now = match &spill {
                            Some(m) => if same(m.as_slice(), self.spill_key.as_slice()) { HeadNow::NamesSame } else { HeadNow::NamesOther },
                            None => HeadNow::Inline,
                        };
                        match after_404(now, self.spill_tried) {
                            Spill::Lost => self.no_verdict(Reason::SpillLost),
                            Spill::Retry => self.no_verdict(Reason::SpillRetry),
                            Spill::Purged => self.next_get1(i),
                            Spill::Reread => {
                                self.spill_tried = if self.spill_tried < u32::MAX { self.spill_tried + 1 } else { self.spill_tried };
                                let r: Parsed = parse(self.p.as_slice(), self.d.as_slice(), key.as_slice());
                                if r.vol.a <= r.vol.b && r.vol.b <= key.len() {
                                    let vol = bytes(vstd::slice::slice_subrange(key.as_slice(), r.vol.a, r.vol.b));
                                    self.heads.insert(vol, rec);
                                }
                                self.add_names(names);
                                match spill {
                                    Some(m) => {
                                        let tried = self.spill_tried;
                                        let n = self.begin_spill(m, i);
                                        self.spill_tried = tried;
                                        n
                                    },
                                    None => self.next_get1(i),
                                }
                            },
                        }
                    },
                    Dec::Undecodable => self.no_verdict(Reason::Undecodable),
                    _ => self.no_verdict(Reason::Protocol),
                }
            },
            // the head is gone (purged): it names nothing now; what it named before stays named for this pass
            Obs::NotFound { key } => match after_404(HeadNow::Absent, self.spill_tried) {
                Spill::Purged => if same(key.as_slice(), self.req.as_slice()) { self.next_get1(i) } else { self.no_verdict(Reason::Protocol) },
                Spill::Lost => self.no_verdict(Reason::SpillLost),
                _ => self.no_verdict(Reason::SpillRetry),
            },
            Obs::GetErr { .. } => match after_404(HeadNow::Err, self.spill_tried) {
                Spill::Lost => self.no_verdict(Reason::SpillLost),
                _ => self.no_verdict(Reason::SpillRetry),
            },
            _ => self.no_verdict(Reason::Protocol),
        }
    }

    fn on_list2(&mut self, obs: Obs) -> (n: Next)
        requires old(self).wf(), !(old(self).ph is Gc),
        ensures final(self).wf(),
    {
        match obs {
            Obs::Page { prefix, keys, next } => {
                if !same(prefix.as_slice(), self.cont_prefix.as_slice()) {
                    return self.no_verdict(Reason::Protocol);
                }
                let mut i: usize = 0;
                while i < keys.len()
                    invariant i <= keys.len(), self.wf(), !(self.ph is Gc),
                    decreases keys.len() - i,
                {
                    let k = keys[i].key.as_slice();
                    let r: Parsed = parse(self.p.as_slice(), self.d.as_slice(), k);
                    match r.fam {
                        Fam::Snap => {
                            // `s/{h}/{vol}/{inc}/{seq}`: the incarnation's group is the key without `/{seq}` (21 bytes).
                            self.snap_keys.push(bytes(k));
                            self.snap_set.insert(bytes(k), ());
                            if k.len() >= 21 {
                                self.inc_groups.insert(bytes(vstd::slice::slice_subrange(k, 0, k.len() - 21)), ());
                            }
                            self.s_listed = sat(self.s_listed, 1);
                        },
                        Fam::Tomb => {
                            // `.../{seq}.tomb`: the group is the key without `/{seq}.tomb` (26 bytes), the snapshot's key without `.tomb`.
                            // Both deletion routes consume this same mature set. A create-only duplicate
                            // can still land after an earlier copy and its tomb have both been removed.
                            if crate::snapshot_owner::writes_settled(keys[i].age_secs) {
                                self.tomb_keys.push(bytes(k));
                                self.tomb_set.insert(bytes(k), ());
                            }
                            if k.len() >= 26 {
                                self.inc_groups.insert(bytes(vstd::slice::slice_subrange(k, 0, k.len() - 26)), ());
                            }
                            self.s_listed = sat(self.s_listed, 1);
                        },
                        Fam::IncTomb => {
                            // `.../{inc}.purged`: the group is the key without `.purged` (7 bytes).
                            if k.len() >= 7 && crate::snapshot_owner::writes_settled(keys[i].age_secs) {
                                self.inc_keys.push(bytes(k));
                                self.inc_set.insert(bytes(vstd::slice::slice_subrange(k, 0, k.len() - 7)), ());
                            }
                            self.s_listed = sat(self.s_listed, 1);
                        },
                        _ => {},
                    }
                    i += 1;
                }
                match next {
                    Some(t) => {
                        let prefix = bytes(self.cont_prefix.as_slice());
                        Next::List { prefix, continuation: Some(t) }
                    },
                    None => self.next_get2(0),
                }
            },
            Obs::ListErr { .. } => self.no_verdict(Reason::ListErr),
            _ => self.no_verdict(Reason::Protocol),
        }
    }

    fn next_get2(&mut self, i: usize) -> (n: Next)
        requires old(self).wf(), !(old(self).ph is Gc),
        ensures final(self).wf(),
    {
        if i < self.snap_keys.len() {
            self.ph = Ph::Get2(i + 1);
            let k = bytes(self.snap_keys[i].as_slice());
            self.get(k)
        } else {
            self.ph = Ph::List3;
            let prefix = pre(self.p.as_slice(), l_manifests().as_slice());
            self.list_first(prefix)
        }
    }

    fn on_get2(&mut self, obs: Obs, i: usize) -> (n: Next)
        requires old(self).wf(), !(old(self).ph is Gc),
        ensures final(self).wf(),
    {
        match obs {
            Obs::Got { key, dec } => {
                if !same(key.as_slice(), self.req.as_slice()) {
                    return self.no_verdict(Reason::Protocol);
                }
                match dec {
                    Dec::Snap { names } => {
                        if !cfg!(feature = "mut_pass_ignores_snapshots") {
                            self.add_names(names);
                        }
                        self.next_get2(i)
                    },
                    Dec::Undecodable => match self.unreadable(key.as_slice(), Reason::Undecodable) {
                        Some(r) => self.no_verdict(r),
                        None => self.next_get2(i),
                    },
                    _ => self.no_verdict(Reason::Protocol),
                }
            },
            // Listed, then removed by a collector whose pass ended before ours began (s9.4): a snapshot nothing can still copy.
            Obs::NotFound { key } => if same(key.as_slice(), self.req.as_slice()) { self.next_get2(i) } else { self.no_verdict(Reason::Protocol) },
            Obs::GetErr { key } => match self.unreadable(key.as_slice(), Reason::GetErr) {
                Some(r) => self.no_verdict(r),
                None => self.next_get2(i),
            },
            _ => self.no_verdict(Reason::Protocol),
        }
    }

    #[allow(clippy::match_like_matches_macro)] // verus! code: the form the proof needs
    fn on_list3(&mut self, obs: Obs) -> (n: Next)
        requires old(self).wf(), !(old(self).ph is Gc),
        ensures final(self).wf(),
    {
        match obs {
            Obs::Page { prefix, keys, next } => {
                let Some(ks) = self.page_keys(prefix.as_slice(), keys) else { return self.no_verdict(Reason::Protocol); };
                let mut i: usize = 0;
                while i < ks.len()
                    invariant i <= ks.len(), self.wf(), !(self.ph is Gc),
                    decreases ks.len() - i,
                {
                    let r: Parsed = parse(self.p.as_slice(), self.d.as_slice(), ks[i].as_slice());
                    let is_base = match r.fam {
                        Fam::Manifest => true,
                        _ => false,
                    };
                    if is_base {
                        self.base_keys.push(bytes(ks[i].as_slice()));
                    }
                    i += 1;
                }
                match next {
                    Some(t) => {
                        let prefix = bytes(self.cont_prefix.as_slice());
                        Next::List { prefix, continuation: Some(t) }
                    },
                    None => self.next_get3(0),
                }
            },
            Obs::ListErr { .. } => self.no_verdict(Reason::ListErr),
            _ => self.no_verdict(Reason::Protocol),
        }
    }

    fn next_get3(&mut self, i: usize) -> (n: Next)
        requires old(self).wf(), !(old(self).ph is Gc),
        ensures final(self).wf(),
    {
        if i < self.base_keys.len() {
            self.ph = Ph::Get3(i + 1);
            let k = bytes(self.base_keys[i].as_slice());
            self.get(k)
        } else {
            self.ph = Ph::OwnGet;
            let k = bytes(self.own.as_slice());
            self.get(k)
        }
    }

    fn on_get3(&mut self, obs: Obs, i: usize) -> (n: Next)
        requires old(self).wf(), !(old(self).ph is Gc),
        ensures final(self).wf(),
    {
        match obs {
            Obs::Got { key, dec } => {
                if !same(key.as_slice(), self.req.as_slice()) {
                    return self.no_verdict(Reason::Protocol);
                }
                match dec {
                    Dec::Base { names } => {
                        self.add_names(names);
                        self.next_get3(i)
                    },
                    Dec::Undecodable => match self.unreadable(key.as_slice(), Reason::Undecodable) {
                        Some(r) => self.no_verdict(r),
                        None => self.next_get3(i),
                    },
                    _ => self.no_verdict(Reason::Protocol),
                }
            },
            Obs::NotFound { key } => if same(key.as_slice(), self.req.as_slice()) { self.next_get3(i) } else { self.no_verdict(Reason::Protocol) },
            Obs::GetErr { key } => match self.unreadable(key.as_slice(), Reason::GetErr) {
                Some(r) => self.no_verdict(r),
                None => self.next_get3(i),
            },
            _ => self.no_verdict(Reason::Protocol),
        }
    }

    /// Phase 4: the own record stands (F5), then the open records are listed.
    #[allow(clippy::collapsible_match)] // verus! code: the form the proof needs
    fn on_own_get(&mut self, obs: Obs) -> (n: Next)
        requires old(self).wf(), !(old(self).ph is Gc),
        ensures final(self).wf(),
    {
        match obs {
            Obs::Got { key, dec } => match dec {
                Dec::Record => if same(key.as_slice(), self.req.as_slice()) {
                    self.rec_checked = true;
                    self.ph = Ph::ListRec;
                    let prefix = pre(self.p.as_slice(), l_gcpass().as_slice());
                    self.list_first(prefix)
                } else {
                    self.no_verdict(Reason::Protocol)
                },
                _ => self.no_verdict(Reason::Protocol),
            },
            Obs::NotFound { .. } => if cfg!(feature = "mut_pass_decides_without_own_record") {
                self.rec_checked = true;
                self.ph = Ph::ListRec;
                let prefix = pre(self.p.as_slice(), l_gcpass().as_slice());
                self.list_first(prefix)
            } else {
                self.no_verdict(Reason::OwnRecordLost)
            },
            Obs::GetErr { .. } => self.no_verdict(Reason::OwnRecordLost),
            _ => self.no_verdict(Reason::Protocol),
        }
    }

    fn on_list_rec(&mut self, obs: Obs) -> (n: Next)
        requires old(self).wf(), old(self).ph is ListRec,
        ensures final(self).wf(), final(self).licensed(&n),
    {
        match obs {
            Obs::Page { prefix, keys, next } => {
                let Some(ks) = self.page_keys(prefix.as_slice(), keys) else { return self.no_verdict(Reason::Protocol); };
                let mut i: usize = 0;
                while i < ks.len()
                    invariant i <= ks.len(), self.wf(), self.ph is ListRec,
                    decreases ks.len() - i,
                {
                    self.rec_keys.push(bytes(ks[i].as_slice()));
                    self.rec_now.insert(bytes(ks[i].as_slice()), ());
                    i += 1;
                }
                match next {
                    Some(t) => {
                        let prefix = bytes(self.cont_prefix.as_slice());
                        Next::List { prefix, continuation: Some(t) }
                    },
                    None => self.decide(),
                }
            },
            Obs::ListErr { .. } => self.no_verdict(Reason::ListErr),
            _ => self.no_verdict(Reason::Protocol),
        }
    }

    /// The two-pass margin is met for `k`: off, or `k` was dead in the last complete pass.
    fn margin_met(&self, k: &[u8]) -> (r: bool)
        requires self.prev.wf(),
        ensures r == margin_f(self.margin, self.prev, k@),
    {
        #[cfg(not(feature = "mut_pack_margin_never_goes"))]
        { match self.margin { Margin::On => self.prev.contains(k), #[cfg(feature = "gc_one_pass")] Margin::Off => true } }
        #[cfg(feature = "mut_pack_margin_never_goes")]
        { match self.margin { Margin::On => false, #[cfg(feature = "gc_one_pass")] Margin::Off => true } }
    }

    /// A candidate's volume and incarnation are held by an operator quarantine.
    fn held(&self, vol: &[u8], inc: u128) -> (r: bool) {
        let mut i: usize = 0;
        while i < self.holds.len()
            invariant i <= self.holds.len(),
            decreases self.holds.len() - i,
        {
            let h = &self.holds[i];
            if same(h.vol.as_slice(), vol) {
                match h.inc {
                    None => return true,
                    Some(x) => if x == inc { return true; },
                }
            }
            i += 1;
        }
        false
    }

    /// Phase 4, the decision: the deletes of every stage are chosen here, over the sets this pass read.
    fn decide(&mut self) -> (n: Next)
        requires old(self).wf(), !(old(self).ph is Gc), old(self).rec_checked,
        ensures final(self).wf(), final(self).licensed(&n),
    {
        // Total-wipe guard (D24): no actual head, yet packs or snapshots. A retired key is listed but reads absent.
        if total_wipe(self.report.heads, self.cands.len(), self.s_listed, self.pool_drained) {
            return self.no_verdict(Reason::TotalWipe);
        }
        self.decide_packs();
        self.decide_snapshots()
    }

    /// Packs and spills: dead over the names this pass read and the heads it read, and not held by an operator quarantine.
    #[allow(clippy::manual_map)] // verus! code: the form the proof needs
    fn decide_packs(&mut self)
        requires old(self).wf(), !(old(self).ph is Gc),
        ensures
            final(self).wf(),
            sets_eq(*old(self), *final(self)),
            final(self).ph == old(self).ph,
            final(self).rec_checked == old(self).rec_checked,
            forall|i: int| 0 <= i < final(self).del_packs@.len() ==> final(self).dead_ok(#[trigger] final(self).del_packs@[i]@),
    {
        let ghost g0 = *self;
        self.del_packs = Vec::new();
        let mut pend: usize = 0;
        let mut pend_bytes: u64 = 0;
        let mut i: usize = 0;
        while i < self.cands.len()
            invariant
                i <= self.cands.len(),
                self.wf(),
                sets_eq(g0, *self),
                self.ph == g0.ph,
                self.rec_checked == g0.rec_checked,
                !(g0.ph is Gc),
                forall|a: int| 0 <= a < self.del_packs@.len() ==> self.dead_ok(#[trigger] self.del_packs@[a]@),
            decreases self.cands.len() - i,
        {
            let k = self.cands[i].as_slice();
            let r: Parsed = parse(self.p.as_slice(), self.d.as_slice(), k);
            if r.vol.a <= r.vol.b && r.vol.b <= k.len() {
                let vol = vstd::slice::slice_subrange(k, r.vol.a, r.vol.b);
                let px = PackX { fam: r.fam, vol, inc: r.inc, tok: r.tok, seq: r.seq };
                let named = !cfg!(feature = "mut_dead_ignores_named") && self.named.contains(k);
                let hx = match self.heads.get(vol) {
                    Some(h) => Some(HeadX { vol, inc: h.inc, tok: h.tok, published: h.published }),
                    None => None,
                };
                let dead = dead_exec(px, named, hx);
                if dead && !self.held(vol, r.inc) {
                    self.dead_now.insert(bytes(k), ());
                }
                if dead && !self.held(vol, r.inc) && (cfg!(feature = "mut_pass_margin_ignored") || self.margin_met(k)) {
                    proof {
                        let kk = crate::key_grammar::key_of(self.p@, self.d@, k@);
                        assert(kk.vol =~= vol@);
                        assert(kk.fam == r.fam && kk.inc == r.inc as int && kk.tok == r.tok as int && kk.seq == r.seq as int);
                        assert(self.dead_ok(k@));
                    }
                    let kb = bytes(k);
                    self.del_packs.push(kb);
                } else if !named {
                    // Unnamed by every root, yet not deleted by this pass: pending (s4.6).
                    pend = sat(pend, 1);
                    let sz = self.cand_bytes[i];
                    pend_bytes = if pend_bytes > u64::MAX - sz { u64::MAX } else { pend_bytes + sz };
                }
            }
            i += 1;
        }
        self.report.pending_unnamed = pend;
        self.report.pending_unnamed_bytes = pend_bytes;
    }

    /// Snapshots (s9.4), orphan tombs and incarnation tombs; the delete stages begin.
    fn decide_snapshots(&mut self) -> (n: Next)
        requires old(self).wf(), !(old(self).ph is Gc), old(self).rec_checked,
            forall|i: int| 0 <= i < old(self).del_packs@.len() ==> old(self).dead_ok(#[trigger] old(self).del_packs@[i]@),
        ensures final(self).wf(), final(self).licensed(&n),
    {
        self.del_snaps = Vec::new();
        self.del_tombs = Vec::new();
        self.del_incs = Vec::new();
        self.snaps_gone = Vec::new();
        self.chunk_at = 0;
        self.snap_sent = 0;
        self.snap_pass();
        self.tomb_pass();
        self.inc_pass();
        self.ph = Ph::Gc(0, 0);
        self.gc_next()
    }

    /// The snapshots to remove now (persistent, and no record open when first seen so is open still) and the ones to watch.
    #[allow(clippy::manual_map)] // verus! code: the form the proof needs
    fn snap_pass(&mut self)
        requires old(self).wf(), !(old(self).ph is Gc), old(self).del_snaps@.len() == 0,
        ensures
            final(self).wf(),
            sets_eq(*old(self), *final(self)),
            final(self).ph == old(self).ph,
            final(self).rec_checked == old(self).rec_checked,
            final(self).del_packs == old(self).del_packs,
            final(self).del_tombs == old(self).del_tombs,
            final(self).del_incs == old(self).del_incs,
            final(self).snaps_gone == old(self).snaps_gone,
            final(self).chunk_at == old(self).chunk_at,
            final(self).snap_sent == old(self).snap_sent,
            forall|i: int| 0 <= i < final(self).del_snaps@.len() ==> final(self).snap_ok(#[trigger] final(self).del_snaps@[i]@),
    {
        let ghost g0 = *self;
        let mut agen: Option<usize> = None;
        let mut i: usize = 0;
        while i < self.snap_keys.len()
            invariant
                i <= self.snap_keys.len(),
                self.wf(),
                sets_eq(g0, *self),
                self.ph == g0.ph,
                self.rec_checked == g0.rec_checked,
                !(g0.ph is Gc),
                self.del_packs == g0.del_packs,
                self.del_tombs == g0.del_tombs,
                self.del_incs == g0.del_incs,
                self.snaps_gone == g0.snaps_gone,
                self.chunk_at == g0.chunk_at,
                self.snap_sent == g0.snap_sent,
                self.rec_keys == g0.rec_keys,
                forall|a: int| 0 <= a < self.del_snaps@.len() ==> self.snap_ok(#[trigger] self.del_snaps@[a]@),
                match agen { Some(g) => g < self.a_gens@.len(), None => true },
            decreases self.snap_keys.len() - i,
        {
            let k = self.snap_keys[i].as_slice();
            let mut tomb = bytes(k);
            tomb.extend_from_slice(l_tomb().as_slice());
            let by_tomb = self.tomb_set.contains(tomb.as_slice());
            let by_inc = k.len() >= 21 && self.inc_set.contains(vstd::slice::slice_subrange(k, 0, k.len() - 21));
            if by_tomb || by_inc || cfg!(feature = "mut_snapshot_removed_untombed") {
                proof {
                    assert(tomb@ == k@ + tomb_lit());
                    assert(self.persistent(k@));
                }
                let known: Option<usize> = match self.a_gen.get(k) {
                    Some(g) => Some(*g),
                    None => None,
                };
                match known {
                    Some(g) => {
                        // Removable only if none of the records open when S was first seen persistent is open now.
                        let mut open = false;
                        if g < self.a_gens.len() {
                            let mut j: usize = 0;
                            while j < self.a_gens[g].len()
                                invariant
                                    j <= self.a_gens@[g as int]@.len(),
                                    g < self.a_gens@.len(),
                                    self.wf(),
                                    self.a_gen.has(k@) && self.a_gen.val(k@) == g,
                                    !open ==> forall|c: int| 0 <= c < j ==> !self.rec_now.has(#[trigger] self.a_gens@[g as int]@[c]@),
                                decreases self.a_gens@[g as int]@.len() - j,
                            {
                                if !cfg!(feature = "mut_snapshot_removed_while_record_open") && self.rec_now.contains(self.a_gens[g][j].as_slice()) {
                                    open = true;
                                }
                                j += 1;
                            }
                        } else {
                            open = true;
                        }
                        if open {
                            self.report.snapshots_waiting = sat(self.report.snapshots_waiting, 1);
                        } else {
                            self.del_snaps.push(bytes(k));
                        }
                    },
                    None => {
                        // First seen persistent: remember the records open now (their end is the earliest removal).
                        let g = match agen {
                            Some(g) => g,
                            None => {
                                let g = self.a_gens.len();
                                self.a_gens.push(bytes_vec(&self.rec_keys));
                                agen = Some(g);
                                g
                            },
                        };
                        self.a_gen.insert(bytes(k), g);
                        self.report.snapshots_waiting = sat(self.report.snapshots_waiting, 1);
                    },
                }
            }
            i += 1;
        }
    }

    /// A tomb whose snapshot is not in this listing is an orphan.
    fn tomb_pass(&mut self)
        requires old(self).wf(), !(old(self).ph is Gc), old(self).del_tombs@.len() == 0,
        ensures
            final(self).wf(),
            sets_eq(*old(self), *final(self)),
            final(self).ph == old(self).ph,
            final(self).rec_checked == old(self).rec_checked,
            final(self).del_packs == old(self).del_packs,
            final(self).del_snaps == old(self).del_snaps,
            final(self).del_incs == old(self).del_incs,
            final(self).snaps_gone == old(self).snaps_gone,
            final(self).chunk_at == old(self).chunk_at,
            final(self).snap_sent == old(self).snap_sent,
            final(self).a_gen == old(self).a_gen,
            final(self).a_gens == old(self).a_gens,
            forall|i: int| 0 <= i < final(self).del_tombs@.len() ==> final(self).tomb_ok(#[trigger] final(self).del_tombs@[i]@),
    {
        let ghost g0 = *self;
        let mut t: usize = 0;
        while t < self.tomb_keys.len()
            invariant
                t <= self.tomb_keys.len(),
                self.wf(),
                sets_eq(g0, *self),
                self.ph == g0.ph,
                self.rec_checked == g0.rec_checked,
                !(g0.ph is Gc),
                self.del_packs == g0.del_packs,
                self.del_snaps == g0.del_snaps,
                self.del_incs == g0.del_incs,
                self.snaps_gone == g0.snaps_gone,
                self.chunk_at == g0.chunk_at,
                self.snap_sent == g0.snap_sent,
                self.a_gen == g0.a_gen,
                self.a_gens == g0.a_gens,
                forall|a: int| 0 <= a < self.del_tombs@.len() ==> self.tomb_ok(#[trigger] self.del_tombs@[a]@),
            decreases self.tomb_keys.len() - t,
        {
            let k = self.tomb_keys[t].as_slice();
            if k.len() >= 5 {
                let snap = vstd::slice::slice_subrange(k, 0, k.len() - 5);
                if cfg!(feature = "mut_tomb_before_object") || !self.snap_set.contains(snap) {
                    self.del_tombs.push(bytes(k));
                }
            }
            t += 1;
        }
    }

    /// An incarnation tomb with no key of its incarnation in this listing.
    fn inc_pass(&mut self)
        requires old(self).wf(), !(old(self).ph is Gc), old(self).del_incs@.len() == 0,
        ensures
            final(self).wf(),
            sets_eq(*old(self), *final(self)),
            final(self).ph == old(self).ph,
            final(self).rec_checked == old(self).rec_checked,
            final(self).del_packs == old(self).del_packs,
            final(self).del_snaps == old(self).del_snaps,
            final(self).del_tombs == old(self).del_tombs,
            final(self).snaps_gone == old(self).snaps_gone,
            final(self).chunk_at == old(self).chunk_at,
            final(self).snap_sent == old(self).snap_sent,
            final(self).a_gen == old(self).a_gen,
            final(self).a_gens == old(self).a_gens,
            forall|i: int| 0 <= i < final(self).del_incs@.len() ==> final(self).inc_ok(#[trigger] final(self).del_incs@[i]@),
    {
        let ghost g0 = *self;
        let mut u: usize = 0;
        while u < self.inc_keys.len()
            invariant
                u <= self.inc_keys.len(),
                self.wf(),
                sets_eq(g0, *self),
                self.ph == g0.ph,
                self.rec_checked == g0.rec_checked,
                !(g0.ph is Gc),
                self.del_packs == g0.del_packs,
                self.del_snaps == g0.del_snaps,
                self.del_tombs == g0.del_tombs,
                self.snaps_gone == g0.snaps_gone,
                self.chunk_at == g0.chunk_at,
                self.snap_sent == g0.snap_sent,
                self.a_gen == g0.a_gen,
                self.a_gens == g0.a_gens,
                forall|a: int| 0 <= a < self.del_incs@.len() ==> self.inc_ok(#[trigger] self.del_incs@[a]@),
            decreases self.inc_keys.len() - u,
        {
            let k = self.inc_keys[u].as_slice();
            if k.len() >= 7 && (cfg!(feature = "mut_inc_tomb_with_snapshots_left") || !self.inc_groups.contains(vstd::slice::slice_subrange(k, 0, k.len() - 7))) {
                self.del_incs.push(bytes(k));
            }
            u += 1;
        }
    }

    /// The tombs of the snapshots the store confirmed removed: only after their objects are gone (object first, then tomb).
    fn add_gone_tombs(&mut self)
        requires old(self).wf(), old(self).ph is Gc,
        ensures final(self).wf(), final(self).ph == old(self).ph,
    {
        let mut k: usize = 0;
        while k < self.snaps_gone.len()
            invariant k <= self.snaps_gone.len(), self.wf(), self.ph is Gc,
            decreases self.snaps_gone.len() - k,
        {
            proof { assert(self.snaps_gone@[k as int] < self.del_snaps@.len()); }
            let at = self.snaps_gone[k];
            let mut tomb = bytes(self.del_snaps[at].as_slice());
            tomb.extend_from_slice(l_tomb().as_slice());
            if self.tomb_set.contains(tomb.as_slice()) {
                let ghost tm = tomb@;
                let ghost dt = self.del_tombs@;
                let ghost g0 = *self;
                self.del_tombs.push(tomb);
                proof {
                    assert(self.del_tombs@.len() == dt.len() + 1);
                    assert(self.del_tombs@[dt.len() as int]@ == tm);
                    assert(tm == self.del_snaps@[at as int]@ + tomb_lit());
                    assert(tm.len() >= 5);
                    assert(tomb_f(self.snap_set, self.snaps_gone@, self.del_snaps@, tm)) by {
                        assert(0 <= k as int && (k as int) < self.snaps_gone@.len());
                        assert(self.snaps_gone@[k as int] == at);
                        assert(self.del_snaps@[self.snaps_gone@[k as int] as int]@ + tomb_lit() == tm);
                    }
                    assert forall|a: int| 0 <= a < self.del_tombs@.len() implies tomb_f(self.snap_set, self.snaps_gone@, self.del_snaps@, #[trigger] self.del_tombs@[a]@) by {
                        if a < dt.len() { assert(self.del_tombs@[a] == dt[a]); assert(g0.del_tombs@[a]@ == self.del_tombs@[a]@); }
                    }
                }
            }
            k += 1;
        }
    }

    /// The snapshots whose object the store confirmed gone (their tombs may follow).
    #[allow(unused_variables)] // verus! code: the form the proof needs
    #[allow(clippy::ptr_arg)] // verus! code: the form the proof needs
    fn note_gone(&mut self, failed: &Vec<Vec<u8>>)
        requires old(self).wf(), old(self).ph is Gc,
        ensures final(self).wf(), final(self).ph == old(self).ph,
    {
        let ghost ss = self.snap_sent;
        let ghost ca = self.chunk_at;
        let mut k: usize = 0;
        while k < self.snap_sent
            invariant k <= self.snap_sent, self.wf(), self.ph is Gc, self.snap_sent == ss, self.chunk_at == ca,
            decreases self.snap_sent - k,
        {
            let dl = self.del_snaps.len();
            proof { assert(self.del_inv()); assert(dl == self.del_snaps@.len()); assert(self.chunk_at + k < dl); }
            let at = self.chunk_at + k;
            let mut bad = false;
            let mut f: usize = 0;
            while f < failed.len()
                invariant f <= failed.len(), at < self.del_snaps.len(),
                decreases failed.len() - f,
            {
                if same(failed[f].as_slice(), self.del_snaps[at].as_slice()) {
                    bad = true;
                }
                f += 1;
            }
            if !bad {
                let ghost g0 = *self;
                let ghost sg = self.snaps_gone@;
                self.snaps_gone.push(at);
                proof {
                    assert(self.snaps_gone@.len() == sg.len() + 1);
                    assert forall|j: int| 0 <= j < self.snaps_gone@.len() implies #[trigger] self.snaps_gone@[j] < self.del_snaps@.len() by {
                        if j < sg.len() { assert(self.snaps_gone@[j] == sg[j]); assert(g0.snaps_gone@[j] < g0.del_snaps@.len()); }
                    }
                    assert forall|i: int| 0 <= i < self.del_tombs@.len() implies tomb_f(self.snap_set, self.snaps_gone@, self.del_snaps@, #[trigger] self.del_tombs@[i]@) by {
                        let t = self.del_tombs@[i]@;
                        assert(g0.del_tombs@[i]@ == t);
                        if exists|j: int| 0 <= j < sg.len() && sg[j] < self.del_snaps@.len() && #[trigger] self.del_snaps@[sg[j] as int]@ + tomb_lit() == t {
                            let j = choose|j: int| 0 <= j < sg.len() && sg[j] < self.del_snaps@.len() && #[trigger] self.del_snaps@[sg[j] as int]@ + tomb_lit() == t;
                            assert(self.snaps_gone@[j] == sg[j]);
                        }
                    }
                }
            }
            k += 1;
        }
    }

    /// The next bulk delete of the current stage, or the next stage, or the end of the pass.
    #[allow(clippy::vec_init_then_push)] // verus! code: the form the proof needs
    fn gc_next(&mut self) -> (n: Next)
        requires old(self).wf(), old(self).ph is Gc,
        ensures final(self).wf(), final(self).licensed(&n),
    {
        let mut fuel: usize = 6;
        while fuel > 0
            invariant fuel <= 6, self.wf(), self.ph is Gc,
            decreases fuel,
        {
            fuel -= 1;
            let (st, i) = match self.ph {
                Ph::Gc(st, i) => (st, i),
                _ => return self.no_verdict(Reason::Protocol),
            };
            if st == 0 {
                if i < self.del_packs.len() {
                    let keys = chunk(&self.del_packs, i);
                    self.ph = Ph::Gc(0, i + keys.len());
                    self.last_sent = keys.len();
                    proof {
                        assert forall|a: int| 0 <= a < keys@.len() implies self.dead_ok(#[trigger] keys@[a]@) by {
                            assert(keys@[a]@ == self.del_packs@[i as int + a]@);
                        }
                    }
                    return Next::Delete { kind: DelKind::Pack, keys };
                }
                self.ph = Ph::Gc(1, 0);
            } else if st == 1 {
                if i < self.del_snaps.len() {
                    let keys = chunk(&self.del_snaps, i);
                    self.ph = Ph::Gc(1, i + keys.len());
                    self.last_sent = keys.len();
                    self.chunk_at = i;
                    self.snap_sent = keys.len();
                    proof {
                        assert forall|a: int| 0 <= a < keys@.len() implies self.snap_ok(#[trigger] keys@[a]@) by {
                            assert(keys@[a]@ == self.del_snaps@[i as int + a]@);
                        }
                    }
                    return Next::Delete { kind: DelKind::Snapshot, keys };
                }
                self.add_gone_tombs();
                self.ph = Ph::Gc(2, 0);
            } else if st == 2 {
                if i < self.del_tombs.len() {
                    let keys = chunk(&self.del_tombs, i);
                    self.ph = Ph::Gc(2, i + keys.len());
                    self.last_sent = keys.len();
                    proof {
                        assert forall|a: int| 0 <= a < keys@.len() implies self.tomb_ok(#[trigger] keys@[a]@) by {
                            assert(keys@[a]@ == self.del_tombs@[i as int + a]@);
                        }
                    }
                    return Next::Delete { kind: DelKind::Tomb, keys };
                }
                self.ph = Ph::Gc(3, 0);
            } else if st == 3 {
                if i < self.del_incs.len() {
                    let keys = chunk(&self.del_incs, i);
                    self.ph = Ph::Gc(3, i + keys.len());
                    self.last_sent = keys.len();
                    proof {
                        assert forall|a: int| 0 <= a < keys@.len() implies self.inc_ok(#[trigger] keys@[a]@) by {
                            assert(keys@[a]@ == self.del_incs@[i as int + a]@);
                        }
                    }
                    return Next::Delete { kind: DelKind::IncTomb, keys };
                }
                self.ph = Ph::DelRec;
                let k = bytes(self.own.as_slice());
                let mut keys: Vec<Vec<u8>> = Vec::new();
                keys.push(k);
                return Next::Delete { kind: DelKind::Record, keys };
            } else {
                return self.no_verdict(Reason::Protocol);
            }
        }
        self.no_verdict(Reason::Protocol)
    }

    #[allow(clippy::implicit_saturating_sub)] // verus! code: the form the proof needs
    fn on_deleted(&mut self, obs: Obs, st: u8) -> (n: Next)
        requires old(self).wf(), old(self).ph is Gc,
        ensures final(self).wf(), final(self).licensed(&n),
    {
        proof { assert(self.del_inv()); }
        match obs {
            Obs::Deleted { failed } => {
                let n_failed = failed.len();
                proof { assert(self.del_inv()); }
                let ghost g0 = *self;
                let mut r0 = self.report;
                r0.delete_failed = sat(r0.delete_failed, n_failed);
                self.report = r0;
                proof {
                    del_inv_frame(g0, *self);
                    assert(self.wf());
                }
                // How many keys the delete that just answered held.
                let sent = self.last_sent;
                let ok = if sent >= n_failed { sent - n_failed } else { 0 };
                if st == 0 {
                    self.report.packs_deleted = sat(self.report.packs_deleted, ok);
                } else if st == 1 {
                    self.report.snapshots_removed = sat(self.report.snapshots_removed, ok);
                    self.note_gone(&failed);
                } else if st == 2 {
                    self.report.tombs_removed = sat(self.report.tombs_removed, ok);
                } else {
                    self.report.inc_tombs_removed = sat(self.report.inc_tombs_removed, ok);
                }
                self.gc_next()
            },
            _ => self.no_verdict(Reason::Protocol),
        }
    }

    fn on_del_rec(&mut self, obs: Obs) -> (n: Next)
        requires old(self).wf(), !(old(self).ph is Gc),
        ensures final(self).wf(), (obs is Deleted) ==> (forall|k: Seq<u8>| final(self).prev.has(k) == old(self).dead_now.has(k)),
    {
        match obs {
            Obs::Deleted { failed } => {
                self.report.delete_failed = sat(self.report.delete_failed, failed.len());
                self.rec_attempted = false;
                // A complete pass: what it found dead is what the next pass must also find dead (s5.2).
                self.prev = KeyMap::new(1);
                std::mem::swap(&mut self.prev, &mut self.dead_now);
                self.ph = Ph::Done;
                Next::Done { report: self.report }
            },
            _ => self.no_verdict(Reason::Protocol),
        }
    }
}

/// The collector's one entry for production and the models (s9.4, row 5.6): feed the store's answer (or `Start`), get the next request. A snapshot
/// object is named for removal only in `snap_pass`, and only when `persistent` (its tomb or its incarnation's tomb is in this pass's `s/` listing)
/// and no record open when it was first seen so is open now (`snap_ok`, the `A(S)` rule); its tomb follows the object (`tomb_ok`). Until its tomb
/// exists a snapshot's objects are live: `snap_pass` never reaches the untombed ones.
pub fn step(gc: &mut Gc, obs: Obs) -> (n: Next)
    requires old(gc).wf(),
    ensures final(gc).wf(),
{
    gc.step(obs)
}

/// A copy of a list of keys.
#[allow(clippy::ptr_arg)] // verus! code: the form the proof needs
fn bytes_vec(v: &Vec<Vec<u8>>) -> (r: Vec<Vec<u8>>)
    ensures r.len() == v.len(), forall|a: int| 0 <= a < r.len() ==> #[trigger] r@[a]@ == v@[a]@,
{
    let mut r: Vec<Vec<u8>> = Vec::new();
    let mut i: usize = 0;
    while i < v.len()
        invariant i <= v.len(), r.len() == i, forall|a: int| 0 <= a < i ==> r@[a]@ == v@[a]@,
        decreases v.len() - i,
    {
        r.push(bytes(v[i].as_slice()));
        i += 1;
    }
    r
}

} // verus!

#[cfg(feature = "gc_one_pass")]
impl Gc {
    /// A collector with the margin off: one complete pass licenses a delete (the rule s5.2 forbids until M3 is green with the one-pass feature).
    /// Models and kernel tests only: production's `Gc::new` has the margin on and there is no way to turn it off.
    pub fn new_one_pass(p: &[u8], d: &[u8], collector: &[u8], boot: u128) -> Gc {
        let mut g = Gc::new(p, d, collector, boot);
        g.margin = Margin::Off;
        g
    }
}
