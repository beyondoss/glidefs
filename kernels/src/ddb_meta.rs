//! The DynamoDB metadata backend's decisions (DESIGN-v5.1 s9.6, s10, D18, D21, D22 CE-H/CE-I/CE-J, CE-D1), pure and proven with Verus. The production
//! backend (`glidefs::metastore::dynamo`) calls every function here; it builds requests, performs I/O and holds a cache, and decides nothing else.
//!
//! * [`cond`] / [`thm_a_conditional_write_names_version_and_incarnation`]: the condition each write names. A create is `attribute_not_exists(pk)`; a
//!   conditional put or delete names the version AND the incarnation (D18: a purge and re-create restarts `ver` at 1 under a new `inc`, so a
//!   stale `(ver, inc)` of the old incarnation must be refused). Liveness partner [`thm_a_write_at_the_current_version_is_not_refused_by_its_condition`]:
//!   the condition of a conditional write is exactly the pair the item holds, so a writer at the current `(ver, inc)` passes it.
//! * [`answer`]: DynamoDB's reply read as a `metastore_reply::Answer`. A table that is gone, a throttle, a 5xx, a transport error are `Other`
//!   (ambiguous); only a definite answer is a reply ([`thm_a_missing_table_is_never_a_reply`]). A refused condition that returned the old item
//!   (`ReturnValuesOnConditionCheckFailure=ALL_OLD`) says whether the key stands, so no re-read is needed.
//! * [`fits`]: every value limit is per backend (C13): the item (key, value and the attributes the backend adds) is at most 400 KB
//!   ([`thm_a_fitting_value_makes_an_item_within_the_limit`]; liveness partner: a value of [`MAX_VALUE`] with the longest key fits).
//! * [`pair_verdict`] (CE-H, CE-I, D21 DIS-1): the pairing check. `Paired` only when both sentinel copies exist, name this backend, carry the same
//!   `E`, and name the table's CURRENT TableId (a restore is a new table with a new TableId). An unreadable input is `Unknown` (retry), never
//!   `Unpaired`, so a flaky read never latches the fleet ([`thm_an_unreadable_check_is_waited_out`], the liveness partner;
//!   [`thm_matching_sentinels_pair`]). [`pair_plan`]: the first pairing is an explicit act and only over an EMPTY head store (CE-I).
//! * [`Gate`] (CE-D1, closure): see the type. A grant of an existing head needs a TableId validation that BEGAN after the grant was asked for.
//! * [`table_verdict`]: the DynamoDB clauses of the startup probe (K11): the table is ACTIVE, TTL is disabled (D4: no TTL roots), deletion
//!   protection is on (a same-name restore must be a deliberate act, CE-D1).
//! * [`after_404`] (s9.6, CE-J): an `m/` that a head names answers 404; the head is re-read and the spill is LOST only if the current head still
//!   names it ([`thm_a_missing_spill_is_lost_only_if_the_current_head_names_it`]); a bounded number of re-reads, then `Retry`, never `Lost`.
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red): `mut_ddb_condition_drops_inc` (red on
//! `thm_a_conditional_write_names_version_and_incarnation`), `mut_ddb_table_missing_is_absent` (`thm_a_missing_table_is_never_a_reply`),
//! `mut_ddb_limit_ignores_key` (`thm_a_fitting_value_makes_an_item_within_the_limit`), `mut_pair_ignores_table_identity` and `mut_pair_ignores_backend`
//! (`thm_paired_means_this_table_and_this_backend`), `mut_gate_reuses_stale_validation` (`thm_a_grant_follows_a_validation_begun_after_the_ask`),
//! `mut_ddb_probe_skips_ttl` and `mut_ddb_probe_skips_protection` (`thm_a_passing_table_has_no_ttl_and_is_protected`), `mut_m404_is_lineage_lost`
//! (`thm_a_missing_spill_is_lost_only_if_the_current_head_names_it`), `mut_pair_completes_foreign`, `mut_pair_item_first` (`pair_plan`'s postconditions), `mut_repair_over_s3_heads` (`repair_plan`'s), `mut_start_ignores_s3_heads` (`start_verdict`'s).

use crate::metastore_reply::{Answer, Call};
use vstd::prelude::*;

verus! {

// ---- the condition of a write (D18) ----

/// The attributes a write's `ConditionExpression` names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WriteCond {
    /// `attribute_not_exists(pk)`.
    pub absent: bool,
    /// `ver = :v`.
    pub ver: bool,
    /// `inc = :inc`.
    pub inc: bool,
}

#[cfg(not(feature = "mut_ddb_condition_drops_inc"))]
pub open spec fn cond_spec(c: Call) -> WriteCond {
    match c {
        Call::Create => WriteCond { absent: true, ver: false, inc: false },
        Call::PutIf | Call::DeleteIf => WriteCond { absent: false, ver: true, inc: true },
    }
}

#[cfg(feature = "mut_ddb_condition_drops_inc")]
pub open spec fn cond_spec(c: Call) -> WriteCond {
    match c {
        Call::Create => WriteCond { absent: true, ver: false, inc: false },
        Call::PutIf | Call::DeleteIf => WriteCond { absent: false, ver: true, inc: false },
    }
}

pub fn cond(c: Call) -> (w: WriteCond)
    ensures
        w == cond_spec(c),
{
    match c {
        Call::Create => WriteCond { absent: true, ver: false, inc: false },
        Call::PutIf | Call::DeleteIf => {
            #[cfg(not(feature = "mut_ddb_condition_drops_inc"))]
            { WriteCond { absent: false, ver: true, inc: true } }
            #[cfg(feature = "mut_ddb_condition_drops_inc")]
            { WriteCond { absent: false, ver: true, inc: false } }
        },
    }
}

/// D18: a conditional write is refused unless BOTH the version and the incarnation match; a create names only absence.
pub proof fn thm_a_conditional_write_names_version_and_incarnation(c: Call)
    ensures
        c != Call::Create ==> cond_spec(c).ver && cond_spec(c).inc && !cond_spec(c).absent,
        c == Call::Create ==> cond_spec(c).absent && !cond_spec(c).ver && !cond_spec(c).inc,
{
}

/// Whether a conditional write named by `w` is accepted against an item at `(ver, inc)` when the writer holds `(wver, winc)`.
pub open spec fn accepts(w: WriteCond, item_ver: u64, item_inc: u128, wver: u64, winc: u128) -> bool {
    (!w.ver || item_ver == wver) && (!w.inc || item_inc == winc)
}

/// Liveness partner: a writer at the item's current `(ver, inc)` is never refused by its own condition.
pub proof fn thm_a_write_at_the_current_version_is_not_refused_by_its_condition(c: Call, ver: u64, inc: u128)
    requires
        c != Call::Create,
    ensures
        accepts(cond_spec(c), ver, inc, ver, inc),
{
}

// ---- the reply ----

/// What DynamoDB said.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Resp {
    /// 200.
    Ok,
    /// `ConditionalCheckFailedException`; `old_present`: the reply carried the old item (`ALL_OLD`), so the key stands.
    CondFailed { old_present: bool },
    /// `ResourceNotFoundException`: the table is gone or not ACTIVE (CE-D1 evidence; the caller poisons its pairing).
    TableMissing,
    /// A throttle, a 5xx, a timeout, a transport error, anything else.
    Other,
}

#[cfg(not(feature = "mut_ddb_table_missing_is_absent"))]
pub open spec fn answer_spec(c: Call, r: Resp) -> Answer {
    match r {
        Resp::Ok => Answer::Applied,
        Resp::CondFailed { old_present } => if old_present { Answer::ConditionFailed } else { Answer::Absent },
        Resp::TableMissing => Answer::Other,
        Resp::Other => Answer::Other,
    }
}

#[cfg(feature = "mut_ddb_table_missing_is_absent")]
pub open spec fn answer_spec(c: Call, r: Resp) -> Answer {
    match r {
        Resp::Ok => Answer::Applied,
        Resp::CondFailed { old_present } => if old_present { Answer::ConditionFailed } else { Answer::Absent },
        Resp::TableMissing => Answer::Absent,
        Resp::Other => Answer::Other,
    }
}

#[allow(unused_variables)] // verus! code: the form the proof needs
pub fn answer(c: Call, r: Resp) -> (a: Answer)
    ensures
        a == answer_spec(c, r),
{
    match r {
        Resp::Ok => Answer::Applied,
        Resp::CondFailed { old_present } => if old_present { Answer::ConditionFailed } else { Answer::Absent },
        Resp::TableMissing => {
            #[cfg(not(feature = "mut_ddb_table_missing_is_absent"))]
            { Answer::Other }
            #[cfg(feature = "mut_ddb_table_missing_is_absent")]
            { Answer::Absent }
        },
        Resp::Other => Answer::Other,
    }
}

/// A missing table says nothing about the key: its answer is never a definite one (a conditional delete would otherwise read "gone").
pub proof fn thm_a_missing_table_is_never_a_reply(c: Call)
    ensures
        answer_spec(c, Resp::TableMissing) == Answer::Other,
        answer_spec(c, Resp::Other) == Answer::Other,
{
}

/// Liveness partner: an applied write and a refused condition always get a definite answer.
pub proof fn thm_a_definite_response_is_a_definite_answer(c: Call, p: bool)
    ensures
        answer_spec(c, Resp::Ok) == Answer::Applied,
        answer_spec(c, Resp::CondFailed { old_present: p }) != Answer::Other,
{
}

// ---- the value limit (C13) ----

/// DynamoDB's item limit: 400 KB.
pub const ITEM_LIMIT: u64 = 409600;
/// The attributes the backend adds to a value: names `pk`, `v`, `inc`, `ver` (2 + 1 + 3 + 3), the incarnation (16 B), the version (a number: at most 21 B),
/// rounded up to 64.
pub const ITEM_OVERHEAD: u64 = 64;
/// The longest key a layout writes (an S3 key bound).
pub const MAX_KEY: u64 = 1024;
/// The largest value of any key: what is left of an item for the longest key.
pub const MAX_VALUE: u64 = 408512;

pub open spec fn item_size_spec(key: u64, val: u64) -> int {
    key as int + val as int + ITEM_OVERHEAD as int
}

#[cfg(not(feature = "mut_ddb_limit_ignores_key"))]
pub open spec fn fits_spec(key: u64, val: u64) -> bool {
    item_size_spec(key, val) <= ITEM_LIMIT as int
}

#[cfg(feature = "mut_ddb_limit_ignores_key")]
pub open spec fn fits_spec(key: u64, val: u64) -> bool {
    val as int + ITEM_OVERHEAD as int <= ITEM_LIMIT as int
}

pub fn fits(key: u64, val: u64) -> (r: bool)
    ensures
        r == fits_spec(key, val),
{
    #[cfg(not(feature = "mut_ddb_limit_ignores_key"))]
    { key <= ITEM_LIMIT && val <= ITEM_LIMIT && key + val + ITEM_OVERHEAD <= ITEM_LIMIT }
    #[cfg(feature = "mut_ddb_limit_ignores_key")]
    { val <= ITEM_LIMIT && val + ITEM_OVERHEAD <= ITEM_LIMIT }
}

/// A value the kernel accepts makes an item within DynamoDB's limit: the store never truncates and never reaches the service's own refusal.
pub proof fn thm_a_fitting_value_makes_an_item_within_the_limit(key: u64, val: u64)
    ensures
        fits_spec(key, val) ==> item_size_spec(key, val) <= ITEM_LIMIT as int,
{
}

/// Liveness partner: a value of [`MAX_VALUE`] fits under the longest key, so the per-backend bound the trait reports is reachable.
pub proof fn lemma_the_largest_value_fits_the_longest_key()
    ensures
        fits_spec(MAX_KEY, MAX_VALUE),
        !fits_spec(MAX_KEY, (MAX_VALUE + 1) as u64),
{
}


// ---- the manifest's form (s2, s9.6; row 1.22) ----

/// How a head holds its manifest: the GLVM bytes in the head object (`Inline`), or in an `m/` object the head names (`Spill`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Form {
    Inline,
    Spill,
}

/// The largest manifest a DynamoDB head holds inline: 8 KB is 8 WRU = the price of a spill's S3 PUT, so inline wins up to it and a spill above it.
pub const INLINE_MAX: u64 = 8192;

#[cfg(not(feature = "mut_ddb_inline_unbounded"))]
pub open spec fn manifest_form_spec(ddb: bool, len: u64) -> Form {
    if ddb && len > INLINE_MAX { Form::Spill } else { Form::Inline }
}

#[cfg(feature = "mut_ddb_inline_unbounded")]
pub open spec fn manifest_form_spec(ddb: bool, len: u64) -> Form {
    Form::Inline
}

/// The form of a manifest of `len` bytes on a backend (`ddb`: DynamoDB). S3 holds every manifest inline (a head is one object up to its own limit);
/// DynamoDB holds one inline up to [`INLINE_MAX`] and spills above it (an item is at most 400 KB).
pub fn manifest_form(ddb: bool, len: u64) -> (f: Form)
    ensures
        f == manifest_form_spec(ddb, len),
{
    #[cfg(not(feature = "mut_ddb_inline_unbounded"))]
    { if ddb && len > INLINE_MAX { Form::Spill } else { Form::Inline } }
    #[cfg(feature = "mut_ddb_inline_unbounded")]
    { Form::Inline }
}

/// A DynamoDB head never holds more than [`INLINE_MAX`] of manifest inline, so its item stays far below the 400 KB limit however large the volume grows;
/// S3 never spills.
pub proof fn thm_a_ddb_head_spills_what_inline_cannot_hold(ddb: bool, len: u64)
    ensures
        ddb && manifest_form_spec(ddb, len) == Form::Inline ==> len <= INLINE_MAX,
        !ddb ==> manifest_form_spec(ddb, len) == Form::Inline,
{
}

/// Liveness partner: a manifest of any size has a form that fits (inline within [`INLINE_MAX`] on DynamoDB, and an inline head of that size and a
/// definition of up to 100 KB fits an item under the longest key), so a growing manifest never reaches the service's own refusal.
pub proof fn lemma_a_ddb_manifest_of_any_size_has_a_form_that_fits(len: u64, def_len: u64)
    requires
        def_len <= 100000,
    ensures
        manifest_form_spec(true, len) == Form::Inline ==> fits_spec(MAX_KEY, (def_len + len + 200) as u64),
        manifest_form_spec(true, len) == Form::Spill ==> len > INLINE_MAX,
{
}


fn is_ddb(b: Backend) -> (r: bool)
    ensures
        r == (b is Ddb),
{
    match b {
        Backend::Ddb => true,
        Backend::S3 => false,
    }
}

#[allow(clippy::match_like_matches_macro)] // verus! code: the form the proof needs
fn is_absent(r: Rec) -> (b: bool)
    ensures
        b == (r is Absent),
{
    match r {
        Rec::Absent => true,
        _ => false,
    }
}

#[allow(clippy::match_like_matches_macro)] // verus! code: the form the proof needs
fn ttl_unknown(t: Ttl) -> (b: bool)
    ensures
        b == (t is Unknown),
{
    match t {
        Ttl::Unknown => true,
        _ => false,
    }
}

#[allow(clippy::match_like_matches_macro)] // verus! code: the form the proof needs
fn ttl_enabled(t: Ttl) -> (b: bool)
    ensures
        b == (t is Enabled),
{
    match t {
        Ttl::Enabled => true,
        _ => false,
    }
}

// ---- the pairing sentinel (D21 DIS-1, D22 CE-H, CE-I) ----

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Backend {
    S3,
    Ddb,
}

/// What a sentinel copy records: the pairing's random identity `E`, the table's TableId (a UUID read as 128 bits), the head backend.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Pair {
    pub e: u128,
    pub table_id: u128,
    pub backend: Backend,
}

/// A sentinel copy as read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rec {
    Absent,
    Is(Pair),
    /// The read failed or the bytes do not decode as a sentinel.
    Unreadable,
}

/// `DescribeTable(configured table).TableId`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Live {
    Id(u128),
    /// ResourceNotFound: the table does not exist (now).
    NotFound,
    Err,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PairVerdict {
    /// Both copies name this table and this backend, with one `E`.
    Paired,
    /// A definite mismatch or an absent sentinel: the process serves no head and GC decides nothing (alert).
    Unpaired,
    /// A read failed: no verdict, retry. Never latched.
    Unknown,
}

pub open spec fn paired_spec(s3: Pair, item: Pair, live: u128) -> bool {
    s3.backend is Ddb && item.backend is Ddb && s3.e == item.e && s3.table_id == live && item.table_id == live
}

#[cfg(not(any(feature = "mut_pair_ignores_table_identity", feature = "mut_pair_ignores_backend")))]
pub open spec fn pair_verdict_spec(s3: Rec, item: Rec, live: Live) -> PairVerdict {
    match (s3, item, live) {
        (Rec::Unreadable, _, _) | (_, Rec::Unreadable, _) | (_, _, Live::Err) => PairVerdict::Unknown,
        (_, _, Live::NotFound) => PairVerdict::Unknown,
        (Rec::Is(a), Rec::Is(b), Live::Id(t)) => if paired_spec(a, b, t) { PairVerdict::Paired } else { PairVerdict::Unpaired },
        _ => PairVerdict::Unpaired,
    }
}

#[cfg(feature = "mut_pair_ignores_table_identity")]
pub open spec fn pair_verdict_spec(s3: Rec, item: Rec, live: Live) -> PairVerdict {
    match (s3, item, live) {
        (Rec::Unreadable, _, _) | (_, Rec::Unreadable, _) | (_, _, Live::Err) => PairVerdict::Unknown,
        (_, _, Live::NotFound) => PairVerdict::Unknown,
        (Rec::Is(a), Rec::Is(b), Live::Id(_)) => {
            if a.backend is Ddb && b.backend is Ddb && a.e == b.e { PairVerdict::Paired } else { PairVerdict::Unpaired }
        },
        _ => PairVerdict::Unpaired,
    }
}

#[cfg(feature = "mut_pair_ignores_backend")]
pub open spec fn pair_verdict_spec(s3: Rec, item: Rec, live: Live) -> PairVerdict {
    match (s3, item, live) {
        (Rec::Unreadable, _, _) | (_, Rec::Unreadable, _) | (_, _, Live::Err) => PairVerdict::Unknown,
        (_, _, Live::NotFound) => PairVerdict::Unknown,
        (Rec::Is(a), Rec::Is(b), Live::Id(t)) => {
            if a.e == b.e && a.table_id == t && b.table_id == t { PairVerdict::Paired } else { PairVerdict::Unpaired }
        },
        _ => PairVerdict::Unpaired,
    }
}

pub fn pair_verdict(s3: Rec, item: Rec, live: Live) -> (v: PairVerdict)
    ensures
        v == pair_verdict_spec(s3, item, live),
{
    match (s3, item, live) {
        (Rec::Unreadable, _, _) | (_, Rec::Unreadable, _) | (_, _, Live::Err) => PairVerdict::Unknown,
        (_, _, Live::NotFound) => PairVerdict::Unknown,
        (Rec::Is(a), Rec::Is(b), Live::Id(t)) => {
            #[cfg(not(any(feature = "mut_pair_ignores_table_identity", feature = "mut_pair_ignores_backend")))]
            { if is_ddb(a.backend) && is_ddb(b.backend) && a.e == b.e && a.table_id == t && b.table_id == t { PairVerdict::Paired } else { PairVerdict::Unpaired } }
            #[cfg(feature = "mut_pair_ignores_table_identity")]
            { if is_ddb(a.backend) && is_ddb(b.backend) && a.e == b.e { PairVerdict::Paired } else { PairVerdict::Unpaired } }
            #[cfg(feature = "mut_pair_ignores_backend")]
            { if a.e == b.e && a.table_id == t && b.table_id == t { PairVerdict::Paired } else { PairVerdict::Unpaired } }
        },
        _ => PairVerdict::Unpaired,
    }
}

/// `Paired` means: both copies name the DynamoDB backend, carry one `E`, and name the table's current TableId.
pub proof fn thm_paired_means_this_table_and_this_backend(s3: Rec, item: Rec, live: Live)
    ensures
        pair_verdict_spec(s3, item, live) == PairVerdict::Paired ==> (exists|a: Pair, b: Pair, t: u128|
            s3 == Rec::Is(a) && item == Rec::Is(b) && live == Live::Id(t) && paired_spec(a, b, t)),
{
}

/// Liveness partner: sentinels that match the live table are `Paired`.
pub proof fn thm_matching_sentinels_pair(a: Pair, b: Pair, t: u128)
    requires
        paired_spec(a, b, t),
    ensures
        pair_verdict_spec(Rec::Is(a), Rec::Is(b), Live::Id(t)) == PairVerdict::Paired,
{
}

/// Liveness partner: an unreadable input or an unanswered DescribeTable is waited out (`Unknown`), never `Unpaired`: no read error latches a refusal.
pub proof fn thm_an_unreadable_check_is_waited_out(s3: Rec, item: Rec, live: Live)
    requires
        s3 is Unreadable || item is Unreadable || live is Err || live is NotFound,
    ensures
        pair_verdict_spec(s3, item, live) == PairVerdict::Unknown,
{
}

/// The process-start verdict (CE-I, DESIGN-v5.1 s10: a DynamoDB-configured process refuses a pool whose `P/h/` is non-empty): the pairing verdict,
/// except that an S3 head, with ANY pair, is `Unpaired` (an S3-era pool's volumes would be orphaned, or the pool was written by an S3 process after
/// the pairing). `Unknown` stays `Unknown` (waited out), `Unpaired` stays `Unpaired`. Liveness partner: a matching pair with no S3 head is `Paired`.
pub fn start_verdict(v: PairVerdict, s3_head_exists: bool) -> (r: PairVerdict)
    ensures
        r == PairVerdict::Paired <==> (v == PairVerdict::Paired && !s3_head_exists),
        v == PairVerdict::Unknown ==> r == PairVerdict::Unknown,
{
    match v {
        PairVerdict::Paired => {
            #[cfg(not(feature = "mut_start_ignores_s3_heads"))]
            { if s3_head_exists { PairVerdict::Unpaired } else { PairVerdict::Paired } }
            #[cfg(feature = "mut_start_ignores_s3_heads")]
            { PairVerdict::Paired }
        }
        PairVerdict::Unpaired => PairVerdict::Unpaired,
        PairVerdict::Unknown => PairVerdict::Unknown,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PairAct {
    /// Neither sentinel exists: create the S3 copy (a fresh `E`, the live TableId). The item is a LATER step: the caller re-reads and plans again.
    PutS3,
    /// The S3 sentinel exists, names this backend and the LIVE table, and the item is absent (a first pairing's second step, or a crash between the
    /// two writes): create the item with the S3 copy's bytes.
    PutItem,
    Refuse,
}

/// A sentinel that names the DynamoDB backend and the live table.
pub open spec fn names_live_spec(r: Rec, live: u128) -> bool {
    r is Is && r->Is_0.backend is Ddb && r->Is_0.table_id == live
}

fn names_live(r: Rec, live: u128) -> (b: bool)
    ensures
        b == names_live_spec(r, live),
{
    match r {
        #[cfg(not(feature = "mut_pair_completes_foreign"))]
        Rec::Is(p) => is_ddb(p.backend) && p.table_id == live,
        #[cfg(feature = "mut_pair_completes_foreign")]
        Rec::Is(p) => is_ddb(p.backend),
        _ => false,
    }
}

/// The first pairing (an explicit act), one write at a time (the caller re-reads the sentinels and plans again after each). Allowed only over an
/// EMPTY head store (CE-I: a DynamoDB process refuses a pool whose heads, on EITHER side, exist: S3 heads would be orphaned), and then only when
/// * neither sentinel exists (`PutS3`), or
/// * the S3 sentinel exists, names this backend and the LIVE table, and the item is absent (`PutItem`). The item takes the S3 copy's bytes, so `E`
///   is kept and the result is `Paired`.
/// The item is NEVER written while the S3 copy is absent (`PutItem ==> s3 is Is`, `thm`-by-postcondition; `mut_pair_item_first` is red): a TableId
/// is unique to one table, so "the S3 sentinel names the live table and the item is absent" can only be this pool's own half-written pairing. The
/// opposite half (item present, S3 absent) is also what a table already paired to ANOTHER S3 store looks like from this store's side, so it is
/// never completed: it is `Refuse`, and `repair_plan` (FA-operator) is the act that rewrites it.
/// The `ensures` are the proof AND its liveness partner (both directions: that half-pair is always completed, nothing else is). Every other
/// state is `Refuse`: a sentinel of another table or backend, an unreadable copy, both present (the check says whether they match), a non-empty
/// head store.
pub fn pair_plan(s3: Rec, item: Rec, live: u128, h_empty: bool) -> (a: PairAct)
    ensures
        a == PairAct::PutS3 <==> (s3 is Absent && item is Absent && h_empty),
        a == PairAct::PutItem <==> (h_empty && item is Absent && names_live_spec(s3, live)),
        a == PairAct::PutItem ==> s3 is Is,
{
    if !h_empty {
        PairAct::Refuse
    } else if is_absent(s3) && is_absent(item) {
        #[cfg(not(feature = "mut_pair_item_first"))]
        { PairAct::PutS3 }
        #[cfg(feature = "mut_pair_item_first")]
        { PairAct::PutItem }
    } else if is_absent(item) && names_live(s3, live) {
        PairAct::PutItem
    } else {
        PairAct::Refuse
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RepairAct {
    /// Rewrite both copies with the live TableId and a fresh `E` (FA-operator: "restored, I accept the loss").
    Rewrite,
    /// Both copies already pair the live table: nothing to do.
    Noop,
    Refuse,
}

/// A sentinel the repair may overwrite: absent, or one that names the DynamoDB backend (a table's old pairing, any TableId).
pub open spec fn repairable_spec(r: Rec) -> bool {
    r is Absent || (r is Is && r->Is_0.backend is Ddb)
}

fn repairable(r: Rec) -> (b: bool)
    ensures
        b == repairable_spec(r),
{
    match r {
        Rec::Absent => true,
        Rec::Is(p) => is_ddb(p.backend),
        Rec::Unreadable => false,
    }
}

/// The operator's re-pair of a DynamoDB pool (`glidefs metastore pair --repair`): a restored table (a new TableId), or "item with no S3 copy" (the
/// first pairing's refusal). It rewrites a sentinel only when it can say what it replaces. Refused: an S3 side that holds heads (`s3_h_empty`
/// false: an S3-era pool is not converted, CE-I), an unreadable copy, a sentinel of another backend, and no sentinel at all (that is the first
/// pairing). A pair that already matches the live table is `Noop`. The `ensures` are both directions (the liveness partner): every other state
/// is rewritten.
pub fn repair_plan(s3: Rec, item: Rec, live: u128, s3_h_empty: bool) -> (a: RepairAct)
    ensures
        a == RepairAct::Noop <==> (s3 is Is && item is Is && paired_spec(s3->Is_0, item->Is_0, live)),
        a == RepairAct::Rewrite <==> (s3_h_empty && repairable_spec(s3) && repairable_spec(item) && (s3 is Is || item is Is)
            && !(s3 is Is && item is Is && paired_spec(s3->Is_0, item->Is_0, live))),
{
    let healthy = match (s3, item) {
        (Rec::Is(a), Rec::Is(b)) => is_ddb(a.backend) && is_ddb(b.backend) && a.e == b.e && a.table_id == live && b.table_id == live,
        _ => false,
    };
    #[cfg(not(feature = "mut_repair_over_s3_heads"))]
    let heads_ok = s3_h_empty;
    #[cfg(feature = "mut_repair_over_s3_heads")]
    let heads_ok = true;
    if healthy {
        RepairAct::Noop
    } else if heads_ok && repairable(s3) && repairable(item) && !(is_absent(s3) && is_absent(item)) {
        RepairAct::Rewrite
    } else {
        RepairAct::Refuse
    }
}

// ---- the table gate (CE-D1) ----

/// CE-D1: AWS restores only into a table name that does not exist, so a runbook that keeps the name deletes the live table and restores under the
/// same name; a process whose check is cached then talks to the restored (older) table and a fenced node's token is current again.
///
/// Closure: the TableId is a SAFETY input. A grant of an existing head (attach/seize, the wake resolve) is made only after a DescribeTable that
/// BEGAN after the grant was asked for and returned the paired TableId. `ask` numbers the grant; `begin` numbers a validation (one in flight is
/// shared by every grant asked before it began); `finish` records its result. A mismatch latches the gate (every later grant is refused) until the
/// operator re-pairs (a new process). A ResourceNotFound, from DescribeTable or any data call, latches nothing but fails the validation, so the
/// grant waits (`Retry`); the table is absent for far longer than one round trip while a restore runs (axiom AX-ddb-restore-window), so a CAS
/// cannot straddle a restore. No clock is an input.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Gate {
    /// Validations begun.
    pub begun: u64,
    /// The highest validation number that returned the paired TableId.
    pub ok: u64,
    /// A validation returned another TableId.
    pub latched: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fresh {
    /// DescribeTable returned the paired TableId.
    Match,
    /// DescribeTable returned another TableId.
    Mismatch,
    /// DescribeTable failed or the table is not found / not ACTIVE.
    Failed,
}

impl Gate {
    pub open spec fn wf(self) -> bool {
        self.ok <= self.begun
    }
}

pub fn gate_new() -> (g: Gate)
    ensures
        g.wf(),
        !g.latched,
{
    Gate { begun: 0, ok: 0, latched: false }
}

/// A grant is asked for: it needs a validation numbered above every one begun so far.
pub fn ask(g: &Gate) -> (ticket: u64)
    requires
        g.wf(),
        g.begun < u64::MAX,
    ensures
        ticket == g.begun + 1,
{
    g.begun + 1
}

/// A validation begins; its number is returned with the next gate.
pub fn begin(g: Gate) -> (r: (Gate, u64))
    requires
        g.wf(),
        g.begun < u64::MAX,
    ensures
        r.0.wf(),
        r.1 == g.begun + 1,
        r.0.begun == r.1,
        r.0.ok == g.ok,
        r.0.latched == g.latched,
{
    let n = g.begun + 1;
    (Gate { begun: n, ok: g.ok, latched: g.latched }, n)
}

/// Validation `n` finished.
pub fn finish(g: Gate, n: u64, f: Fresh) -> (h: Gate)
    requires
        g.wf(),
        n <= g.begun,
    ensures
        h.wf(),
        h.begun == g.begun,
        f == Fresh::Mismatch ==> h.latched,
        g.latched ==> h.latched,
        f != Fresh::Mismatch ==> h.latched == g.latched,
        f == Fresh::Match ==> h.ok >= n && h.ok >= g.ok,
        f != Fresh::Match ==> h.ok == g.ok,
{
    match f {
        Fresh::Match => Gate { begun: g.begun, ok: if n > g.ok { n } else { g.ok }, latched: g.latched },
        Fresh::Mismatch => Gate { begun: g.begun, ok: g.ok, latched: true },
        Fresh::Failed => g,
    }
}

#[cfg(not(feature = "mut_gate_reuses_stale_validation"))]
pub open spec fn may_grant_spec(g: Gate, ticket: u64) -> bool {
    !g.latched && g.ok >= ticket
}

#[cfg(feature = "mut_gate_reuses_stale_validation")]
pub open spec fn may_grant_spec(g: Gate, ticket: u64) -> bool {
    !g.latched && g.ok > 0
}

pub fn may_grant(g: &Gate, ticket: u64) -> (r: bool)
    ensures
        r == may_grant_spec(*g, ticket),
{
    #[cfg(not(feature = "mut_gate_reuses_stale_validation"))]
    { !g.latched && g.ok >= ticket }
    #[cfg(feature = "mut_gate_reuses_stale_validation")]
    { !g.latched && g.ok > 0 }
}

/// A grant asked at `begun == b` (ticket `b + 1`) is allowed only if some validation numbered at least `b + 1` (begun AFTER the ask) matched.
pub proof fn thm_a_grant_follows_a_validation_begun_after_the_ask(g: Gate, b: u64)
    requires
        g.wf(),
        b < g.begun || b == g.begun,
        b < u64::MAX,
        g.ok <= b,
    ensures
        !may_grant_spec(g, (b + 1) as u64),
{
}

/// Liveness partner: a matching validation numbered at the ticket or above grants an unlatched gate.
pub proof fn thm_a_matching_validation_grants(g: Gate, ticket: u64)
    requires
        !g.latched,
        g.ok >= ticket,
    ensures
        may_grant_spec(g, ticket),
{
}

// ---- the DynamoDB clauses of the startup probe (K11) ----

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ttl {
    Disabled,
    Enabled,
    /// DescribeTimeToLive failed.
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Table {
    pub active: bool,
    pub ttl: Ttl,
    pub protected: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableVerdict {
    Pass,
    /// Wait and probe again: the table is not ACTIVE yet, or TTL could not be read.
    Wait,
    /// The table breaks a clause: refuse.
    RefuseTtl,
    RefuseUnprotected,
}

#[cfg(not(any(feature = "mut_ddb_probe_skips_ttl", feature = "mut_ddb_probe_skips_protection")))]
pub open spec fn table_verdict_spec(t: Table) -> TableVerdict {
    if !t.active || t.ttl is Unknown { TableVerdict::Wait }
    else if t.ttl is Enabled { TableVerdict::RefuseTtl }
    else if !t.protected { TableVerdict::RefuseUnprotected }
    else { TableVerdict::Pass }
}

#[cfg(feature = "mut_ddb_probe_skips_ttl")]
pub open spec fn table_verdict_spec(t: Table) -> TableVerdict {
    if !t.active { TableVerdict::Wait }
    else if !t.protected { TableVerdict::RefuseUnprotected }
    else { TableVerdict::Pass }
}

#[cfg(feature = "mut_ddb_probe_skips_protection")]
pub open spec fn table_verdict_spec(t: Table) -> TableVerdict {
    if !t.active || t.ttl is Unknown { TableVerdict::Wait }
    else if t.ttl is Enabled { TableVerdict::RefuseTtl }
    else { TableVerdict::Pass }
}

pub fn table_verdict(t: Table) -> (v: TableVerdict)
    ensures
        v == table_verdict_spec(t),
{
    #[cfg(not(any(feature = "mut_ddb_probe_skips_ttl", feature = "mut_ddb_probe_skips_protection")))]
    {
        if !t.active || ttl_unknown(t.ttl) { TableVerdict::Wait }
        else if ttl_enabled(t.ttl) { TableVerdict::RefuseTtl }
        else if !t.protected { TableVerdict::RefuseUnprotected }
        else { TableVerdict::Pass }
    }
    #[cfg(feature = "mut_ddb_probe_skips_ttl")]
    {
        if !t.active { TableVerdict::Wait }
        else if !t.protected { TableVerdict::RefuseUnprotected }
        else { TableVerdict::Pass }
    }
    #[cfg(feature = "mut_ddb_probe_skips_protection")]
    {
        if !t.active || ttl_unknown(t.ttl) { TableVerdict::Wait }
        else if ttl_enabled(t.ttl) { TableVerdict::RefuseTtl }
        else { TableVerdict::Pass }
    }
}

/// A table passes only if it is ACTIVE, has TTL disabled (D4: no TTL roots) and deletion protection on.
pub proof fn thm_a_passing_table_has_no_ttl_and_is_protected(t: Table)
    ensures
        table_verdict_spec(t) == TableVerdict::Pass ==> t.active && t.ttl is Disabled && t.protected,
{
}

/// Liveness partner: an ACTIVE, TTL-disabled, protected table passes; a table that is not ACTIVE yet or whose TTL cannot be read is waited out.
pub proof fn thm_a_conforming_table_passes(t: Table)
    ensures
        t.active && t.ttl is Disabled && t.protected ==> table_verdict_spec(t) == TableVerdict::Pass,
        (!t.active || t.ttl is Unknown) ==> table_verdict_spec(t) == TableVerdict::Wait,
{
}

// ---- the m/ 404 (s9.6, CE-J) ----

/// What re-reading the head (ConsistentRead) after an `m/` answered 404 showed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeadNow {
    /// The current head still names the missing `m/`.
    NamesSame,
    /// It names another `m/`.
    NamesOther,
    /// It holds its manifest inline now.
    Inline,
    /// The head is absent (purged).
    Absent,
    /// The re-read failed.
    Err,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Spill {
    /// The current head names a spill that is gone: wake answers LineageLost, GC has no verdict (s5.4).
    Lost,
    /// Read the head's current manifest (the other `m/`, or the inline body): `tried` was counted.
    Reread,
    /// The head is gone: purged.
    Purged,
    /// No answer yet (re-reads exhausted, or the re-read failed): wake answers Retry (unavailable), GC has no verdict for this pass. Never `Lost`.
    Retry,
}

/// The bound on re-reads of one head (an `attempts::Site`-shaped bound, here a kernel item).
pub const K_M: u32 = 4;

#[cfg(not(feature = "mut_m404_is_lineage_lost"))]
pub open spec fn after_404_spec(now: HeadNow, tried: u32) -> Spill {
    match now {
        HeadNow::NamesSame => Spill::Lost,
        HeadNow::NamesOther | HeadNow::Inline => if tried < K_M { Spill::Reread } else { Spill::Retry },
        HeadNow::Absent => Spill::Purged,
        HeadNow::Err => Spill::Retry,
    }
}

#[cfg(feature = "mut_m404_is_lineage_lost")]
pub open spec fn after_404_spec(now: HeadNow, tried: u32) -> Spill {
    match now {
        HeadNow::NamesSame => Spill::Lost,
        HeadNow::NamesOther | HeadNow::Inline => if tried < K_M { Spill::Reread } else { Spill::Lost },
        HeadNow::Absent => Spill::Purged,
        HeadNow::Err => Spill::Lost,
    }
}

pub fn after_404(now: HeadNow, tried: u32) -> (s: Spill)
    ensures
        s == after_404_spec(now, tried),
{
    match now {
        HeadNow::NamesSame => Spill::Lost,
        HeadNow::NamesOther | HeadNow::Inline => {
            if tried < K_M { Spill::Reread } else {
                #[cfg(not(feature = "mut_m404_is_lineage_lost"))]
                { Spill::Retry }
                #[cfg(feature = "mut_m404_is_lineage_lost")]
                { Spill::Lost }
            }
        },
        HeadNow::Absent => Spill::Purged,
        HeadNow::Err => {
            #[cfg(not(feature = "mut_m404_is_lineage_lost"))]
            { Spill::Retry }
            #[cfg(feature = "mut_m404_is_lineage_lost")]
            { Spill::Lost }
        },
    }
}

/// A spill is LOST only if the current head still names it.
pub proof fn thm_a_missing_spill_is_lost_only_if_the_current_head_names_it(now: HeadNow, tried: u32)
    ensures
        after_404_spec(now, tried) == Spill::Lost ==> now == HeadNow::NamesSame,
{
}

/// Liveness partner (ranking: `K_M - tried`, no fairness axiom): a head that names another spill or holds its manifest inline is re-read until
/// the bound, and the bound is reached; a failed re-read or exhausted attempts are `Retry` (unavailable), so the caller is never stuck in `Lost`.
pub proof fn thm_a_moving_head_is_reread_then_waited_out(now: HeadNow, tried: u32)
    requires
        now == HeadNow::NamesOther || now == HeadNow::Inline,
    ensures
        tried < K_M ==> after_404_spec(now, tried) == Spill::Reread,
        tried >= K_M ==> after_404_spec(now, tried) == Spill::Retry,
{
}

} // verus!
