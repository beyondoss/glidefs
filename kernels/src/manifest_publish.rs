//! How a volume's manifest object is replaced, and when a node's cached copy of a manifest may be served, as pure functions proven with
//! Verus, called verbatim by `glidefs`'s `ContentStore::publish_manifest` (every writer of `manifests/{name}`: the flush, the attach fence's
//! seize, `publish_tag`, a fork's first put, `glidefs bless`) and by `ExportRouter::create_export_inner` (the base and snapshot manifest caches).
//!
//! A writer holds what it last read of the manifest object ([`Seen`]: absent, at an ETag, or present with no ETag to name). Theorem M: a
//! manifest replaces only the version its writer read; a missing ETag refuses; a cache serves only a version the store still holds.
//!
//! * [`seen_of`]: what a read of the object tells the writer: absent, versioned (an ETag came back), or unversioned (it exists, no ETag).
//! * [`publish_mode`]: absent is replaced by a create-only PUT, a versioned object by a PUT conditional on its ETag, and an unversioned object
//!   is refused. No mode is a plain overwrite.
//! * [`on_conflict`]: a PUT the store refused (the object is not the version read) is decided by re-reading the store: the store holds the
//!   bytes this writer sent (the PUT landed and its response was lost) -> `Adopt` the store's ETag; the object is gone -> `Gone`; a strictly
//!   newer token owns it -> `Fenced`; a different version under the writer's own token -> `Rebase` (its own earlier PUT landed with its reply lost
//!   and the next pass carries newer bytes: take the store's ETag and publish again); any other writer's version -> `Conflict` (it never
//!   replaces a version it did not read).
//! * [`on_ambiguous`]: a PUT that errored with neither success nor a refusal (503, timeout, reset) may have landed: the store holding exactly the
//!   bytes sent is `Landed` (the writer owns the version), anything else `NotLanded` (the error stands).
//! * [`ending_of`]: what a failed publish does to the writer's work. Only a foreign newer token (`Fenced`) or a purged manifest (`Gone`)
//!   `Abandon`s it (a drain ends and drops its dirty blocks, the flush scheduler stops): the volume belongs to another holder or is gone. A
//!   `Conflict` (a version under a lower or no token) and a refusal to publish over an unversioned object `Halt` it: nothing proves the
//!   writer superseded, so its dirty blocks stay on the local SSD (WAL recovery) and the failure is surfaced, not swallowed.
//! * [`cache_verdict`]: a cached manifest is served only when its ETag equals the store's current ETag (one HEAD per fork); no ETag to compare,
//!   or no cached entry, fetches. Neither a base (a re-bless replaces it) nor a snapshot (a purge and recreate of the same name restarts its
//!   sequences, so `(name, sequence)` names two objects) is immutable by construction: both are validated.
//!
//! The model ([`World`], [`step`]) is every writer of the key (this node's flush, another node's, a bless, a seize, a fork's first put), the
//! store (one object, its ETags naming bytes, a conditional PUT applied atomically) and one node's cache. Its transitions call [`seen_spec`],
//! [`publish_spec`], [`conflict_spec`] and [`verdict_spec`], the specs of the functions above, for every writer. Axioms, stated and named in the
//! rows file (`rows-M.tsv`), not assumed in a proof body: E-s3-cond (a conditional or create-only PUT is applied atomically: it lands iff its
//! condition holds at that instant, and a create-only PUT on an existing key is refused), E-s3-lost (a PUT can land and its response be lost),
//! E-s3-etag-content (an ETag names one byte string: `issued`; the same bytes may carry the same ETag again, the A-B-A case),
//! E-s3-head-current (a GET or HEAD returns the current version), FA-no-interleave (the liveness lemmas: no other writer publishes between a
//! writer's read and its next publish).
//!
//! * [`lemma_every_event_keeps_the_invariant`]: `inv` (every ETag any writer or the cache holds names the bytes it holds) holds after every event
//!   of every writer.
//! * [`thm_a_versioned_publish_replaces_only_the_version_its_writer_read`] (M): a writer that read a version replaces exactly it.
//! * [`thm_a_first_put_never_replaces`] (M-1): a writer that read the object as absent never replaces an existing object.
//! * [`thm_a_publish_over_an_unversioned_object_is_refused`] (M-5): no writer replaces an object the store gave no ETag for.
//! * [`thm_a_cache_serves_only_a_version_the_store_holds`] (M-3, M-4): a served cached manifest is the store's current object.
//! * Liveness partners: [`lemma_a_lost_response_is_adopted_not_wedged`] (M-2; a landed PUT whose response was lost is adopted on the retry),
//!   [`lemma_a_refused_writer_exits_by_re_attaching`] (the Conflict, Fenced, Gone and Refuse verdicts: a writer that re-attaches reads the
//!   current version and its next publish lands, under FA-no-interleave), [`lemma_an_unchanged_entry_is_served`] (cache).
//!
//! * [`json_fate`] / [`reread_after`]: a small JSON object's PUT (`put_json_guarded`) that failed is followed by a re-read unless the error is definite;
//!   the key holds the bytes sent -> `Done`; a refusal over other bytes -> `Conflict`; a refusal with the key gone -> `Deleted` (a concurrent DELETE
//!   won: not re-created); an error with nothing proving it landed -> `Failed`. Mutants `mut_json_foreign_refusal_done`, `mut_json_deleted_is_conflict`,
//!   `mut_json_definite_rereads`.
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red): `mut_m1_today` (an absent object is overwritten, as `put_manifest(None)`
//! was), `mut_m5_today` (an unversioned object is overwritten), `mut_m2_today` (the writer never adopts its own landed PUT: the retry wedges),
//! `mut_adopt_foreign` (a conflict adopts another writer's version), `mut_ambiguous_not_landed` (an errored PUT that landed is reported failed), `mut_cache_serves_unchecked` (a cached manifest is served without
//! asking the store).

use vstd::prelude::*;

verus! {

// ---- What a writer holds of the object ----

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Seen {
    /// Read as not existing.
    Absent,
    /// Exists and the read returned an ETag.
    Versioned,
    /// Exists and the backend returned no ETag to name it by.
    Unversioned,
}

pub open spec fn seen_spec(exists: bool, has_etag: bool) -> Seen {
    if !exists {
        Seen::Absent
    } else if has_etag {
        Seen::Versioned
    } else {
        Seen::Unversioned
    }
}

pub fn seen_of(exists: bool, has_etag: bool) -> (s: Seen)
    ensures
        s == seen_spec(exists, has_etag),
{
    if !exists {
        Seen::Absent
    } else if has_etag {
        Seen::Versioned
    } else {
        Seen::Unversioned
    }
}

// ---- The publish mode ----

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// PUT only if the object does not exist.
    CreateOnly,
    /// PUT only if the object's ETag is the one read.
    Conditional,
    /// PUT whatever the object is. No decision returns it; the model has it so a mutant can.
    Overwrite,
    /// No PUT: the writer cannot name the version it read.
    Refuse,
}

pub open spec fn publish_spec(s: Seen) -> Mode {
    match s {
        Seen::Absent => if cfg!(feature = "mut_m1_today") { Mode::Overwrite } else { Mode::CreateOnly },
        Seen::Versioned => Mode::Conditional,
        Seen::Unversioned => if cfg!(feature = "mut_m5_today") { Mode::Overwrite } else { Mode::Refuse },
    }
}

pub fn publish_mode(s: Seen) -> (m: Mode)
    ensures
        m == publish_spec(s),
{
    match s {
        Seen::Absent => if cfg!(feature = "mut_m1_today") { Mode::Overwrite } else { Mode::CreateOnly },
        Seen::Versioned => Mode::Conditional,
        Seen::Unversioned => if cfg!(feature = "mut_m5_today") { Mode::Overwrite } else { Mode::Refuse },
    }
}

// ---- A refused PUT ----

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Resolution {
    /// The store holds the bytes this writer sent: the PUT landed, its response was lost. Take the store's ETag.
    Adopt,
    /// A strictly newer token owns the object.
    Fenced,
    /// The store holds other bytes under this writer's own non-zero token: its own earlier PUT landed (response lost) and these bytes are
    /// newer. Take the store's ETag and publish again: the version replaced is the writer's own lineage.
    Rebase,
    /// Another writer's version (a lower or no token): replace nothing.
    Conflict,
    /// The object no longer exists (a purge): publish nothing.
    Gone,
}

/// `store`: the bytes the store holds now (None: not there). `held_token` 0 is an unfenced writer, which no token is newer than.
pub open spec fn conflict_spec(store: Option<Seq<u8>>, ours: Seq<u8>, store_token: int, held_token: int) -> Resolution {
    match store {
        None => Resolution::Gone,
        Some(c) => if (c == ours && !cfg!(feature = "mut_m2_today"))
            || (cfg!(feature = "mut_adopt_foreign") && !(held_token != 0 && store_token > held_token))
        {
            Resolution::Adopt
        } else if held_token != 0 && store_token > held_token {
            Resolution::Fenced
        } else if held_token != 0 && store_token == held_token && !cfg!(feature = "mut_own_conflict_ends_the_drain") {
            Resolution::Rebase
        } else {
            Resolution::Conflict
        },
    }
}

pub open spec fn opt_view(o: Option<&[u8]>) -> Option<Seq<u8>> {
    match o {
        Some(s) => Some(s@),
        None => None,
    }
}

/// Bytes equal.
pub fn bytes_eq(a: &[u8], b: &[u8]) -> (r: bool)
    ensures
        r == (a@ == b@),
{
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0;
    while i < a.len()
        invariant
            a.len() == b.len(),
            0 <= i <= a.len(),
            forall|k: int| 0 <= k < i ==> a@[k] == b@[k],
        decreases a.len() - i,
    {
        if a[i] != b[i] {
            return false;
        }
        i += 1;
    }
    proof {
        assert(a@ =~= b@);
    }
    true
}

pub fn on_conflict(store: Option<&[u8]>, ours: &[u8], store_token: u128, held_token: u128) -> (r: Resolution)
    ensures
        r == conflict_spec(opt_view(store), ours@, store_token as int, held_token as int),
{
    match store {
        None => Resolution::Gone,
        Some(c) => {
            if (bytes_eq(c, ours) && !cfg!(feature = "mut_m2_today"))
                || (cfg!(feature = "mut_adopt_foreign") && !(held_token != 0 && store_token > held_token))
            {
                Resolution::Adopt
            } else if held_token != 0 && store_token > held_token {
                Resolution::Fenced
            } else if held_token != 0 && store_token == held_token && !cfg!(feature = "mut_own_conflict_ends_the_drain") {
                Resolution::Rebase
            } else {
                Resolution::Conflict
            }
        },
    }
}

// ---- A PUT that errored without a refusal ----

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Landing {
    /// The store holds the bytes this writer sent: the PUT took effect and the error (a 5xx, a timeout, a reset) is the lost response.
    /// The publish is done: take the store's ETag.
    Landed,
    /// The store holds other bytes or none: the PUT did not take effect. The error is the writer's to surface.
    NotLanded,
}

/// A PUT that failed with neither success nor a refusal (503, timeout, reset) may have landed (E-s3-lost). The re-read decides, and only by the
/// bytes: the store holds exactly what this writer sent -> `Landed`; anything else (other bytes, absent) -> `NotLanded`. The same test
/// `conflict_spec` applies to a refusal, so a landed PUT is owned by its writer whichever way the response was lost.
pub open spec fn landing_spec(store: Option<Seq<u8>>, ours: Seq<u8>) -> Landing {
    match store {
        Some(c) => if c == ours && !cfg!(feature = "mut_ambiguous_not_landed") { Landing::Landed } else { Landing::NotLanded },
        None => Landing::NotLanded,
    }
}

pub fn on_ambiguous(store: Option<&[u8]>, ours: &[u8]) -> (r: Landing)
    ensures
        r == landing_spec(opt_view(store), ours@),
{
    match store {
        Some(c) => {
            if bytes_eq(c, ours) && !cfg!(feature = "mut_ambiguous_not_landed") {
                Landing::Landed
            } else {
                Landing::NotLanded
            }
        },
        None => Landing::NotLanded,
    }
}

/// An errored PUT is never reported landed unless the store holds the bytes it sent: no foreign version is adopted through the error path.
pub proof fn thm_an_errored_put_lands_only_as_the_bytes_it_sent(store: Option<Seq<u8>>, ours: Seq<u8>)
    ensures
        landing_spec(store, ours) == Landing::Landed ==> store == Some(ours),
{
}

/// Liveness partner: a PUT that landed (the model's lost response) and then errored is owned by the writer, not left to a retry: the re-read
/// names it `Landed`, so the writer holds its version and the caller has an owner and a deleter for the object.
pub proof fn lemma_an_errored_put_that_landed_is_owned(w: World, id: int, content: Seq<u8>, e1: Seq<u8>)
    requires
        inv(w),
        w.etags,
        !w.ws[id].fenced && !w.ws[id].gone,
        (w.ws[id].view is Versioned && w.head is Some && w.head->0.etag == w.ws[id].view_etag) || (w.ws[id].view is Absent && w.head is None),
        fresh(w, e1, content),
    ensures
        ({
            let lost = publish(w, id, content, e1, true);
            lost.head is Some && lost.head->0.content == content && landing_spec(Some(lost.head->0.content), content) == Landing::Landed
        }),
{
}

// ---- A small JSON object's PUT (an export definition, an index entry) ----

/// How a conditional PUT of a small JSON object failed (`put_json_guarded`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PutErr {
    /// The store refused on the condition (`AlreadyExists`, `Precondition`): its own earlier attempt may have landed (the client re-sends after a
    /// 5xx), another writer may hold the key, or a delete may have won (S3 answers an `If-None-Match` PUT with a 409 when a concurrent DELETE
    /// succeeded first).
    Refused,
    /// Neither success nor a refusal (a 5xx that outlasted the client's retries, a timeout, a reset): the PUT may have landed.
    Ambiguous,
    /// A definite error no landed write could have produced (403, a malformed request): nothing to read.
    Definite,
}

/// Whether a failed PUT is followed by a re-read of the key.
pub open spec fn reread_after_spec(e: PutErr) -> bool {
    match e {
        PutErr::Refused | PutErr::Ambiguous => true,
        PutErr::Definite => cfg!(feature = "mut_json_definite_rereads"),
    }
}

pub fn reread_after(e: PutErr) -> (b: bool)
    ensures
        b == reread_after_spec(e),
{
    match e {
        PutErr::Refused | PutErr::Ambiguous => true,
        PutErr::Definite => cfg!(feature = "mut_json_definite_rereads"),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JsonFate {
    /// The key holds the bytes sent: the PUT took effect, the caller's write stands.
    Done,
    /// The key holds another writer's bytes (a refusal): nothing was replaced.
    Conflict,
    /// The key is not there after a refusal: a concurrent DELETE won. Nothing is written and the key is not re-created.
    Deleted,
    /// Nothing proves the PUT landed: the original error stands.
    Failed,
}

pub open spec fn json_fate_spec(e: PutErr, store: Option<Seq<u8>>, ours: Seq<u8>) -> JsonFate {
    match e {
        PutErr::Definite => JsonFate::Failed,
        _ => match landing_spec(store, ours) {
            Landing::Landed => JsonFate::Done,
            Landing::NotLanded => match e {
                PutErr::Refused => match store {
                    None => if cfg!(feature = "mut_json_deleted_is_conflict") { JsonFate::Conflict } else { JsonFate::Deleted },
                    Some(_) => if cfg!(feature = "mut_json_foreign_refusal_done") { JsonFate::Done } else { JsonFate::Conflict },
                },
                _ => JsonFate::Failed,
            },
        },
    }
}

/// The re-read of a failed JSON PUT decides, by the bytes (`on_ambiguous`'s rule): `store` is what the key holds now (None: not there).
pub fn json_fate(e: PutErr, store: Option<&[u8]>, ours: &[u8]) -> (r: JsonFate)
    ensures
        r == json_fate_spec(e, opt_view(store), ours@),
{
    match e {
        PutErr::Definite => JsonFate::Failed,
        _ => match on_ambiguous(store, ours) {
            Landing::Landed => JsonFate::Done,
            Landing::NotLanded => match e {
                PutErr::Refused => match store {
                    None => if cfg!(feature = "mut_json_deleted_is_conflict") { JsonFate::Conflict } else { JsonFate::Deleted },
                    Some(_) => if cfg!(feature = "mut_json_foreign_refusal_done") { JsonFate::Done } else { JsonFate::Conflict },
                },
                _ => JsonFate::Failed,
            },
        },
    }
}

/// A failed JSON PUT is reported done only when the key holds exactly the bytes sent.
pub proof fn thm_a_json_put_is_done_only_when_the_key_holds_its_bytes(e: PutErr, store: Option<Seq<u8>>, ours: Seq<u8>)
    ensures
        json_fate_spec(e, store, ours) is Done ==> store == Some(ours) && !(e is Definite),
{
}

/// Another writer's bytes under a refusal are a conflict, and a key that is gone is a concurrent delete: never a retry, never a recreate.
pub proof fn thm_a_refusal_is_a_conflict_over_other_bytes_and_a_delete_over_none(store: Option<Seq<u8>>, ours: Seq<u8>)
    ensures
        store is None ==> json_fate_spec(PutErr::Refused, store, ours) is Deleted,
        store is Some && store != Some(ours) ==> json_fate_spec(PutErr::Refused, store, ours) is Conflict,
{
}

/// A definite error is never re-read and never reported landed.
pub proof fn thm_a_definite_error_is_not_read_back(store: Option<Seq<u8>>, ours: Seq<u8>)
    ensures
        !reread_after_spec(PutErr::Definite),
        json_fate_spec(PutErr::Definite, store, ours) is Failed,
{
}

/// Liveness partner: a PUT that landed (the key holds the bytes sent) is the caller's, whether the client reported a refusal (its re-send met
/// its own write) or an error; the caller is not left with a conflict for its own write.
pub proof fn lemma_a_landed_json_put_is_done(e: PutErr, ours: Seq<u8>)
    requires
        !(e is Definite),
    ensures
        reread_after_spec(e),
        json_fate_spec(e, Some(ours), ours) is Done,
{
}

// ---- A failed publish ----

/// How a publish failed, as far as the writer's work is concerned (a `Rebase` or `Adopt` is not a failure: the publish goes on).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Failure {
    Fenced,
    Gone,
    Conflict,
    /// The backend gave no ETag to name the version read: the PUT was refused (`Mode::Refuse`).
    Unversioned,
    /// Every attempt to rebase onto the writer's own newer version was refused again (`attempts::Site::ManifestRebase`): terminal, not retried.
    Raced,
}

/// What a failed publish does to the writer's work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ending {
    /// The volume belongs to another holder or is gone: the writer's dirty blocks are dropped, its drain ends, its scheduler stops.
    Abandon,
    /// Nothing proves the writer superseded: stop, keep the dirty blocks, surface the failure.
    Halt,
}

pub open spec fn ending_spec(f: Failure) -> Ending {
    match f {
        Failure::Fenced | Failure::Gone => Ending::Abandon,
        Failure::Conflict => if cfg!(feature = "mut_own_conflict_ends_the_drain") { Ending::Abandon } else { Ending::Halt },
        Failure::Unversioned | Failure::Raced => Ending::Halt,
    }
}

/// The one rule the router's drain and the flush scheduler share.
pub fn ending_of(f: Failure) -> (e: Ending)
    ensures
        e == ending_spec(f),
{
    match f {
        Failure::Fenced | Failure::Gone => Ending::Abandon,
        Failure::Conflict => if cfg!(feature = "mut_own_conflict_ends_the_drain") { Ending::Abandon } else { Ending::Halt },
        Failure::Unversioned | Failure::Raced => Ending::Halt,
    }
}

/// Whether a failed publish latches the writer's `fenced` flag, so the write path stops acking writes that can never commit. Every failure does:
/// each ends the scheduler (`Abandon` or `Halt`), and a stopped scheduler with the write path still acking is the NEW-5 bug (writes acked and never
/// flushed until a re-attach). `publish_error` asks this, so a new failure kind cannot stop the scheduler and leave the latch off.
pub open spec fn latches_spec(f: Failure) -> bool {
    match f {
        Failure::Raced => !cfg!(feature = "mut_halt_without_fence"),
        Failure::Fenced | Failure::Gone | Failure::Conflict | Failure::Unversioned => true,
    }
}

pub fn latches_fence(f: Failure) -> (b: bool)
    ensures
        b == latches_spec(f),
{
    match f {
        Failure::Raced => !cfg!(feature = "mut_halt_without_fence"),
        Failure::Fenced | Failure::Gone | Failure::Conflict | Failure::Unversioned => true,
    }
}

/// A writer whose scheduler stops always stops acking: every failure's ending (`Abandon` or `Halt`) latches the fence, `Raced` included.
pub proof fn thm_every_failure_that_stops_the_scheduler_latches_the_fence(f: Failure)
    ensures
        ending_spec(f) == Ending::Abandon || ending_spec(f) == Ending::Halt,
        latches_spec(f),
{
}

/// The failure a resolution is, if it is one.
pub open spec fn failure_of(r: Resolution) -> Option<Failure> {
    match r {
        Resolution::Adopt | Resolution::Rebase => None,
        Resolution::Fenced => Some(Failure::Fenced),
        Resolution::Conflict => Some(Failure::Conflict),
        Resolution::Gone => Some(Failure::Gone),
    }
}

/// A publish that lost its rebase race for the bound's tries is terminal: the dirty blocks stay on the SSD and the failure is surfaced and
/// counted; the drain does not retry it (a retry re-sends the same PUTs against the same churn, and against a purge it would re-arm a create).
pub proof fn lemma_a_raced_publish_halts()
    ensures
        ending_spec(Failure::Raced) == Ending::Halt,
{
}

/// Only a foreign newer token or a purge abandons a writer's work: never its own lineage's version, a lower token's, or an unversioned object.
pub proof fn thm_only_a_foreign_newer_token_or_a_purge_abandons(store: Option<Seq<u8>>, ours: Seq<u8>, store_token: int, held_token: int)
    ensures
        ({
            let r = conflict_spec(store, ours, store_token, held_token);
            failure_of(r) is Some && ending_spec(failure_of(r)->0) == Ending::Abandon ==> store is None || (held_token != 0
                && store_token > held_token)
        }),
{
}

/// Liveness partner: a different version under the writer's own token is never a failure (the publish rebases and goes on), whichever
/// bytes the store holds.
pub proof fn lemma_an_own_lineage_version_is_not_a_failure(store: Seq<u8>, ours: Seq<u8>, store_token: int, held_token: int)
    requires
        held_token != 0,
        store_token == held_token,
    ensures
        failure_of(conflict_spec(Some(store), ours, store_token, held_token)) is None,
{
}

/// A backend that names no version is refused and the writer's work is kept.
pub proof fn lemma_an_unversioned_refusal_keeps_the_work()
    ensures
        ending_spec(Failure::Unversioned) == Ending::Halt,
{
}

// ---- A cached manifest ----

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheVerdict {
    /// The cached manifest is the store's current object.
    Serve,
    /// Fetch it from the store.
    Fetch,
}

/// What a HEAD of the object returned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Head<'a> {
    Absent,
    NoEtag,
    Etag(&'a [u8]),
}

pub open spec fn head_spec(h: Head<'_>) -> Option<Option<Seq<u8>>> {
    match h {
        Head::Absent => None,
        Head::NoEtag => Some(None),
        Head::Etag(e) => Some(Some(e@)),
    }
}

/// `cached`: the ETag the cached entry was fetched at; `store`: the HEAD now (`None`: not there; `Some(None)`: there, no ETag).
pub open spec fn verdict_spec(cached: Option<Seq<u8>>, store: Option<Option<Seq<u8>>>) -> CacheVerdict {
    if cfg!(feature = "mut_cache_serves_unchecked") && cached is Some {
        CacheVerdict::Serve
    } else {
        match (cached, store) {
            (Some(c), Some(Some(s))) => if c == s { CacheVerdict::Serve } else { CacheVerdict::Fetch },
            _ => CacheVerdict::Fetch,
        }
    }
}

pub fn cache_verdict(cached: Option<&[u8]>, store: Head<'_>) -> (v: CacheVerdict)
    ensures
        v == verdict_spec(opt_view(cached), head_spec(store)),
{
    if cfg!(feature = "mut_cache_serves_unchecked") && cached.is_some() {
        return CacheVerdict::Serve;
    }
    match (cached, store) {
        (Some(c), Head::Etag(s)) => if bytes_eq(c, s) { CacheVerdict::Serve } else { CacheVerdict::Fetch },
        _ => CacheVerdict::Fetch,
    }
}

// ---- The model ----

/// One version of the object: its ETag, its bytes, and the fence token the bytes name.
pub struct Ver {
    pub etag: Seq<u8>,
    pub content: Seq<u8>,
    pub token: int,
}

/// One writer of the key: this node's flush, another node's, a bless, a seize, a fork's first put. Each holds what it last read or wrote.
pub struct Wr {
    pub view: Seen,
    pub view_etag: Seq<u8>,
    pub known: Seq<u8>,
    pub held: int,
    /// The writer's terminal answers: fenced by a newer token, or by another writer's version (it stops acking writes: `publish_error`), or
    /// the object was deleted under it.
    pub fenced: bool,
    pub gone: bool,
}

pub struct World {
    /// The object in the store.
    pub head: Option<Ver>,
    /// Whether the backend returns ETags.
    pub etags: bool,
    /// Every ETag the store ever issued, and the bytes it names (E-s3-etag-content: an ETag names one byte string; the same bytes may carry the
    /// same ETag again, which is the A-B-A case).
    pub issued: Map<Seq<u8>, Seq<u8>>,
    /// Every writer of the key, by id.
    pub ws: Map<int, Wr>,
    /// One node's cache of the object: the version it was fetched at.
    pub cache: Option<Ver>,
}

/// `etag` is the ETag the store issues to the PUT the event makes. It is new, or names these same bytes (E-s3-etag-content): an event that
/// would give it to other bytes does not happen.
pub enum Event {
    /// Writer `w` reads the object (a load, a reload, a re-attach): a fresh writer.
    Attach { w: int },
    /// Writer `w` publishes `content`.
    Publish { w: int, content: Seq<u8>, etag: Seq<u8> },
    /// Writer `w`'s PUT lands and its response is lost: it holds what it held.
    LostResponse { w: int, content: Seq<u8>, etag: Seq<u8> },
    /// The object is deleted.
    Purge,
    /// A fork reads the node's cache.
    ForkRead,
    /// Writer `w`'s create-only PUT races a DELETE of the key (a purge, a fork rollback): the DELETE wins, S3 refuses the PUT with 409.
    DeleteDuringPut { w: int, content: Seq<u8> },
}

pub open spec fn fresh(w: World, etag: Seq<u8>, content: Seq<u8>) -> bool {
    !w.issued.contains_key(etag) || w.issued[etag] == content
}

pub open spec fn commit(w: World, id: int, content: Seq<u8>, etag: Seq<u8>, lost: bool) -> World {
    let me = w.ws[id];
    let put = Ver { etag, content, token: me.held };
    let ws = if lost {
        w.ws
    } else {
        w.ws.insert(id, Wr { view: seen_spec(true, w.etags), view_etag: etag, known: content, ..me })
    };
    World { head: Some(put), issued: w.issued.insert(etag, content), ws, ..w }
}

/// The store refused the PUT: the writer re-reads and decides.
pub open spec fn conflict(w: World, id: int, content: Seq<u8>, refusal: Refusal) -> World {
    let me = w.ws[id];
    match w.head {
        None => match absent_spec(refusal) {
            AbsentVerdict::Purged => World { ws: w.ws.insert(id, Wr { gone: true, ..me }), ..w },
            AbsentVerdict::Retry => w,
        },
        Some(h) => match conflict_spec(Some(h.content), content, h.token, me.held) {
            Resolution::Adopt => World {
                ws: w.ws.insert(id, Wr { view: seen_spec(true, w.etags), view_etag: h.etag, known: content, ..me }),
                ..w
            },
            Resolution::Rebase => World {
                ws: w.ws.insert(id, Wr { view: seen_spec(true, w.etags), view_etag: h.etag, known: h.content, ..me }),
                ..w
            },
            Resolution::Fenced | Resolution::Conflict => World { ws: w.ws.insert(id, Wr { fenced: true, ..me }), ..w },
            Resolution::Gone => World { ws: w.ws.insert(id, Wr { gone: true, ..me }), ..w },
        },
    }
}

pub open spec fn publish(w: World, id: int, content: Seq<u8>, etag: Seq<u8>, lost: bool) -> World {
    let me = w.ws[id];
    if !fresh(w, etag, content) || me.fenced || me.gone {
        w
    } else {
        match publish_spec(me.view) {
            Mode::Refuse => w,
            Mode::CreateOnly => if w.head is None { commit(w, id, content, etag, lost) } else { conflict(w, id, content, Refusal::CreateConflict) },
            Mode::Conditional => match w.head {
                Some(h) => if h.etag == me.view_etag { commit(w, id, content, etag, lost) } else { conflict(w, id, content, Refusal::KeyExisted) },
                None => conflict(w, id, content, Refusal::KeyExisted),
            },
            Mode::Overwrite => commit(w, id, content, etag, lost),
        }
    }
}

/// What a HEAD of the object returns (E-s3-head-current: the current version).
pub open spec fn store_head(w: World) -> Option<Option<Seq<u8>>> {
    match w.head {
        None => None,
        Some(h) => if w.etags { Some(Some(h.etag)) } else { Some(None) },
    }
}

/// A fork reads the cache: the manifest it is served (None: none), and the cache after.
pub open spec fn fork_read(w: World) -> (World, Option<Seq<u8>>) {
    let cached = match w.cache {
        Some(c) => Some(c.etag),
        None => None,
    };
    match (verdict_spec(cached, store_head(w)), w.cache) {
        (CacheVerdict::Serve, Some(c)) => (w, Some(c.content)),
        _ => match w.head {
            None => (World { cache: None, ..w }, None),
            Some(h) => (World { cache: if w.etags { Some(h) } else { None }, ..w }, Some(h.content)),
        },
    }
}

pub open spec fn fresh_writer(held: int) -> Wr {
    Wr { view: Seen::Absent, view_etag: Seq::empty(), known: Seq::empty(), held, fenced: false, gone: false }
}

pub open spec fn step(w: World, e: Event) -> World {
    match e {
        Event::Attach { w: id } => {
            let me = w.ws[id];
            match w.head {
                None => World { ws: w.ws.insert(id, Wr { view: Seen::Absent, known: Seq::empty(), fenced: false, gone: false, ..me }), ..w },
                Some(h) => World {
                    ws: w.ws.insert(
                        id,
                        Wr { view: seen_spec(true, w.etags), view_etag: h.etag, known: h.content, fenced: false, gone: false, ..me },
                    ),
                    ..w
                },
            }
        },
        Event::Publish { w: id, content, etag } => publish(w, id, content, etag, false),
        Event::LostResponse { w: id, content, etag } => publish(w, id, content, etag, true),
        Event::Purge => World { head: None, ..w },
        Event::ForkRead => fork_read(w).0,
        Event::DeleteDuringPut { w: id, content } => {
            let me = w.ws[id];
            if me.view is Absent && !me.fenced && !me.gone {
                conflict(World { head: None, ..w }, id, content, Refusal::CreateConflict)
            } else {
                w
            }
        },
    }
}

/// The invariant, over every writer: every ETag held names the bytes held; the writers' ETags and the cache's name what the store issued.
pub open spec fn inv(w: World) -> bool {
    &&& forall|i: int| #[trigger] w.ws.dom().contains(i)
    &&& w.head is Some ==> w.issued.contains_key(w.head->0.etag) && w.issued[w.head->0.etag] == w.head->0.content
    &&& forall|i: int| (#[trigger] w.ws[i]).view is Versioned ==> w.etags && w.issued.contains_key(w.ws[i].view_etag)
        && w.issued[w.ws[i].view_etag] == w.ws[i].known
    &&& w.cache is Some ==> w.issued.contains_key(w.cache->0.etag) && w.issued[w.cache->0.etag] == w.cache->0.content
}

/// No writer has read anything, the store holds nothing: the start of every run.
pub open spec fn initial(w: World) -> bool {
    &&& w.head is None
    &&& w.issued == Map::<Seq<u8>, Seq<u8>>::empty()
    &&& forall|i: int| #[trigger] w.ws.dom().contains(i) && w.ws[i].view is Absent
    &&& w.cache is None
}

pub proof fn lemma_the_start_is_in_the_invariant(w: World)
    requires
        initial(w),
    ensures
        inv(w),
{
    assert forall|i: int| (#[trigger] w.ws[i]).view is Versioned implies w.etags && w.issued.contains_key(w.ws[i].view_etag)
        && w.issued[w.ws[i].view_etag] == w.ws[i].known by {
        assert(w.ws.dom().contains(i));
    }
}

pub proof fn lemma_every_event_keeps_the_invariant(w: World, e: Event)
    requires
        inv(w),
    ensures
        inv(step(w, e)),
{
    let n = step(w, e);
    match e {
        Event::Attach { w: id } => {
            assert forall|i: int| #[trigger] n.ws.dom().contains(i) by {}
            assert forall|i: int| (#[trigger] n.ws[i]).view is Versioned implies n.etags && n.issued.contains_key(n.ws[i].view_etag)
                && n.issued[n.ws[i].view_etag] == n.ws[i].known by {
                if i != id {
                    assert(n.ws[i] == w.ws[i]);
                }
            }
        },
        Event::Publish { w: id, content, etag } => {
            lemma_publish_keeps_the_invariant(w, id, content, etag, false);
        },
        Event::LostResponse { w: id, content, etag } => {
            lemma_publish_keeps_the_invariant(w, id, content, etag, true);
        },
        Event::Purge => {},
        Event::ForkRead => {},
        Event::DeleteDuringPut { w: id, content } => {
            let me = w.ws[id];
            if me.view is Absent && !me.fenced && !me.gone {
                let d = World { head: None, ..w };
                assert(inv(d));
                lemma_conflict_keeps_the_invariant(d, id, content, Refusal::CreateConflict);
            }
        },
    }
}

proof fn lemma_commit_keeps_the_invariant(w: World, id: int, content: Seq<u8>, etag: Seq<u8>, lost: bool)
    requires
        inv(w),
        fresh(w, etag, content),
        !lost ==> w.etags || true,
    ensures
        inv(commit(w, id, content, etag, lost)),
{
    let n = commit(w, id, content, etag, lost);
    assert forall|i: int| #[trigger] n.ws.dom().contains(i) by {}
    assert forall|i: int| (#[trigger] n.ws[i]).view is Versioned implies n.etags && n.issued.contains_key(n.ws[i].view_etag)
        && n.issued[n.ws[i].view_etag] == n.ws[i].known by {
        if i != id || lost {
            assert(n.ws[i] == w.ws[i]);
            let k = w.ws[i].view_etag;
            assert(w.issued.contains_key(k));
            if k == etag {
                assert(w.issued[etag] == content);
            }
        }
    }
    if n.cache is Some {
        let k = w.cache->0.etag;
        if k == etag {
            assert(w.issued[etag] == content);
        }
    }
}

proof fn lemma_publish_keeps_the_invariant(w: World, id: int, content: Seq<u8>, etag: Seq<u8>, lost: bool)
    requires
        inv(w),
    ensures
        inv(publish(w, id, content, etag, lost)),
{
    let me = w.ws[id];
    if fresh(w, etag, content) && !me.fenced && !me.gone {
        match publish_spec(me.view) {
            Mode::Refuse => {},
            Mode::CreateOnly => {
                if w.head is None {
                    lemma_commit_keeps_the_invariant(w, id, content, etag, lost);
                } else {
                    lemma_conflict_keeps_the_invariant(w, id, content, Refusal::CreateConflict);
                }
            },
            Mode::Conditional => match w.head {
                Some(h) => {
                    if h.etag == me.view_etag {
                        lemma_commit_keeps_the_invariant(w, id, content, etag, lost);
                    } else {
                        lemma_conflict_keeps_the_invariant(w, id, content, Refusal::KeyExisted);
                    }
                },
                None => lemma_conflict_keeps_the_invariant(w, id, content, Refusal::KeyExisted),
            },
            Mode::Overwrite => {
                lemma_commit_keeps_the_invariant(w, id, content, etag, lost);
            },
        }
    }
}

proof fn lemma_conflict_keeps_the_invariant(w: World, id: int, content: Seq<u8>, refusal: Refusal)
    requires
        inv(w),
    ensures
        inv(conflict(w, id, content, refusal)),
{
    let n = conflict(w, id, content, refusal);
    assert forall|i: int| #[trigger] n.ws.dom().contains(i) by {}
    assert forall|i: int| (#[trigger] n.ws[i]).view is Versioned implies n.etags && n.issued.contains_key(n.ws[i].view_etag)
        && n.issued[n.ws[i].view_etag] == n.ws[i].known by {
        if i != id {
            assert(n.ws[i] == w.ws[i]);
        }
    }
}

/// M: through every event of every writer (`inv` is inductive over this node's flush, another node's, a bless, a seize, a fork's first put,
/// another owner's publish, purge and recreate, a lost response, a retry), a PUT by a writer that read a version replaced exactly the version
/// it read, whose bytes the writer holds: it never replaces a version it did not read. An ETag that names the same bytes again (A-B-A: the
/// object was replaced and then put back) is harmless: the bytes replaced are the bytes held.
pub proof fn thm_a_versioned_publish_replaces_only_the_version_its_writer_read(w: World, id: int, content: Seq<u8>, etag: Seq<u8>, lost: bool)
    requires
        inv(w),
        w.ws[id].view is Versioned,
    ensures
        ({
            let w2 = publish(w, id, content, etag, lost);
            let me = w.ws[id];
            w2.head != w.head ==> w.head is Some && w.head->0.etag == me.view_etag && w.head->0.content == me.known
        }),
{
    let me = w.ws[id];
    if w.head is Some && w.head->0.etag == me.view_etag {
        assert(w.issued[w.head->0.etag] == w.head->0.content);
        assert(w.issued[me.view_etag] == me.known);
    }
}

/// M-1: a writer that read the object as absent never replaces an existing object (its PUT is create-only).
pub proof fn thm_a_first_put_never_replaces(w: World, id: int, content: Seq<u8>, etag: Seq<u8>, lost: bool)
    requires
        inv(w),
        w.ws[id].view is Absent,
        w.head is Some,
    ensures
        publish(w, id, content, etag, lost).head == w.head,
{
}

/// M-5: a writer that read an object the store gave no ETag for (any writer, on a backend that returns none) never replaces it.
pub proof fn thm_a_publish_over_an_unversioned_object_is_refused(w: World, id: int, content: Seq<u8>, etag: Seq<u8>, lost: bool)
    requires
        inv(w),
        w.ws[id].view is Unversioned,
    ensures
        publish(w, id, content, etag, lost).head == w.head,
{
}

/// M-3, M-4: a cached manifest a fork is served is the object the store holds at that moment.
pub proof fn thm_a_cache_serves_only_a_version_the_store_holds(w: World)
    requires
        inv(w),
    ensures
        fork_read(w).1 is Some ==> w.head is Some && fork_read(w).1->0 == w.head->0.content,
{
}

/// Liveness of the conflict path (M-2): a PUT that landed and whose response was lost is adopted by the retry (no second write); the writer is
/// then caught up, and its next publish lands.
pub proof fn lemma_a_lost_response_is_adopted_not_wedged(w: World, id: int, content: Seq<u8>, e1: Seq<u8>, next_content: Seq<u8>, e2: Seq<u8>, e3: Seq<u8>)
    requires
        inv(w),
        w.etags,
        !w.ws[id].fenced && !w.ws[id].gone,
        (w.ws[id].view is Versioned && w.head is Some && w.head->0.etag == w.ws[id].view_etag) || (w.ws[id].view is Absent && w.head is None),
        fresh(w, e1, content),
        e2 != e1,
        !w.issued.contains_key(e2),
        e3 != e1 && e3 != e2,
        !w.issued.contains_key(e3),
        w.ws[id].held == 0 || w.head is None || w.head->0.token <= w.ws[id].held,
    ensures
        ({
            let lost = publish(w, id, content, e1, true);
            let retried = publish(lost, id, content, e2, false);
            let next = publish(retried, id, next_content, e3, false);
            &&& retried.head is Some && retried.head->0.content == content
            &&& retried.ws[id].view is Versioned && retried.ws[id].view_etag == retried.head->0.etag && retried.ws[id].known == content
            &&& !retried.ws[id].fenced && !retried.ws[id].gone
            &&& next.head is Some && next.head->0.content == next_content
        }),
{
}

/// Liveness of the rebase: a PUT that landed with its response lost, and a next pass with newer bytes under the same non-zero token: the
/// refusal rebases onto the store's version (it is the writer's own), the writer is not fenced, and the publish then lands the newer bytes.
pub proof fn lemma_a_lost_response_then_newer_bytes_is_rebased_not_fenced(
    w: World,
    id: int,
    b1: Seq<u8>,
    e1: Seq<u8>,
    b2: Seq<u8>,
    e2: Seq<u8>,
)
    requires
        inv(w),
        w.etags,
        !w.ws[id].fenced && !w.ws[id].gone,
        w.ws[id].view is Versioned && w.head is Some && w.head->0.etag == w.ws[id].view_etag,
        w.ws[id].held != 0,
        w.head->0.token <= w.ws[id].held,
        b1 != b2,
        fresh(w, e1, b1),
        e2 != e1,
        !w.issued.contains_key(e2),
    ensures
        ({
            let lost = publish(w, id, b1, e1, true);
            let refused = publish(lost, id, b2, e2, false);
            let retried = publish(refused, id, b2, e2, false);
            &&& !refused.ws[id].fenced && !refused.ws[id].gone
            &&& retried.head is Some && retried.head->0.content == b2
            &&& !retried.ws[id].fenced && !retried.ws[id].gone
        }),
{
}

/// Liveness of the refusals (M-5 and the Conflict verdict) under FA-no-interleave (no other writer publishes between a writer's read and its
/// next publish: its read is then the current version): a writer that is refused, conflicted or fenced re-attaches (reads the current
/// object); where the backend returns ETags that read is versioned, or absent, and its next publish lands.
pub proof fn lemma_a_refused_writer_exits_by_re_attaching(w: World, id: int, content: Seq<u8>, etag: Seq<u8>)
    requires
        inv(w),
        w.etags,
        fresh(w, etag, content),
    ensures
        ({
            let read = step(w, Event::Attach { w: id });
            let after = publish(read, id, content, etag, false);
            &&& read.ws[id].view is Versioned || (read.ws[id].view is Absent && w.head is None)
            &&& !read.ws[id].fenced && !read.ws[id].gone
            &&& after.head is Some && after.head->0.content == content
        }),
{
}

/// Liveness of the cache refusal: a manifest fetched at the store's current ETag is served by the next read, until the object changes.
pub proof fn lemma_an_unchanged_entry_is_served(w: World)
    requires
        inv(w),
        w.etags,
        w.head is Some,
    ensures
        ({
            let (w1, _) = fork_read(w);
            let (_, served) = fork_read(w1);
            served == Some(w.head->0.content)
        }),
{
}


// ---- An absent object after a refused PUT: a delete won ----

/// How the store refused the PUT. S3 refuses a create-only PUT with 412 when the key exists, and with 409 ConditionalRequestConflict when a
/// DELETE of the key succeeded before the conditional write completed (the S3 conditional-writes documentation); `object_store` maps the 409 to
/// `AlreadyExists`. A conditional (If-Match) PUT is refused with 412 when the version changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    /// 412: the key existed (and now is not the version read).
    KeyExisted,
    /// 409 on a create-only PUT: a concurrent DELETE won.
    CreateConflict,
}

/// What a re-read that finds the object ABSENT after a refused PUT means. On a volume manifest the only deleters are the purge
/// (`purge_s3_state`) and a fork rollback, so an absent re-read after either refusal is a delete that happened: `Purged`, and the writer is
/// abandoned. `Retry` is never returned; the model has it so a mutant can (a retry re-creates a purged volume).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AbsentVerdict {
    /// A purge (or rollback) deleted the object: abandon (`Resolution::Gone`, `ManifestGone`).
    Purged,
    /// Re-send the create-only PUT. No decision returns it.
    Retry,
}

pub open spec fn absent_spec(refusal: Refusal) -> AbsentVerdict {
    if refusal is CreateConflict && cfg!(feature = "mut_create_conflict_retries") {
        AbsentVerdict::Retry
    } else {
        AbsentVerdict::Purged
    }
}

pub fn absent_after_refusal(refusal: Refusal) -> (r: AbsentVerdict)
    ensures
        r == absent_spec(refusal),
{
    if matches!(refusal, Refusal::CreateConflict) && cfg!(feature = "mut_create_conflict_retries") {
        AbsentVerdict::Retry
    } else {
        AbsentVerdict::Purged
    }
}

/// Both refusals, 409-then-absent and 412-then-absent, give Gone: an absent re-read is a delete, never a retry.
pub proof fn thm_an_absent_reread_after_any_refusal_is_a_purge(refusal: Refusal)
    ensures
        absent_spec(refusal) == AbsentVerdict::Purged,
        absent_spec(Refusal::CreateConflict) == AbsentVerdict::Purged,
        absent_spec(Refusal::KeyExisted) == AbsentVerdict::Purged,
{
}

/// The model's schedule (purge DELETE racing a create-only first PUT): the writer is abandoned and the purged key is not re-created.
pub proof fn thm_a_delete_during_a_create_only_put_abandons_and_never_recreates(w: World, id: int, content: Seq<u8>)
    requires
        inv(w),
        w.ws[id].view is Absent,
        !w.ws[id].fenced && !w.ws[id].gone,
    ensures
        ({
            let n = step(w, Event::DeleteDuringPut { w: id, content });
            n.head is None && n.ws[id].gone
        }),
{
}

/// Liveness partner: an abandoned writer that re-attaches reads the (absent) object and its next publish is a create-only PUT that lands:
/// the volume is re-created by an explicit attach, never by a retry inside the refused publish.
///
/// Scope: liveness only. It is not a guarantee that a purged name stays gone: an attach that runs after a purge re-creates the key (the
/// pre-existing cross-node residual, `router.rs` `Ok(None)` sets `Seen::Absent` then a create-only stamp); the tomb wiring closes that.
pub proof fn lemma_an_abandoned_writer_exits_by_re_attaching(w: World, id: int, content: Seq<u8>, etag: Seq<u8>)
    requires
        inv(w),
        w.head is None,
        fresh(w, etag, content),
    ensures
        ({
            let read = step(w, Event::Attach { w: id });
            let after = publish(read, id, content, etag, false);
            !read.ws[id].gone && after.head is Some && after.head->0.content == content
        }),
{
}

} // verus!

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_first_put_never_replaces_an_object() {
        assert_eq!(publish_mode(seen_of(false, false)), Mode::CreateOnly);
        assert_eq!(publish_mode(seen_of(false, true)), Mode::CreateOnly);
        assert_eq!(publish_mode(seen_of(true, true)), Mode::Conditional);
    }

    #[test]
    fn a_publish_over_an_object_with_no_etag_is_refused() {
        assert_eq!(seen_of(true, false), Seen::Unversioned);
        assert_eq!(publish_mode(seen_of(true, false)), Mode::Refuse);
    }

    #[test]
    fn a_lost_response_is_adopted_on_the_retry() {
        assert_eq!(on_conflict(Some(b"manifest-7"), b"manifest-7", 5, 5), Resolution::Adopt);
        // An unfenced writer's own landed PUT is adopted too.
        assert_eq!(on_conflict(Some(b"manifest-7"), b"manifest-7", 0, 0), Resolution::Adopt);
    }

    /// `mut_ambiguous_not_landed`: an errored PUT whose bytes the store holds took effect; any other bytes, or none, did not.
    #[test]
    fn an_errored_put_that_landed_is_owned() {
        assert_eq!(on_ambiguous(Some(b"manifest-7"), b"manifest-7"), Landing::Landed);
        assert_eq!(on_ambiguous(Some(b"theirs"), b"manifest-7"), Landing::NotLanded, "a foreign version is never adopted through an error");
        assert_eq!(on_ambiguous(None, b"manifest-7"), Landing::NotLanded);
    }

    #[test]
    fn a_foreign_version_is_a_conflict_not_adopted() {
        assert_eq!(on_conflict(Some(b"theirs"), b"ours", 5, 5), Resolution::Rebase, "own lineage: rebase, not a conflict");
        assert_eq!(on_conflict(Some(b"theirs"), b"ours", 4, 5), Resolution::Conflict);
        assert_eq!(on_conflict(Some(b"theirs"), b"ours", 0, 0), Resolution::Conflict, "an unfenced writer cannot name its own lineage");
        assert_eq!(on_conflict(Some(b"theirs"), b"ours", 9, 0), Resolution::Conflict);
        assert_eq!(on_conflict(Some(b"theirs"), b"ours", 6, 5), Resolution::Fenced);
        assert_eq!(on_conflict(None, b"ours", 6, 5), Resolution::Gone);
    }

    /// `mut_own_conflict_ends_the_drain`: a refusal under the writer's own lineage never abandons its work.
    #[test]
    fn only_a_foreign_newer_token_or_a_purge_abandons() {
        assert_eq!(ending_of(Failure::Fenced), Ending::Abandon);
        assert_eq!(ending_of(Failure::Gone), Ending::Abandon);
        assert_eq!(ending_of(Failure::Conflict), Ending::Halt);
        assert_eq!(ending_of(Failure::Unversioned), Ending::Halt);
        // Own lineage resolves to Rebase, which is no failure at all.
        assert_eq!(on_conflict(Some(b"newer-own"), b"ours", 5, 5), Resolution::Rebase);
    }

    #[test]
    fn a_cached_manifest_is_served_only_at_the_stores_etag() {
        assert_eq!(cache_verdict(Some(b"e1"), Head::Etag(b"e1")), CacheVerdict::Serve);
        assert_eq!(cache_verdict(Some(b"e1"), Head::Etag(b"e2")), CacheVerdict::Fetch);
        assert_eq!(cache_verdict(Some(b"e1"), Head::NoEtag), CacheVerdict::Fetch);
        assert_eq!(cache_verdict(Some(b"e1"), Head::Absent), CacheVerdict::Fetch);
        assert_eq!(cache_verdict(None, Head::Etag(b"e1")), CacheVerdict::Fetch);
    }
}
