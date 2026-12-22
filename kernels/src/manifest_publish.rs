//! How a volume's manifest object is replaced, and when a node's cached copy of a manifest may be served, as pure functions proven with
//! Verus, called verbatim by `glidefs`'s `ContentStore::publish_manifest` (every writer of `manifests/{name}`: the flush, the attach fence's
//! seize, `publish_tag`, a fork's first put, `glidefs bless`) and by `ExportRouter::create_export_inner` (the base manifest through `BaseCache`).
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
//! * [`verdict_spec`]: the model's cached-manifest read (the production decision is `cache_kernel::serve`, over the store's own answer to a
//!   conditional GET): a cached manifest is served only when its ETag equals the store's current ETag; else it is fetched.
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
//! `mut_adopt_foreign` (a conflict adopts another writer's version), `mut_ambiguous_not_landed` (an errored PUT that landed is reported failed).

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

/// Whether a failure proves the writer's volume has a newer owner or is gone: the only two cases a caller may be told `superseded`, on which it
/// releases the export and drops what was not published. A purge proves itself (`Gone`). `Fenced` proves it only when a newer token was seen
/// (`newer_seen`): a write path latched for any other reason refuses with the same error, and nothing says another node holds the volume.
/// The liveness half is the other direction of the `iff`: a purged volume and a seen newer token are always said.
///
/// Mutation: `mut_latched_fence_says_superseded` says it for any latched writer.
pub fn says_superseded(f: Failure, newer_seen: bool) -> (b: bool)
    ensures
        b <==> (f == Failure::Gone || (f == Failure::Fenced && newer_seen)),
{
    match f {
        Failure::Gone => true,
        Failure::Fenced => newer_seen || cfg!(feature = "mut_latched_fence_says_superseded"),
        Failure::Conflict | Failure::Unversioned | Failure::Raced => false,
    }
}

/// Whether a head found absent may be told as `Gone` (`superseded ... or was purged`): only to a writer that had held it. The row's text: a
/// create whose head write left nothing at the name made nothing, so nothing of it was purged; it answers a failure that may pass. The
/// liveness half is the other direction: a writer that held a head is always told it is gone.
///
/// Mutation: `mut_create_absent_is_gone` says it to a create.
pub fn gone_may_be_said(held_a_head: bool) -> (b: bool)
    ensures
        b <==> held_a_head,
{
    held_a_head || cfg!(feature = "mut_create_absent_is_gone")
}

/// Whether a writer that holds no head (so no pack slot either) is refused as a fenced writer, not as one that forgot to attach: exactly when
/// it is latched. A handoff successor latches a superseded export without ever reading its head into the cache. The refusal then says
/// `superseded` only under [`says_superseded`].
///
/// Mutation: `mut_unheld_is_not_fenced` answers the missing head or slot, which reads as a failure that may pass.
pub fn unheld_is_fenced(latched: bool) -> (b: bool)
    ensures
        b <==> latched,
{
    latched && !cfg!(feature = "mut_unheld_is_not_fenced")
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

/// The model of a revalidated cache read (production decides it in the store, by `If-None-Match`, and acts on the answer through
/// `cache_kernel::serve`). `cached`: the ETag the cached entry was fetched at; `store`: the object now (`None`: not there; `Some(None)`: there, no ETag).
pub open spec fn verdict_spec(cached: Option<Seq<u8>>, store: Option<Option<Seq<u8>>>) -> CacheVerdict {
    match (cached, store) {
        (Some(c), Some(Some(s))) => if c == s { CacheVerdict::Serve } else { CacheVerdict::Fetch },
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

// ---- K7: the head register's conflict rows (F1: one SlotLost per attach, a second equal-token commit is a live peer) ----
//
// Design v5.1 s4.3. The inputs are plain data: the head the store holds now (`stored`, a fresh read), the head this writer sent (`ours`), the
// token it holds (`held`, 0 is the unfenced 0/0 holder), `v_own` (the version this writer last wrote or adopted, F2 `Owned`) and `v_a` (the
// version it adopted at its attach or create, never moved by its own later writes). A `HeadView` is a head reduced to the fields the rows read:
// `ver` makes the bytes (so the ETag) unique within an incarnation; `man` is the manifest's digest; `rest` digests every other field
// (def, indexed, cut_hw, life), so two views are equal iff the head bytes are.
//
// Kernel-ahead-of-wiring: `on_conflict` above is still the production decision at `ContentStore::publish_manifest` (it holds an ETag and the
// manifest bytes, not a head register). `head_on_conflict` is its replacement for the head register; the wiring PR deletes `on_conflict`,
// `conflict_spec`, `Resolution`, `Failure`, `Ending` and the rows of the old model that name them (clean break, no dual path).

/// A head, as far as the conflict rows read it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HeadView {
    pub inc: u128,
    pub ver: u64,
    pub tok: u128,
    pub published: u64,
    pub man: u128,
    pub rest: u128,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeadResolution {
    /// The store holds the bytes this writer sent: the PUT landed, its reply was lost. `V_own := stored`.
    Adopt,
    /// The head is absent or another incarnation's (a purge, or a re-created name): abandon.
    Gone,
    /// A strictly newer non-zero-held token owns the head: abandon.
    Fenced,
    /// A token the writer cannot name its own (held 0 below the store, or a store token below the held one): halt.
    Conflict,
    /// Only `def`, `indexed` or `cut_hw` moved (published and manifest equal V_own's): `V_own := stored`, re-run the step on it.
    Rebase,
    /// Exactly the one foreign commit a dead predecessor's in-flight CAS on `V_a` can land: rebuild from the stored head, re-stage
    /// `restage_plan`. `V_own := stored`; `V_a` does not move.
    SlotLost,
    /// Any other equal-token foreign commit: a live second writer. Halt loudly, merge nothing.
    LivePeer,
}

/// The one foreign commit on `V_a`: this process has written nothing since its attach, and the head is one version and one slot past `V_a`.
pub open spec fn one_commit_on_v_a(s: HeadView, v_own: HeadView, v_a: HeadView) -> bool {
    &&& v_own == v_a
    &&& s.ver == v_a.ver + 1
    &&& s.published == v_a.published + 1
}

pub open spec fn rebase_shape(s: HeadView, v_own: HeadView) -> bool {
    if cfg!(feature = "mut_rebase_when_manifest_moved") {
        s.published == v_own.published
    } else {
        s.published == v_own.published && s.man == v_own.man
    }
}

pub open spec fn slot_lost_shape(s: HeadView, held: u128, v_own: HeadView, v_a: HeadView) -> bool {
    if cfg!(feature = "mut_slot_lost_unbounded") {
        true
    } else {
        one_commit_on_v_a(s, v_own, v_a)
    }
}

/// The rows of s4.3, in order.
pub open spec fn head_conflict_spec(stored: Option<HeadView>, ours: HeadView, held: u128, v_own: HeadView, v_a: HeadView) -> HeadResolution {
    match stored {
        None => HeadResolution::Gone,
        Some(s) => if s == ours {
            HeadResolution::Adopt
        } else if s.inc != ours.inc {
            HeadResolution::Gone
        } else if held != 0 && s.tok > held {
            HeadResolution::Fenced
        } else if s.tok != held || (cfg!(feature = "mut_zero_held_conflict_halts") && held == 0) {
            // `mut_zero_held_conflict_halts` is origin/main's `on_conflict`: an unfenced (held 0) writer cannot name its own lineage, so every
            // foreign commit under it is a Conflict, ahead of the Rebase and SlotLost rows.
            HeadResolution::Conflict
        } else if rebase_shape(s, v_own) {
            HeadResolution::Rebase
        } else if slot_lost_shape(s, held, v_own, v_a) {
            HeadResolution::SlotLost
        } else {
            HeadResolution::LivePeer
        },
    }
}

fn head_eq(a: &HeadView, b: &HeadView) -> (r: bool)
    ensures
        r == (*a == *b),
{
    a.inc == b.inc && a.ver == b.ver && a.tok == b.tok && a.published == b.published && a.man == b.man && a.rest == b.rest
}

fn one_commit_on_v_a_exec(s: &HeadView, v_own: &HeadView, v_a: &HeadView) -> (r: bool)
    ensures
        r == one_commit_on_v_a(*s, *v_own, *v_a),
{
    head_eq(v_own, v_a) && v_a.ver != u64::MAX && s.ver == v_a.ver + 1 && v_a.published != u64::MAX && s.published == v_a.published + 1
}

pub fn head_on_conflict(stored: Option<HeadView>, ours: HeadView, held: u128, v_own: HeadView, v_a: HeadView) -> (r: HeadResolution)
    ensures
        r == head_conflict_spec(stored, ours, held, v_own, v_a),
{
    match stored {
        None => HeadResolution::Gone,
        Some(s) => {
            if head_eq(&s, &ours) {
                HeadResolution::Adopt
            } else if s.inc != ours.inc {
                HeadResolution::Gone
            } else if held != 0 && s.tok > held {
                HeadResolution::Fenced
            } else if s.tok != held || (cfg!(feature = "mut_zero_held_conflict_halts") && held == 0) {
                HeadResolution::Conflict
            } else if if cfg!(feature = "mut_rebase_when_manifest_moved") {
                s.published == v_own.published
            } else {
                s.published == v_own.published && s.man == v_own.man
            } {
                HeadResolution::Rebase
            } else if if cfg!(feature = "mut_slot_lost_unbounded") {
                true
            } else {
                one_commit_on_v_a_exec(&s, &v_own, &v_a)
            } {
                HeadResolution::SlotLost
            } else {
                HeadResolution::LivePeer
            }
        },
    }
}

/// How a refused publish ends the writer's work (a `Adopt`, `Rebase` or `SlotLost` is not a failure: the flush goes on, after a re-stage for
/// the last).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeadFailure {
    Fenced,
    Gone,
    Conflict,
    LivePeer,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeadEnding {
    /// Another holder owns the volume or it is gone: drop the dirty blocks, end the drain, stop the scheduler.
    Abandon,
    /// Nothing proves the writer superseded: stop, keep the dirty blocks on the SSD, surface the error.
    Halt,
    /// Halt, and also count `glidefs_same_token_live_peer_total{volume}` and raise the alert: two live writers on one name (F1).
    HaltLoud,
}

pub open spec fn head_failure_of(r: HeadResolution) -> Option<HeadFailure> {
    match r {
        HeadResolution::Adopt | HeadResolution::Rebase => None,
        HeadResolution::SlotLost => if cfg!(feature = "mut_slot_lost_abandons") { Some(HeadFailure::Fenced) } else { None },
        HeadResolution::Fenced => Some(HeadFailure::Fenced),
        HeadResolution::Gone => Some(HeadFailure::Gone),
        HeadResolution::Conflict => Some(HeadFailure::Conflict),
        HeadResolution::LivePeer => Some(HeadFailure::LivePeer),
    }
}

pub fn head_failure_of_resolution(r: HeadResolution) -> (f: Option<HeadFailure>)
    ensures
        f == head_failure_of(r),
{
    match r {
        HeadResolution::Adopt | HeadResolution::Rebase => None,
        HeadResolution::SlotLost => if cfg!(feature = "mut_slot_lost_abandons") { Some(HeadFailure::Fenced) } else { None },
        HeadResolution::Fenced => Some(HeadFailure::Fenced),
        HeadResolution::Gone => Some(HeadFailure::Gone),
        HeadResolution::Conflict => Some(HeadFailure::Conflict),
        HeadResolution::LivePeer => Some(HeadFailure::LivePeer),
    }
}

pub open spec fn head_ending_spec(f: HeadFailure) -> HeadEnding {
    match f {
        HeadFailure::Fenced | HeadFailure::Gone => HeadEnding::Abandon,
        HeadFailure::Conflict => HeadEnding::Halt,
        HeadFailure::LivePeer => if cfg!(feature = "mut_live_peer_silent") { HeadEnding::Halt } else { HeadEnding::HaltLoud },
    }
}

pub fn head_ending_of(f: HeadFailure) -> (e: HeadEnding)
    ensures
        e == head_ending_spec(f),
{
    match f {
        HeadFailure::Fenced | HeadFailure::Gone => HeadEnding::Abandon,
        HeadFailure::Conflict => HeadEnding::Halt,
        HeadFailure::LivePeer => if cfg!(feature = "mut_live_peer_silent") { HeadEnding::Halt } else { HeadEnding::HaltLoud },
    }
}

/// An `Adopt` is the store holding the bytes this writer sent, nothing else.
pub proof fn thm_a_head_adopt_is_only_our_bytes(stored: Option<HeadView>, ours: HeadView, held: u128, v_own: HeadView, v_a: HeadView)
    ensures
        head_conflict_spec(stored, ours, held, v_own, v_a) == HeadResolution::Adopt ==> stored == Some(ours),
{
}

/// Kept (s4.3: "today's proven arms"): only a purge or re-created name, or a newer token under a held non-zero token, abandons.
pub proof fn thm_only_a_foreign_newer_token_or_a_purge_abandons_head(
    stored: Option<HeadView>,
    ours: HeadView,
    held: u128,
    v_own: HeadView,
    v_a: HeadView,
)
    ensures
        ({
            let r = head_conflict_spec(stored, ours, held, v_own, v_a);
            head_failure_of(r) is Some && head_ending_spec(head_failure_of(r)->0) == HeadEnding::Abandon ==> stored is None
                || stored->0.inc != ours.inc || (held != 0 && stored->0.tok > held)
        }),
{
}

/// F1: a SlotLost is exactly one foreign commit on `V_a` under the writer's own token, and this process has written nothing since its attach.
pub proof fn thm_slot_lost_only_on_one_commit_over_v_a(stored: Option<HeadView>, ours: HeadView, held: u128, v_own: HeadView, v_a: HeadView)
    ensures
        head_conflict_spec(stored, ours, held, v_own, v_a) == HeadResolution::SlotLost ==> stored is Some && ({
            let s = stored->0;
            &&& s.inc == ours.inc
            &&& s != ours
            &&& s.tok == held
            &&& v_own == v_a
            &&& s.ver == v_a.ver + 1
            &&& s.published == v_a.published + 1
        }),
{
}

/// F1: a second equal-token foreign commit halts, loudly: this process wrote since its attach (`v_own != v_a`) or the head is not exactly one
/// version and one slot past `V_a`, and published or the manifest moved.
pub proof fn thm_a_second_equal_token_commit_halts(stored: HeadView, ours: HeadView, held: u128, v_own: HeadView, v_a: HeadView)
    requires
        stored != ours,
        stored.inc == ours.inc,
        stored.tok == held,
        stored.published != v_own.published || stored.man != v_own.man,
        !one_commit_on_v_a(stored, v_own, v_a),
    ensures
        ({
            let r = head_conflict_spec(Some(stored), ours, held, v_own, v_a);
            &&& r == HeadResolution::LivePeer
            &&& head_failure_of(r) == Some(HeadFailure::LivePeer)
            &&& head_ending_spec(HeadFailure::LivePeer) == HeadEnding::HaltLoud
        }),
{
}

/// A live peer is never merged silently: its ending carries the metric and the alert.
pub proof fn thm_a_live_peer_halts_loudly()
    ensures
        head_ending_spec(HeadFailure::LivePeer) == HeadEnding::HaltLoud,
        head_failure_of(HeadResolution::LivePeer) == Some(HeadFailure::LivePeer),
{
}

/// A rebase moves nothing the manifest names: published and the manifest equal `V_own`'s (only def, indexed or cut_hw moved).
pub proof fn thm_a_rebase_keeps_published_and_manifest(stored: Option<HeadView>, ours: HeadView, held: u128, v_own: HeadView, v_a: HeadView)
    ensures
        head_conflict_spec(stored, ours, held, v_own, v_a) == HeadResolution::Rebase ==> stored is Some && stored->0.published
            == v_own.published && stored->0.man == v_own.man && stored->0.tok == held && stored->0.inc == ours.inc,
{
}

/// A SlotLost, an Adopt and a Rebase are no failure: the writer goes on (the flush re-stages after a SlotLost); only the four refusals end it.
pub proof fn thm_slot_lost_is_not_a_failure()
    ensures
        head_failure_of(HeadResolution::SlotLost) is None,
        head_failure_of(HeadResolution::Adopt) is None,
        head_failure_of(HeadResolution::Rebase) is None,
{
}

/// Liveness partner of Conflict, LivePeer and the abandons under 0/0 (M10): the one foreign commit a dead predecessor's in-flight CAS on `V_a`
/// lands (this process wrote nothing since its attach), under the writer's own token whatever it is, 0 included, is a SlotLost: the restarted
/// writer rebuilds and commits, it is not halted.
pub proof fn lemma_a_dead_predecessors_commit_is_slot_lost(stored: HeadView, ours: HeadView, held: u128, v_a: HeadView)
    requires
        stored != ours,
        stored.inc == ours.inc,
        stored.tok == held,
        stored.published != v_a.published,
        stored.ver == v_a.ver + 1,
        stored.published == v_a.published + 1,
    ensures
        head_conflict_spec(Some(stored), ours, held, v_a, v_a) == HeadResolution::SlotLost,
{
}

// -- At most one SlotLost per attach: the writer's (V_own, V_a) over every event --

/// What the writer holds across one attach, and how many SlotLosts it has taken.
pub struct HeadWriter {
    pub v_own: HeadView,
    pub v_a: HeadView,
    pub lost: int,
}

pub open spec fn head_attach(v: HeadView) -> HeadWriter {
    HeadWriter { v_own: v, v_a: v, lost: 0 }
}

pub enum HeadEvent {
    /// This writer's own CAS landed (or an ambiguous one re-read as landed): `V_own := c`, a later version.
    Commit { c: HeadView },
    /// A refused or ambiguous CAS, resolved by the rows above against the stored head `s` (a later version than `V_own`: the head only moves
    /// forward and a refusal means it is not `V_own`).
    Conflict { s: HeadView, ours: HeadView, held: u128 },
}

pub open spec fn head_step(w: HeadWriter, e: HeadEvent) -> HeadWriter {
    match e {
        HeadEvent::Commit { c } => HeadWriter { v_own: c, ..w },
        HeadEvent::Conflict { s, ours, held } => match head_conflict_spec(Some(s), ours, held, w.v_own, w.v_a) {
            HeadResolution::Adopt | HeadResolution::Rebase => HeadWriter { v_own: s, ..w },
            HeadResolution::SlotLost => HeadWriter { v_own: s, lost: w.lost + 1, ..w },
            _ => w,
        },
    }
}

pub open spec fn head_event_ok(w: HeadWriter, e: HeadEvent) -> bool {
    match e {
        HeadEvent::Commit { c } => c.ver > w.v_own.ver,
        HeadEvent::Conflict { s, ours, held } => s.ver > w.v_own.ver,
    }
}

pub open spec fn head_writer_inv(w: HeadWriter) -> bool {
    &&& 0 <= w.lost <= 1
    &&& w.v_a.ver <= w.v_own.ver
    &&& w.lost == 1 ==> w.v_a.ver < w.v_own.ver
}

pub proof fn lemma_attach_starts_the_invariant(v: HeadView)
    ensures
        head_writer_inv(head_attach(v)),
{
}

/// The bound (F1, s4.3): over every event of every writer, at most one SlotLost per attach, and once one is taken `V_own` is past `V_a`, so no
/// later conflict can be a SlotLost.
pub proof fn lemma_at_most_one_slot_lost_per_attach(w: HeadWriter, e: HeadEvent)
    requires
        head_writer_inv(w),
        head_event_ok(w, e),
    ensures
        head_writer_inv(head_step(w, e)),
{
    match e {
        HeadEvent::Commit { c } => {
            // `V_own` moves to a later version; `lost` does not move.
            assert(c.ver > w.v_own.ver && w.v_a.ver <= w.v_own.ver);
            assert(head_writer_inv(head_step(w, e)));
        },
        HeadEvent::Conflict { s, ours, held } => {
            let r = head_conflict_spec(Some(s), ours, held, w.v_own, w.v_a);
            if r == HeadResolution::SlotLost {
                // The only row that adds to `lost` demands `V_own == V_a`: a writer that already took a SlotLost has `V_a.ver < V_own.ver`
                // (inv), so it has `lost == 0` here, and the new `V_own = s` is one version past `V_a`.
                assert(one_commit_on_v_a(s, w.v_own, w.v_a));
                assert(w.v_own == w.v_a);
                assert(w.lost == 0);
                assert(s.ver == w.v_a.ver + 1);
            } else if r == HeadResolution::Adopt || r == HeadResolution::Rebase {
                // `V_own := s`, a later version than `V_own`: the gap above `V_a` only grows; `lost` does not move.
                assert(s.ver > w.v_own.ver);
            }
            assert(head_writer_inv(head_step(w, e)));
        },
    }
}

/// Liveness partner of the bound and of SlotLost (a plain bound, no fairness): after a SlotLost, the writer's next foreign commit under its own
/// token is never a SlotLost and never a Conflict. It is a Rebase when published and the manifest are as `V_own` left them (the commit lands),
/// and a LivePeer otherwise (the writer halts loudly). Both arms.
pub proof fn lemma_a_lost_slot_commits_or_halts(w: HeadWriter, s: HeadView, ours: HeadView, held: u128)
    requires
        head_writer_inv(w),
        w.lost == 1,
        s != ours,
        s.inc == ours.inc,
        s.tok == held,
    ensures
        head_conflict_spec(Some(s), ours, held, w.v_own, w.v_a) == (if s.published == w.v_own.published && s.man == w.v_own.man {
            HeadResolution::Rebase
        } else {
            HeadResolution::LivePeer
        }),
{
    // `lost == 1` puts `V_a` strictly below `V_own`, so no foreign commit is the one on `V_a`.
    assert(w.v_own != w.v_a);
    assert(!one_commit_on_v_a(s, w.v_own, w.v_a));
}

/// Liveness partner of Conflict: a halt for a token the writer cannot name its own is reached only through a token that is not the writer's.
/// A foreign commit under the writer's own token, whatever `V_own` and `V_a` are, is a Rebase, a SlotLost or a LivePeer, never a Conflict.
pub proof fn lemma_a_own_token_commit_is_never_a_conflict(stored: HeadView, ours: HeadView, held: u128, v_own: HeadView, v_a: HeadView)
    requires
        stored != ours,
        stored.inc == ours.inc,
        stored.tok == held,
    ensures
        head_conflict_spec(Some(stored), ours, held, v_own, v_a) != HeadResolution::Conflict,
{
}

// ---- restage_plan: which blocks a SlotLost re-stages ----

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlockState {
    /// Named by the stored head, or never ours.
    Clean,
    /// On the SSD, not yet uploaded (or uploaded under a ref the head does not name).
    Dirty,
    /// On the SSD, an upload in flight or done and unnamed.
    Syncing,
}

/// One block of the writer's in-memory manifest. `key` is the pack key its current ref names (an injective u128 digest of the key), `None` when
/// it has not been uploaded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LocalBlock {
    pub block: u64,
    pub state: BlockState,
    pub key: Option<u128>,
}

pub open spec fn names_spec(stored: Seq<u128>, key: Option<u128>) -> bool {
    match key {
        Some(k) => stored.contains(k),
        None => false,
    }
}

/// A block is re-staged iff it is local (Dirty or Syncing: on the SSD, from `manifest_cover`) and the stored head does not name its key.
pub open spec fn restage_spec(stored: Seq<u128>, b: LocalBlock) -> bool {
    if cfg!(feature = "mut_restage_everything") {
        true
    } else {
        match b.state {
            BlockState::Clean => false,
            BlockState::Dirty => !names_spec(stored, b.key) && !(cfg!(feature = "mut_slot_lost_keeps_old_keys") && b.key is Some),
            BlockState::Syncing => !cfg!(feature = "mut_restage_skips_syncing") && !names_spec(stored, b.key) && !(cfg!(
                feature = "mut_slot_lost_keeps_old_keys",
            ) && b.key is Some),
        }
    }
}

/// `b` is the block of some local block that `restage_spec` selects.
pub open spec fn restaged_from(local: Seq<LocalBlock>, stored: Seq<u128>, b: u64) -> bool {
    exists|i: int| 0 <= i < local.len() && #[trigger] local[i].block == b && restage_spec(stored, local[i])
}

pub open spec fn sorted_strict(s: Seq<u128>) -> bool {
    forall|i: int, j: int| 0 <= i < j < s.len() ==> s[i] < s[j]
}

fn contains_sorted(s: &[u128], k: u128) -> (r: bool)
    requires
        sorted_strict(s@),
    ensures
        r == s@.contains(k),
{
    let mut lo: usize = 0;
    let mut hi: usize = s.len();
    while lo < hi
        invariant
            0 <= lo <= hi <= s.len(),
            sorted_strict(s@),
            forall|i: int| 0 <= i < lo ==> s@[i] < k,
            forall|i: int| hi <= i < s.len() ==> s@[i] > k,
        decreases hi - lo,
    {
        let mid = lo + (hi - lo) / 2;
        if s[mid] == k {
            assert(s@.contains(k));
            return true;
        } else if s[mid] < k {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    assert(!s@.contains(k)) by {
        assert forall|i: int| 0 <= i < s.len() implies s@[i] != k by {
            if i < lo {
            } else {
                assert(hi <= i);
            }
        }
    }
    false
}

fn restage_one(stored: &[u128], b: &LocalBlock) -> (r: bool)
    requires
        sorted_strict(stored@),
    ensures
        r == restage_spec(stored@, *b),
{
    if cfg!(feature = "mut_restage_everything") {
        return true;
    }
    let named = match b.key {
        Some(k) => contains_sorted(stored, k),
        None => false,
    };
    match b.state {
        BlockState::Clean => false,
        BlockState::Dirty | BlockState::Syncing => {
            let skipped = cfg!(feature = "mut_restage_skips_syncing") && matches!(b.state, BlockState::Syncing);
            let keeps_old_key = cfg!(feature = "mut_slot_lost_keeps_old_keys") && b.key.is_some();
            !(skipped || named || keeps_old_key)
        },
    }
}

/// The blocks a SlotLost re-stages. `stored_keys`: the pack keys the stored head's manifest names, strictly ascending. `local`: every block of
/// the in-memory manifest. Returns the blocks to re-stage, in `local` order.
pub fn restage_plan(stored_keys: &[u128], local: &[LocalBlock]) -> (out: Vec<u64>)
    requires
        sorted_strict(stored_keys@),
    ensures
        forall|j: int| 0 <= j < out.len() ==> #[trigger] restaged_from(local@, stored_keys@, out@[j]),
        forall|i: int| 0 <= i < local.len() && restage_spec(stored_keys@, #[trigger] local@[i]) ==> out@.contains(local@[i].block),
{
    let mut out: Vec<u64> = Vec::new();
    let ghost mut src: Seq<int> = Seq::empty();
    let mut i: usize = 0;
    while i < local.len()
        invariant
            0 <= i <= local.len(),
            sorted_strict(stored_keys@),
            src.len() == out.len(),
            forall|j: int| 0 <= j < out.len() ==> 0 <= #[trigger] src[j] < i && local@[src[j]].block == out@[j] && restage_spec(
                stored_keys@,
                local@[src[j]],
            ),
            forall|k: int| 0 <= k < i && restage_spec(stored_keys@, #[trigger] local@[k]) ==> out@.contains(local@[k].block),
        decreases local.len() - i,
    {
        if restage_one(stored_keys, &local[i]) {
            let ghost old = out@;
            out.push(local[i].block);
            proof {
                src = src.push(i as int);
                assert forall|k: int| 0 <= k < i + 1 && restage_spec(stored_keys@, #[trigger] local@[k]) implies out@.contains(
                    local@[k].block,
                ) by {
                    if k < i {
                        assert(old.contains(local@[k].block));
                        let idx = choose|idx: int| 0 <= idx < old.len() && old[idx] == local@[k].block;
                        assert(out@[idx] == local@[k].block);
                    } else {
                        assert(out@[out.len() - 1] == local@[i as int].block);
                    }
                }
            }
        } else {
            proof {
                assert forall|k: int| 0 <= k < i + 1 && restage_spec(stored_keys@, #[trigger] local@[k]) implies out@.contains(
                    local@[k].block,
                ) by {
                    if k == i {
                        assert(!restage_spec(stored_keys@, local@[i as int]));
                    }
                }
            }
        }
        i += 1;
    }
    proof {
        assert forall|j: int| 0 <= j < out.len() implies #[trigger] restaged_from(local@, stored_keys@, out@[j]) by {
            let w = src[j];
            assert(0 <= w < local.len() && local@[w].block == out@[j] && restage_spec(stored_keys@, local@[w]));
        }
    }
    out
}

/// Every block `restage_plan` returns is local: Dirty or Syncing, so on the SSD (manifest_cover: eviction needs the stored head to name the
/// block, so none of them was evicted).
pub proof fn thm_a_restaged_block_is_still_local(stored: Seq<u128>, b: LocalBlock)
    ensures
        restage_spec(stored, b) ==> b.state == BlockState::Dirty || b.state == BlockState::Syncing,
{
}

/// No acked write is lost by a rebuild: every local block that is not Clean is either named by the stored head or re-staged, never neither
/// (a Syncing block and a block uploaded under a key the head does not name are re-staged too).
pub proof fn thm_restage_leaves_no_local_block_unaccounted(stored: Seq<u128>, b: LocalBlock)
    requires
        b.state != BlockState::Clean,
    ensures
        names_spec(stored, b.key) || restage_spec(stored, b),
{
}

/// A block whose ref the stored head names keeps it (its key is published): it is never re-staged.
pub proof fn thm_a_named_block_is_not_restaged(stored: Seq<u128>, b: LocalBlock)
    requires
        names_spec(stored, b.key),
    ensures
        !restage_spec(stored, b),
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
    /// `mut_create_absent_is_gone`, `mut_unheld_is_not_fenced`.
    #[test]
    fn gone_is_said_only_to_a_writer_that_held_a_head() {
        assert!(!gone_may_be_said(false));
        assert!(gone_may_be_said(true));
        assert!(unheld_is_fenced(true));
        assert!(!unheld_is_fenced(false));
    }

    #[test]
    fn superseded_is_said_only_of_a_purge_or_a_seen_newer_token() {
        assert!(says_superseded(Failure::Gone, false));
        assert!(says_superseded(Failure::Fenced, true));
        assert!(!says_superseded(Failure::Fenced, false), "a latched writer proves no newer owner");
        for f in [Failure::Conflict, Failure::Unversioned, Failure::Raced] {
            assert!(!says_superseded(f, true), "{f:?}");
        }
    }

    #[test]
    fn only_a_foreign_newer_token_or_a_purge_abandons() {
        assert_eq!(ending_of(Failure::Fenced), Ending::Abandon);
        assert_eq!(ending_of(Failure::Gone), Ending::Abandon);
        assert_eq!(ending_of(Failure::Conflict), Ending::Halt);
        assert_eq!(ending_of(Failure::Unversioned), Ending::Halt);
        // Own lineage resolves to Rebase, which is no failure at all.
        assert_eq!(on_conflict(Some(b"newer-own"), b"ours", 5, 5), Resolution::Rebase);
    }

}
