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
//!   newer token owns it -> `Fenced`; any other writer's version -> `Conflict` (the writer re-reads; it never replaces a version it did not read).
//! * [`cache_verdict`]: a cached manifest is served only when its ETag equals the store's current ETag (one HEAD per fork); no ETag to compare,
//!   or no cached entry, fetches. Neither a base (a re-bless replaces it) nor a snapshot (a purge and recreate of the same name restarts its
//!   sequences, so `(name, sequence)` names two objects) is immutable by construction: both are validated.
//!
//! The model ([`World`], [`step`]) is one writer, any other owner, the store (one object, its versions told apart by ETags, a conditional PUT
//! applied atomically: axiom E-s3-cond; a PUT can land and its response be lost: axiom E-s3-lost) and one node's cache. Its transitions call
//! [`seen_spec`], [`publish_spec`], [`conflict_spec`] and [`verdict_spec`], the specs of the functions above.
//!
//! * [`thm_a_publish_replaces_only_the_version_its_writer_read`]: a PUT that changes the object replaced an absent object the writer read as
//!   absent, or the version the writer read, whose bytes the writer holds.
//! * [`thm_a_backend_without_etags_never_replaces`]: where the store returns no ETag, no publish replaces an existing object.
//! * [`thm_a_cache_serves_only_a_version_the_store_holds`]: a served cached manifest is the store's current object, whatever Bless, Purge,
//!   Recreate or other owner's publish came before.
//! * Liveness partners: [`lemma_a_lost_response_is_adopted_not_wedged`] (a landed PUT whose response was lost is adopted on the retry; the
//!   writer is then caught up and its next publish lands), [`lemma_a_refused_writer_has_a_way_out`] (a refusal is only of an unversioned
//!   object; a read from a backend that returns ETags makes it versioned and the next publish lands),
//!   [`lemma_an_unchanged_entry_is_served`] (a fetched entry is served until the object changes).
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red): `mut_m1_today` (an absent object is overwritten, as `put_manifest(None)`
//! was), `mut_m5_today` (an unversioned object is overwritten), `mut_m2_today` (the writer never adopts its own landed PUT: the retry wedges),
//! `mut_adopt_foreign` (a conflict adopts another writer's version), `mut_cache_serves_unchecked` (a cached manifest is served without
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
    /// Another writer's version: re-read; replace nothing.
    Conflict,
    /// The object no longer exists (a purge): publish nothing.
    Gone,
}

/// `store`: the bytes the store holds now (None: not there). `held_token` 0 is an unfenced writer, which no token is newer than.
pub open spec fn conflict_spec(store: Option<Seq<u8>>, ours: Seq<u8>, store_token: int, held_token: int) -> Resolution {
    match store {
        None => Resolution::Gone,
        Some(c) => if c == ours && !cfg!(feature = "mut_m2_today") {
            Resolution::Adopt
        } else if cfg!(feature = "mut_adopt_foreign") && !(held_token != 0 && store_token > held_token) {
            Resolution::Adopt
        } else if held_token != 0 && store_token > held_token {
            Resolution::Fenced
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
            if bytes_eq(c, ours) && !cfg!(feature = "mut_m2_today") {
                Resolution::Adopt
            } else if cfg!(feature = "mut_adopt_foreign") && !(held_token != 0 && store_token > held_token) {
                Resolution::Adopt
            } else if held_token != 0 && store_token > held_token {
                Resolution::Fenced
            } else {
                Resolution::Conflict
            }
        },
    }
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

/// One version of the object: its ETag (a name the store never reuses), its bytes, and the fence token the bytes name.
pub struct Ver {
    pub etag: Seq<u8>,
    pub content: Seq<u8>,
    pub token: int,
}

pub struct World {
    /// The object in the store.
    pub head: Option<Ver>,
    /// Whether the backend returns ETags.
    pub etags: bool,
    /// Every ETag the store ever issued.
    pub issued: Set<Seq<u8>>,
    /// The writer: what it holds of the object, the ETag it holds, the bytes it read or wrote, its token.
    pub view: Seen,
    pub view_etag: Seq<u8>,
    pub known: Seq<u8>,
    pub held: int,
    /// The writer's terminal answers.
    pub fenced: bool,
    pub gone: bool,
    /// One node's cache of the object: the version it was fetched at.
    pub cache: Option<Ver>,
}

/// `etag` is the ETag the store issues to the PUT the event makes; the store never reuses one, so an event with a used one does not happen.
pub enum Event {
    /// The writer reads the object (a load, a reload).
    Attach,
    /// The writer publishes `content`.
    Publish { content: Seq<u8>, etag: Seq<u8> },
    /// The writer's PUT lands and its response is lost: the writer holds what it held.
    LostResponse { content: Seq<u8>, etag: Seq<u8> },
    /// Another owner (a re-bless, a successor, a seize) replaces the object, having read what is there.
    OtherOwnerPublish { content: Seq<u8>, token: int, etag: Seq<u8> },
    /// The object is deleted.
    Purge,
    /// A deleted name is created again.
    Recreate { content: Seq<u8>, token: int, etag: Seq<u8> },
    /// A fork reads the node's cache.
    ForkRead,
}

pub open spec fn commit(w: World, content: Seq<u8>, etag: Seq<u8>, lost: bool) -> World {
    let put = Ver { etag, content, token: w.held };
    if lost {
        World { head: Some(put), issued: w.issued.insert(etag), ..w }
    } else {
        World {
            head: Some(put),
            issued: w.issued.insert(etag),
            view: seen_spec(true, w.etags),
            view_etag: etag,
            known: content,
            ..w
        }
    }
}

/// The store refused the PUT: the writer re-reads and decides.
pub open spec fn conflict(w: World, content: Seq<u8>) -> World {
    match w.head {
        None => World { gone: true, ..w },
        Some(h) => match conflict_spec(Some(h.content), content, h.token, w.held) {
            Resolution::Adopt => World { view: seen_spec(true, w.etags), view_etag: h.etag, known: content, ..w },
            Resolution::Fenced => World { fenced: true, ..w },
            Resolution::Conflict => w,
            Resolution::Gone => World { gone: true, ..w },
        },
    }
}

pub open spec fn publish(w: World, content: Seq<u8>, etag: Seq<u8>, lost: bool) -> World {
    if w.issued.contains(etag) {
        w
    } else {
        match publish_spec(w.view) {
            Mode::Refuse => w,
            Mode::CreateOnly => if w.head is None { commit(w, content, etag, lost) } else { conflict(w, content) },
            Mode::Conditional => match w.head {
                Some(h) => if h.etag == w.view_etag { commit(w, content, etag, lost) } else { conflict(w, content) },
                None => conflict(w, content),
            },
            Mode::Overwrite => commit(w, content, etag, lost),
        }
    }
}

/// What a HEAD of the object returns.
pub open spec fn store_head(w: World) -> Option<Option<Seq<u8>>> {
    match w.head {
        None => None,
        Some(h) => if w.etags { Some(Some(h.etag)) } else { Some(None) },
    }
}

/// A fork reads the cache: the manifest it is served (None: none, the fork fails or fetches nothing), and the cache after.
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

pub open spec fn step(w: World, e: Event) -> World {
    match e {
        Event::Attach => match w.head {
            None => World { view: Seen::Absent, known: Seq::empty(), ..w },
            Some(h) => World { view: seen_spec(true, w.etags), view_etag: h.etag, known: h.content, ..w },
        },
        Event::Publish { content, etag } => publish(w, content, etag, false),
        Event::LostResponse { content, etag } => publish(w, content, etag, true),
        Event::OtherOwnerPublish { content, token, etag } | Event::Recreate { content, token, etag } => if w.issued.contains(etag) {
            w
        } else {
            World { head: Some(Ver { etag, content, token }), issued: w.issued.insert(etag), ..w }
        },
        Event::Purge => World { head: None, ..w },
        Event::ForkRead => fork_read(w).0,
    }
}

/// The invariant: every ETag held was issued; an ETag the writer holds names the bytes it holds; a cached ETag names the bytes cached.
pub open spec fn inv(w: World) -> bool {
    &&& w.head is Some ==> w.issued.contains(w.head->0.etag)
    &&& w.view is Versioned ==> w.etags && w.issued.contains(w.view_etag)
    &&& (w.view is Versioned && w.head is Some && w.head->0.etag == w.view_etag) ==> w.head->0.content == w.known
    &&& w.cache is Some ==> w.issued.contains(w.cache->0.etag)
    &&& (w.cache is Some && w.head is Some && w.head->0.etag == w.cache->0.etag) ==> w.head->0.content == w.cache->0.content
}

/// A writer that has read nothing, in a store holding nothing: the start of every run.
pub open spec fn initial(w: World) -> bool {
    &&& w.head is None
    &&& w.issued == Set::<Seq<u8>>::empty()
    &&& w.view is Absent
    &&& w.cache is None
}

pub proof fn lemma_the_start_is_in_the_invariant(w: World)
    requires
        initial(w),
    ensures
        inv(w),
{
}

pub proof fn lemma_every_event_keeps_the_invariant(w: World, e: Event)
    requires
        inv(w),
    ensures
        inv(step(w, e)),
{
    match e {
        Event::Publish { content, etag } => {}
        Event::LostResponse { content, etag } => {}
        Event::ForkRead => {}
        _ => {}
    }
}

/// M: a PUT that changed the object replaced an absent object the writer read as absent, or the version the writer read, whose bytes the
/// writer holds: it never replaces a version it did not read.
pub proof fn thm_a_publish_replaces_only_the_version_its_writer_read(w: World, content: Seq<u8>, etag: Seq<u8>, lost: bool)
    requires
        inv(w),
    ensures
        ({
            let w2 = publish(w, content, etag, lost);
            w2.head != w.head ==> (w.head is None && w.view is Absent) || (w.head is Some && w.view is Versioned && w.head->0.etag == w.view_etag
                && w.head->0.content == w.known)
        }),
{
}

/// M-5: where the store returns no ETag, no publish replaces an existing object.
pub proof fn thm_a_backend_without_etags_never_replaces(w: World, content: Seq<u8>, etag: Seq<u8>, lost: bool)
    requires
        inv(w),
        !w.etags,
        w.head is Some,
    ensures
        publish(w, content, etag, lost).head == w.head,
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
pub proof fn lemma_a_lost_response_is_adopted_not_wedged(w: World, content: Seq<u8>, e1: Seq<u8>, next_content: Seq<u8>, e2: Seq<u8>)
    requires
        inv(w),
        w.etags,
        !w.fenced && !w.gone,
        (w.view is Versioned && w.head is Some && w.head->0.etag == w.view_etag) || (w.view is Absent && w.head is None),
        !w.issued.contains(e1),
        e2 != e1,
        !w.issued.contains(e2),
        w.held == 0 || w.head is None || w.head->0.token <= w.held,
    ensures
        ({
            let lost = publish(w, content, e1, true);
            let retried = publish(lost, content, e2, false);
            let next = publish(retried, next_content, e2, false);
            &&& retried.head == lost.head
            &&& retried.view is Versioned && retried.view_etag == lost.head->0.etag && retried.known == content
            &&& !retried.fenced && !retried.gone
            &&& next.head is Some && next.head->0.content == next_content
        }),
{
}

/// Liveness of the refusal (M-5): a writer refused because the object is unversioned reads again; where the backend returns ETags that read is
/// versioned, and the next publish lands.
pub proof fn lemma_a_refused_writer_has_a_way_out(w: World, content: Seq<u8>, etag: Seq<u8>)
    requires
        inv(w),
        w.etags,
        w.head is Some,
        !w.issued.contains(etag),
    ensures
        ({
            let read = step(w, Event::Attach);
            let after = publish(read, content, etag, false);
            &&& read.view is Versioned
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

    #[test]
    fn a_foreign_version_is_a_conflict_not_adopted() {
        assert_eq!(on_conflict(Some(b"theirs"), b"ours", 5, 5), Resolution::Conflict);
        assert_eq!(on_conflict(Some(b"theirs"), b"ours", 4, 5), Resolution::Conflict);
        assert_eq!(on_conflict(Some(b"theirs"), b"ours", 9, 0), Resolution::Conflict);
        assert_eq!(on_conflict(Some(b"theirs"), b"ours", 6, 5), Resolution::Fenced);
        assert_eq!(on_conflict(None, b"ours", 6, 5), Resolution::Gone);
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
