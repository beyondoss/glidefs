//! What a node does with the answer to a revalidating read of an immutable-by-name object (DESIGN-v5.2 T5): the per-node cache of base
//! manifests and boot-sets. The read IS the revalidation: the GET carries `If-None-Match: <cached ETag>`, so the store (not this node)
//! decides whether the cached bytes are still the object. Pure, proven with Verus, called verbatim by `BaseCache::fetch`.
//!
//! * [`serve`]: `cached`: this node holds an entry for the key (its ETag went out with the GET); `reply`: what the store answered.
//!   `Use` (serve the cached bytes) only on `NotModified` with an entry. `Replace` (serve the body and cache it) only on a body of kind
//!   Base. `Evict` (drop any entry; serve the body once if the store sent one, else the object is absent or the 304 answered a GET that
//!   named no ETag, which the caller refuses) for everything else: a Promoting, Abandoning or Retired entry, a snapshot or a tag is never
//!   cached, and the entry that was is dropped.
//! * Safety [`thm_a_cached_object_is_used_only_when_the_store_said_not_modified`], [`thm_only_a_base_body_is_cached`].
//! * Liveness [`lemma_a_not_modified_with_an_entry_is_used`] (a warm node pays no body), [`lemma_a_base_body_is_cached`] (a cold node
//!   becomes warm), [`lemma_a_changed_object_replaces_the_entry`] (a 200 never leaves the old bytes in place).
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` red, and the glidefs tests named in `mutants.tsv` red): `mut_cache_serves_without_revalidation`
//! (an entry is used whatever the store answered), `mut_cache_keeps_on_200` (a body does not replace the entry it was sent against).

use vstd::prelude::*;

verus! {

/// What the store answered to the conditional GET.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reply {
    /// 304: the object still has the ETag the GET named.
    NotModified,
    /// 200: the object's body; `base`: it is a Base (an immutable-by-name base manifest or its boot-set), the only kind a node caches.
    Body { base: bool },
    /// 404.
    Absent,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Act {
    /// Serve the cached bytes.
    Use,
    /// Serve the body and cache it under its new ETag.
    Replace,
    /// Drop the entry.
    Evict,
}

#[cfg(not(any(feature = "mut_cache_serves_without_revalidation", feature = "mut_cache_keeps_on_200")))]
pub open spec fn serve_spec(cached: bool, reply: Reply) -> Act {
    match reply {
        Reply::NotModified => if cached { Act::Use } else { Act::Evict },
        Reply::Body { base } => if base { Act::Replace } else { Act::Evict },
        Reply::Absent => Act::Evict,
    }
}

/// Mutation: an entry is used whatever the store answered.
#[cfg(feature = "mut_cache_serves_without_revalidation")]
pub open spec fn serve_spec(cached: bool, reply: Reply) -> Act {
    if cached {
        Act::Use
    } else {
        match reply {
            Reply::NotModified => Act::Evict,
            Reply::Body { base } => if base { Act::Replace } else { Act::Evict },
            Reply::Absent => Act::Evict,
        }
    }
}

/// Mutation: a body sent against an entry does not replace it.
#[cfg(feature = "mut_cache_keeps_on_200")]
pub open spec fn serve_spec(cached: bool, reply: Reply) -> Act {
    match reply {
        Reply::NotModified => if cached { Act::Use } else { Act::Evict },
        Reply::Body { base } => if cached { Act::Use } else if base { Act::Replace } else { Act::Evict },
        Reply::Absent => Act::Evict,
    }
}

pub fn serve(cached: bool, reply: Reply) -> (a: Act)
    ensures
        a == serve_spec(cached, reply),
{
    #[cfg(not(any(feature = "mut_cache_serves_without_revalidation", feature = "mut_cache_keeps_on_200")))]
    {
        match reply {
            Reply::NotModified => if cached { Act::Use } else { Act::Evict },
            Reply::Body { base } => if base { Act::Replace } else { Act::Evict },
            Reply::Absent => Act::Evict,
        }
    }
    #[cfg(feature = "mut_cache_serves_without_revalidation")]
    {
        if cached {
            Act::Use
        } else {
            match reply {
                Reply::NotModified => Act::Evict,
                Reply::Body { base } => if base { Act::Replace } else { Act::Evict },
                Reply::Absent => Act::Evict,
            }
        }
    }
    #[cfg(feature = "mut_cache_keeps_on_200")]
    {
        match reply {
            Reply::NotModified => if cached { Act::Use } else { Act::Evict },
            Reply::Body { base } => if cached { Act::Use } else if base { Act::Replace } else { Act::Evict },
            Reply::Absent => Act::Evict,
        }
    }
}

/// Safety: cached bytes are served only when the store answered 304 to the GET that named their ETag.
pub proof fn thm_a_cached_object_is_used_only_when_the_store_said_not_modified(cached: bool, reply: Reply)
    requires
        serve_spec(cached, reply) is Use,
    ensures
        cached,
        reply is NotModified,
{
}

/// Safety: only a Base body enters the cache.
pub proof fn thm_only_a_base_body_is_cached(cached: bool, reply: Reply)
    requires
        serve_spec(cached, reply) is Replace,
    ensures
        reply is Body,
        reply->Body_base,
{
}

/// Liveness: a 304 against an entry serves the entry (no body is read).
pub proof fn lemma_a_not_modified_with_an_entry_is_used()
    ensures
        serve_spec(true, Reply::NotModified) is Use,
{
}

/// Liveness: a cold node's first read of a base caches it.
pub proof fn lemma_a_base_body_is_cached()
    ensures
        serve_spec(false, Reply::Body { base: true }) is Replace,
{
}

/// Liveness: a changed object (a 200 against an entry) replaces the entry: the old bytes are never kept over a body.
pub proof fn lemma_a_changed_object_replaces_the_entry()
    ensures
        serve_spec(true, Reply::Body { base: true }) is Replace,
        serve_spec(true, Reply::Body { base: false }) is Evict,
{
}

} // verus!
