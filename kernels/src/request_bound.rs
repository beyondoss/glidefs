//! How long one object-store request is waited for: pure, proven with Verus, called verbatim by `glidefs`'s `block::bounded_store::BoundedStore`,
//! which every data-store request and every S3 head read goes through.
//!
//! An export's `flush_lock` is held across its pack uploads, and an attach takes it, so a request that is never answered holds the attach for as
//! long as it is waited for. A try of `bytes` is waited for [`bound_secs`]: [`BASE_SECS`] plus a second per [`BYTES_PER_SEC`], doubled per
//! `level`, never more than [`CAP_SECS`] (the longest request timeout a store config may carry). A link too slow for a level is not stuck: a try
//! given up raises the level ([`after_expiry`]), and the level stays up while requests that large need it ([`after_success`]).
//!
//! * Safety [`lemma_a_bound_is_between_the_base_and_the_cap`], and [`lemma_a_part_is_given_up_before_the_attach_is`]: at level `0` an upload
//!   of up to [`PART_BYTES`] (a multipart part, and so every single PUT) is given up at least 12 s before an attach's caller is.
//! * Liveness [`lemma_the_top_level_waits_the_cap`] with [`lemma_each_expiry_raises_the_level_until_the_top`] (the ranking `MAX_LEVEL - level`,
//!   no fairness axiom): a request that is answered within [`CAP_SECS`] is waited for, after at most [`MAX_LEVEL`] tries given up.
//! * [`lemma_a_smaller_success_keeps_the_level`]: a small request answered in time says nothing about a large one, so it lowers nothing.
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red, and so must the named tests of `glidefs`'s `block::bounded_store` and
//! `block::router`): `mut_request_unbounded` (every try is waited for the cap), `mut_request_bound_never_grows` (the level is ignored),
//! `mut_request_any_success_relaxes` (a smaller success lowers the level).

use vstd::prelude::*;

verus! {

/// The wait for a request that carries nothing: what a head write is given (`metastore::HEAD_WRITE_TIMEOUT`).
pub const BASE_SECS: u64 = 10;

/// The rate a request's bytes add to its wait at level `0`.
pub const BYTES_PER_SEC: u64 = 1048576;

/// No try is waited for longer: the longest request timeout a store config may carry (`snapshot_owner::REQUEST_TIMEOUT_SECS`, asserted below).
pub const CAP_SECS: u64 = 300;

/// The level at which every try is waited for [`CAP_SECS`] (`BASE_SECS << MAX_LEVEL >= CAP_SECS`).
pub const MAX_LEVEL: u32 = 5;

/// The largest body of one upload request: a multipart part (`glidefs`'s `pack::PART_SIZE`, asserted equal there).
pub const PART_BYTES: u64 = 8388608;

/// What an attach's caller waits (instd's request timeout for the attach PUT).
pub const ATTACH_WAIT_SECS: u64 = 30;

/// What the link has last shown: the level tries run at, and the size of the request that put it there.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Slow {
    pub level: u32,
    pub bytes: u64,
}

pub const FAST: Slow = Slow { level: 0, bytes: 0 };

pub open spec fn capped(x: nat) -> nat {
    if x >= CAP_SECS { CAP_SECS as nat } else { x }
}

/// The wait at level `0`: a started second per started `BYTES_PER_SEC`.
pub open spec fn first_spec(bytes: u64) -> nat {
    capped((BASE_SECS + bytes / BYTES_PER_SEC + if bytes % BYTES_PER_SEC == 0 { 0int } else { 1int }) as nat)
}

pub open spec fn doubled_spec(x: nat, level: nat) -> nat
    decreases level,
{
    if level == 0 { x } else { capped(2 * doubled_spec(x, (level - 1) as nat)) }
}

#[cfg(not(any(feature = "mut_request_unbounded", feature = "mut_request_bound_never_grows")))]
pub open spec fn bound_spec(bytes: u64, level: u32) -> nat {
    doubled_spec(first_spec(bytes), level as nat)
}

/// Mutation: no bound but the cap.
#[cfg(feature = "mut_request_unbounded")]
pub open spec fn bound_spec(bytes: u64, level: u32) -> nat {
    CAP_SECS as nat
}

/// Mutation: the level is ignored.
#[cfg(all(feature = "mut_request_bound_never_grows", not(feature = "mut_request_unbounded")))]
pub open spec fn bound_spec(bytes: u64, level: u32) -> nat {
    first_spec(bytes)
}

/// The seconds one try of a request carrying `bytes` is waited for at `level`.
#[allow(clippy::manual_is_multiple_of, clippy::assign_op_pattern)] // verus! exec code: the form Verus verifies
pub fn bound_secs(bytes: u64, level: u32) -> (r: u64)
    ensures
        r == bound_spec(bytes, level),
{
    #[cfg(feature = "mut_request_unbounded")]
    {
        CAP_SECS
    }
    #[cfg(not(feature = "mut_request_unbounded"))]
    {
        let whole = bytes / BYTES_PER_SEC;
        let first: u64 = if whole >= CAP_SECS {
            CAP_SECS
        } else {
            let t = BASE_SECS + whole + if bytes % BYTES_PER_SEC == 0 { 0u64 } else { 1u64 };
            if t >= CAP_SECS { CAP_SECS } else { t }
        };
        assert(first == first_spec(bytes));
        #[cfg(feature = "mut_request_bound_never_grows")]
        {
            first
        }
        #[cfg(not(feature = "mut_request_bound_never_grows"))]
        {
            let mut b = first;
            let mut i: u32 = 0;
            while i < level
                invariant
                    i <= level,
                    b <= CAP_SECS,
                    b == doubled_spec(first as nat, i as nat),
                decreases level - i,
            {
                b = if b >= CAP_SECS / 2 { CAP_SECS } else { b * 2 };
                i = i + 1;
            }
            b
        }
    }
}

pub open spec fn raised(level: u32) -> u32 {
    if level >= MAX_LEVEL { MAX_LEVEL } else { (level + 1) as u32 }
}

/// A try of `bytes` made at level `used` was not answered. Requests in flight together that expire together raise the level once: it goes to
/// one above the level the try was made at, never lower than it already is.
pub fn after_expiry(s: Slow, used: u32, bytes: u64) -> (r: Slow)
    ensures
        r.level == if s.level >= raised(used) { s.level } else { raised(used) },
        r.bytes == if s.bytes >= bytes { s.bytes } else { bytes },
{
    let up = if used >= MAX_LEVEL { MAX_LEVEL } else { used + 1 };
    Slow { level: if s.level >= up { s.level } else { up }, bytes: if s.bytes >= bytes { s.bytes } else { bytes } }
}

/// The lowest level whose bound is above the `elapsed` seconds a request of `bytes` took.
#[allow(clippy::manual_is_multiple_of, clippy::assign_op_pattern)] // verus! exec code: the form Verus verifies
pub fn needed(bytes: u64, elapsed: u64) -> (r: u32)
    ensures
        r <= MAX_LEVEL,
        r < MAX_LEVEL ==> elapsed < bound_spec(bytes, r),
        forall|l: u32| l < r ==> bound_spec(bytes, l) <= elapsed,
{
    let mut l: u32 = 0;
    while l < MAX_LEVEL
        invariant
            l <= MAX_LEVEL,
            forall|k: u32| k < l ==> bound_spec(bytes, k) <= elapsed,
        decreases MAX_LEVEL - l,
    {
        if elapsed < bound_secs(bytes, l) {
            return l;
        }
        l = l + 1;
    }
    l
}

pub open spec fn speaks_for(s: Slow, bytes: u64) -> bool {
    bytes >= s.bytes || cfg!(feature = "mut_request_any_success_relaxes")
}

/// A request of `bytes` was answered after `elapsed` seconds. One at least as large as the request that set the level says what the link needs
/// now; a smaller one changes nothing.
pub fn after_success(s: Slow, bytes: u64, elapsed: u64) -> (r: Slow)
    ensures
        bytes < s.bytes && !cfg!(feature = "mut_request_any_success_relaxes") ==> r == s,
        bytes >= s.bytes ==> r.level <= MAX_LEVEL && (r.level < MAX_LEVEL ==> elapsed < bound_spec(bytes, r.level)),
{
    let any = cfg!(feature = "mut_request_any_success_relaxes");
    if bytes < s.bytes && !any {
        return s;
    }
    let level = needed(bytes, elapsed);
    Slow { level, bytes: if level == 0 { 0 } else { bytes } }
}

proof fn lemma_doubled_stays_between(x: nat, level: nat)
    requires
        BASE_SECS <= x <= CAP_SECS,
    ensures
        BASE_SECS <= doubled_spec(x, level) <= CAP_SECS,
    decreases level,
{
    if level > 0 {
        lemma_doubled_stays_between(x, (level - 1) as nat);
    }
}

/// Safety: no try is given up sooner than a head write, or waited for longer than the cap.
pub proof fn lemma_a_bound_is_between_the_base_and_the_cap(bytes: u64, level: u32)
    ensures
        BASE_SECS <= bound_spec(bytes, level) <= CAP_SECS,
{
    lemma_doubled_stays_between(first_spec(bytes), level as nat);
}

/// Safety: the first try of a part, the largest upload request, is given up with time left in the attach's caller's wait.
pub proof fn lemma_a_part_is_given_up_before_the_attach_is(bytes: u64)
    requires
        bytes <= PART_BYTES,
    ensures
        bound_spec(bytes, 0) + 12 <= ATTACH_WAIT_SECS,
{
    assert(bytes / BYTES_PER_SEC <= 8);
    assert(bytes % BYTES_PER_SEC != 0 ==> bytes / BYTES_PER_SEC <= 7);
    assert(first_spec(bytes) <= 18);
}

/// Liveness: the top level waits the cap, whatever the request carries.
pub proof fn lemma_the_top_level_waits_the_cap(bytes: u64)
    ensures
        bound_spec(bytes, MAX_LEVEL) == CAP_SECS,
{
    let x = first_spec(bytes);
    assert(x >= BASE_SECS);
    reveal_with_fuel(doubled_spec, 6);
    assert(doubled_spec(x, 5) == CAP_SECS);
}

/// Liveness: the ranking. A try made at the current level and given up leaves the level strictly higher, until the top.
pub proof fn lemma_each_expiry_raises_the_level_until_the_top(level: u32)
    requires
        level < MAX_LEVEL,
    ensures
        raised(level) > level,
        MAX_LEVEL - raised(level) < MAX_LEVEL - level,
{
}

/// A success smaller than the request that raised the level leaves it: the large request's next try keeps its longer wait.
pub proof fn lemma_a_smaller_success_keeps_the_level(s: Slow, bytes: u64)
    requires
        bytes < s.bytes,
    ensures
        !speaks_for(s, bytes),
{
}

} // verus!

const _: () = assert!(CAP_SECS == crate::snapshot_owner::REQUEST_TIMEOUT_SECS);
