//! How long one object-store request is waited for: pure, proven with Verus, called verbatim by `glidefs`'s `block::bounded_store::BoundedStore`,
//! which every data-store request and every S3 head read goes through.
//!
//! An export's `flush_lock` is held across its pack uploads, and an attach takes it, so a request that is never answered holds the attach for as
//! long as it is waited for. But requests in flight together share one link, so how long an answer may take depends on all they carry, the link's
//! *load*, never on the request's own bytes alone. [`bound_secs`] of a load is [`BASE_SECS`] plus a second per [`BYTES_PER_SEC`], doubled per
//! `level`, never more than [`CAP_SECS`] (the longest request timeout a store config may carry). A try is [`given_up`] at the first of:
//!
//! * the bound of the largest load it shared the link with, since it was sent: its share of the link was at least its share of that load;
//! * the bound of the load there is now, since a request last left the link: what is in flight now is all the link has had to carry since. So
//!   a lost reply is given up one lone request's bound after the rest of its flush is done, not after the bound of the whole flush.
//!
//! A link too slow for a level is not stuck: a try given up raises the level ([`after_expiry`]), and the level stays up until a request shows the
//! link carries that load in time ([`after_success`]).
//!
//! * Safety [`lemma_a_bound_is_between_the_base_and_the_cap`], and [`lemma_a_lone_part_is_given_up_before_the_attach_is`]: at level `0` an upload
//!   of up to [`PART_BYTES`] (a multipart part, and so every single PUT) with the link to itself is given up at least 12 s before an attach's
//!   caller is. Not covered: a link that stops carrying anything while it is loaded is waited for by its load.
//! * [`lemma_a_link_that_keeps_the_rate_is_waited_for`]: a link carrying [`BYTES_PER_SEC`] in all is never given up, however many share it.
//! * Liveness [`lemma_the_top_level_waits_the_cap`] with [`lemma_each_expiry_raises_the_level_until_the_top`] (the ranking `MAX_LEVEL - level`,
//!   no fairness axiom): a request that is answered within [`CAP_SECS`] is waited for, after at most [`MAX_LEVEL`] tries given up.
//! * [`after_success`]'s `ensures`: the level falls only to one whose bound the raising load would meet at the rate this request showed.
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red, and so must the named tests of `glidefs`'s `block::bounded_store` and
//! `block::router`): `mut_request_unbounded` (every try is waited for the cap), `mut_request_bound_never_grows` (the level is ignored),
//! `mut_request_any_success_relaxes` (a success speaks for its own size only), `mut_request_waits_out_the_peak` (a lost reply is waited for by the
//! largest load it saw). `mut_request_bound_ignores_the_link` is `glidefs`'s: the caller passes the request's own bytes as the load.

use vstd::prelude::*;

verus! {

/// The wait for a request that carries nothing: what a head write is given (`metastore::HEAD_WRITE_TIMEOUT`).
pub const BASE_SECS: u64 = 10;

/// The rate at which the link's load adds to a wait at level `0`.
pub const BYTES_PER_SEC: u64 = 1048576;

/// No try is waited for longer: the longest request timeout a store config may carry (`snapshot_owner::REQUEST_TIMEOUT_SECS`, asserted below).
pub const CAP_SECS: u64 = 300;

/// The level at which every try is waited for [`CAP_SECS`] (`BASE_SECS << MAX_LEVEL >= CAP_SECS`).
pub const MAX_LEVEL: u32 = 5;

/// The largest body of one upload request: a multipart part (`glidefs`'s `pack::PART_SIZE`, asserted equal there).
pub const PART_BYTES: u64 = 8388608;

/// What an attach's caller waits (instd's request timeout for the attach PUT).
pub const ATTACH_WAIT_SECS: u64 = 30;

/// What the link has last shown: the level tries run at, and the load that put it there.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Slow {
    pub level: u32,
    pub load: u64,
}

pub const FAST: Slow = Slow { level: 0, load: 0 };

pub open spec fn capped(x: nat) -> nat {
    if x >= CAP_SECS { CAP_SECS as nat } else { x }
}

/// The wait at level `0`: a started second per started `BYTES_PER_SEC`.
pub open spec fn first_spec(load: u64) -> nat {
    capped((BASE_SECS + load / BYTES_PER_SEC + if load % BYTES_PER_SEC == 0 { 0int } else { 1int }) as nat)
}

pub open spec fn doubled_spec(x: nat, level: nat) -> nat
    decreases level,
{
    if level == 0 { x } else { capped(2 * doubled_spec(x, (level - 1) as nat)) }
}

#[cfg(not(any(feature = "mut_request_unbounded", feature = "mut_request_bound_never_grows")))]
pub open spec fn bound_spec(load: u64, level: u32) -> nat {
    doubled_spec(first_spec(load), level as nat)
}

/// Mutation: no bound but the cap.
#[cfg(feature = "mut_request_unbounded")]
pub open spec fn bound_spec(load: u64, level: u32) -> nat {
    CAP_SECS as nat
}

/// Mutation: the level is ignored.
#[cfg(all(feature = "mut_request_bound_never_grows", not(feature = "mut_request_unbounded")))]
pub open spec fn bound_spec(load: u64, level: u32) -> nat {
    first_spec(load)
}

/// The seconds a load of `load` bytes is waited for at `level`.
#[allow(clippy::manual_is_multiple_of, clippy::assign_op_pattern)] // verus! exec code: the form Verus verifies
pub fn bound_secs(load: u64, level: u32) -> (r: u64)
    ensures
        r == bound_spec(load, level),
{
    #[cfg(feature = "mut_request_unbounded")]
    {
        CAP_SECS
    }
    #[cfg(not(feature = "mut_request_unbounded"))]
    {
        let whole = load / BYTES_PER_SEC;
        let first: u64 = if whole >= CAP_SECS {
            CAP_SECS
        } else {
            let t = BASE_SECS + whole + if load % BYTES_PER_SEC == 0 { 0u64 } else { 1u64 };
            if t >= CAP_SECS { CAP_SECS } else { t }
        };
        assert(first == first_spec(load));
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

/// Whether a try is given up: `elapsed` seconds after it was sent, `peak` the largest load the link had since, `quiet` seconds after a request
/// last left the link (or the try was sent, if later), `load` what is in flight now, itself included.
pub fn given_up(elapsed: u64, peak: u64, quiet: u64, load: u64, level: u32) -> (r: bool)
    ensures
        r == (elapsed >= bound_spec(peak, level) || quiet >= bound_spec(load, level)),
{
    #[cfg(feature = "mut_request_waits_out_the_peak")]
    {
        elapsed >= bound_secs(peak, level)
    }
    #[cfg(not(feature = "mut_request_waits_out_the_peak"))]
    {
        elapsed >= bound_secs(peak, level) || quiet >= bound_secs(load, level)
    }
}

pub open spec fn raised(level: u32) -> u32 {
    if level >= MAX_LEVEL { MAX_LEVEL } else { (level + 1) as u32 }
}

/// A try made at level `used` was not answered; `load` is the largest the link had meanwhile. Requests in flight together that expire together
/// raise the level once: it goes to one above the level the try was made at, never lower than it already is.
pub fn after_expiry(s: Slow, used: u32, load: u64) -> (r: Slow)
    ensures
        r.level == if s.level >= raised(used) { s.level } else { raised(used) },
        r.load == if s.load >= load { s.load } else { load },
{
    let up = if used >= MAX_LEVEL { MAX_LEVEL } else { used + 1 };
    Slow { level: if s.level >= up { s.level } else { up }, load: if s.load >= load { s.load } else { load } }
}

/// The lowest level whose bound is above the `elapsed` seconds a load of `load` took.
#[allow(clippy::manual_is_multiple_of, clippy::assign_op_pattern)] // verus! exec code: the form Verus verifies
pub fn needed(load: u64, elapsed: u64) -> (r: u32)
    ensures
        r <= MAX_LEVEL,
        r < MAX_LEVEL ==> elapsed < bound_spec(load, r),
        forall|l: u32| l < r ==> bound_spec(load, l) <= elapsed,
{
    let mut l: u32 = 0;
    while l < MAX_LEVEL
        invariant
            l <= MAX_LEVEL,
            forall|k: u32| k < l ==> bound_spec(load, k) <= elapsed,
        decreases MAX_LEVEL - l,
    {
        if elapsed < bound_secs(load, l) {
            return l;
        }
        l = l + 1;
    }
    l
}

/// The seconds a load of `load` takes at the rate a request of `bytes` showed by being answered in the second after `elapsed`.
pub open spec fn at_that_rate(load: u64, bytes: u64, elapsed: u64) -> int {
    ((elapsed + 1) * load) / (bytes as int)
}

/// A request of `bytes` was answered after `elapsed` seconds. It lowers the level only as far as the load that raised it would be answered in time
/// at the rate this request got; one that carried nothing shows no rate. A request that shared the link got less than all of it, so this errs
/// towards keeping the level.
pub fn after_success(s: Slow, bytes: u64, elapsed: u64) -> (r: Slow)
    ensures
        r.level <= s.level,
        r.level == s.level || r.level == 0 || r.load == s.load,
        r.level < s.level ==> bytes > 0 && at_that_rate(s.load, bytes, elapsed) < bound_spec(s.load, r.level),
{
    if bytes == 0 {
        return s;
    }
    proof {
        assert(0 <= (elapsed + 1) * s.load <= u128::MAX) by (nonlinear_arith)
            requires
                0 <= elapsed <= u64::MAX,
                0 <= s.load <= u64::MAX,
        ;
    }
    let carried: u128 = (elapsed as u128 + 1) * (s.load as u128);
    let wide: u128 = carried / (bytes as u128);
    let secs: u64 = if wide >= u64::MAX as u128 { u64::MAX } else { wide as u64 };
    proof {
        assert(carried == (elapsed + 1) * s.load);
        assert(wide == at_that_rate(s.load, bytes, elapsed));
        lemma_the_top_level_waits_the_cap(s.load);
    }
    #[cfg(feature = "mut_request_any_success_relaxes")]
    let secs: u64 = elapsed;
    let level = needed(s.load, secs);
    if level >= s.level || secs >= CAP_SECS {
        return s;
    }
    Slow { level, load: if level == 0 { 0 } else { s.load } }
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

/// Safety: the first try of a part, the largest upload request, alone on the link is given up with time left in the attach's caller's wait.
pub proof fn lemma_a_lone_part_is_given_up_before_the_attach_is(bytes: u64)
    requires
        bytes <= PART_BYTES,
    ensures
        bound_spec(bytes, 0) + 12 <= ATTACH_WAIT_SECS,
{
    assert(bytes / BYTES_PER_SEC <= 8);
    assert(bytes % BYTES_PER_SEC != 0 ==> bytes / BYTES_PER_SEC <= 7);
    assert(first_spec(bytes) <= 18);
}

/// A link that carried at least [`BYTES_PER_SEC`] for `quiet` seconds in which no request left it carried no more than what is in flight, `load`:
/// it is not given up (short of the cap), whatever the number of requests that share it.
pub proof fn lemma_a_link_that_keeps_the_rate_is_waited_for(quiet: u64, load: u64)
    requires
        quiet * BYTES_PER_SEC <= load,
        quiet < CAP_SECS,
    ensures
        quiet < bound_spec(load, 0),
{
    assert(quiet <= load / BYTES_PER_SEC);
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

} // verus!

const _: () = assert!(CAP_SECS == crate::snapshot_owner::REQUEST_TIMEOUT_SECS);
