//! Which pending-publish markers a publish releases, and the key one is under. A published manifest releases them (`ContentStore::end_publish`): pure per marker, proven with Verus, called
//! verbatim by `end_publish` for each marker of the ticket. The marker is what keeps the collector from deleting a pack no manifest names
//! yet (`gc_liveness`, theorem G), so a marker leaves the pending list only when BOTH hold: the published manifest names its pack, and the
//! store confirmed the marker deleted.
//!
//! * [`fate`]: the marker's fate after a publish and a delete attempt (`named`: the manifest as serialized names `(chunk, pack)`;
//!   `confirmed`: the bulk delete reported this key gone). `Retired` only when both; `Kept` (the marker returns to the pending list for the
//!   next publish) otherwise. A delete is idempotent, so retrying a kept marker is safe.
//! * Safety [`lemma_a_marker_is_retired_only_if_named_and_deleted`]: `Retired` implies the manifest names the pack and the delete was
//!   confirmed. An unnamed marker is never deleted by this publish ([`should_delete`] is `named`).
//! * Liveness [`lemma_a_named_confirmed_marker_is_retired`] with [`lemma_a_kept_marker_is_tried_again`]: a named marker whose delete is
//!   confirmed leaves; a kept one is offered to the next publish, whose manifest names it (the collector's `E-fence` axiom keeps it from
//!   being reclaimed meanwhile), so every marker is eventually released while the store accepts deletes.
//!
//! **A marker is one try's.** Its key is `{pack}.pack.{owner}.{try}.mk` ([`try_segment`], 16 hex digits of a number fresh per try), so no
//! delete of one try's marker (a failed upload's release, or a DELETE the store gave up on and applies late) can take another try's
//! ([`thm_two_tries_never_share_a_marker_key`]; `mut_marker_try_dropped`).
//!
//! * [`fence_len`]: the collector reads the holder's token from the owner segment whether or not a try follows it. A key from a release
//!   before tries reads as it did ([`thm_a_key_without_a_try_reads_whole`]; `mut_marker_try_strips_lease`: its token would be read short, and
//!   a lower token is reclaimable), and a try is taken off its key ([`thm_a_try_is_not_part_of_the_token`]; `mut_marker_try_unread`: no
//!   marker of this release would ever be reclaimed). A collector from before tries cannot parse a key with one, and keeps the pack.
//! * [`run_releases`]: a bless that was answered publishes nothing further, so its markers go whatever the answer
//!   ([`lemma_every_answered_bless_releases_its_markers`]; `mut_marker_kept_when_bless_settled`: a bless run again leaves one marker per pack
//!   for ever). The manifest it offered still chooses which ([`should_delete`]): the base that stands names those packs, or nothing ever will.
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red, and glidefs's `an_unnamed_marker_stays_and_an_unconfirmed_one_returns`
//! fail): `mut_marker_released_unnamed` (every marker of the ticket is deleted), `mut_marker_retired_unconfirmed` (a delete that was not
//! confirmed retires the marker: the pack loses its guard).

use crate::promote_base::Promote;
use vstd::prelude::*;

verus! {

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fate {
    /// The marker is gone from the store and from the pending list.
    Retired,
    /// The marker goes back on the pending list for the next publish.
    Kept,
}

#[cfg(not(feature = "mut_marker_released_unnamed"))]
pub open spec fn should_delete_spec(named: bool) -> bool {
    named
}

/// Mutation: a publish deletes every marker of its ticket, named or not.
#[cfg(feature = "mut_marker_released_unnamed")]
pub open spec fn should_delete_spec(named: bool) -> bool {
    true
}

/// Does this publish delete the marker? Only when the manifest it just stored names the marker's pack.
pub fn should_delete(named: bool) -> (r: bool)
    ensures
        r == should_delete_spec(named),
{
    #[cfg(not(feature = "mut_marker_released_unnamed"))]
    {
        named
    }
    #[cfg(feature = "mut_marker_released_unnamed")]
    {
        true
    }
}

#[cfg(not(feature = "mut_marker_retired_unconfirmed"))]
pub open spec fn fate_spec(named: bool, confirmed: bool) -> Fate {
    if should_delete_spec(named) && confirmed { Fate::Retired } else { Fate::Kept }
}

/// Mutation: a delete the store did not confirm retires the marker.
#[cfg(feature = "mut_marker_retired_unconfirmed")]
pub open spec fn fate_spec(named: bool, confirmed: bool) -> Fate {
    if should_delete_spec(named) { Fate::Retired } else { Fate::Kept }
}

/// The marker's fate once the delete of the markers `should_delete` chose has been tried (`confirmed`: the store reported the key gone).
pub fn fate(named: bool, confirmed: bool) -> (r: Fate)
    ensures
        r == fate_spec(named, confirmed),
{
    #[cfg(not(feature = "mut_marker_retired_unconfirmed"))]
    {
        if should_delete(named) && confirmed { Fate::Retired } else { Fate::Kept }
    }
    #[cfg(feature = "mut_marker_retired_unconfirmed")]
    {
        if should_delete(named) { Fate::Retired } else { Fate::Kept }
    }
}

/// Safety: a retired marker's pack is named by the published manifest and its delete was confirmed.
pub proof fn lemma_a_marker_is_retired_only_if_named_and_deleted(named: bool, confirmed: bool)
    requires
        fate_spec(named, confirmed) is Retired,
    ensures
        named,
        confirmed,
{
}

/// Liveness: a named marker whose delete was confirmed is retired.
pub proof fn lemma_a_named_confirmed_marker_is_retired(named: bool, confirmed: bool)
    requires
        named,
        confirmed,
    ensures
        fate_spec(named, confirmed) is Retired,
{
}

/// A marker that is not retired is kept: it is never dropped from the pending list without a delete.
pub proof fn lemma_a_kept_marker_is_tried_again(named: bool, confirmed: bool)
    requires
        !(fate_spec(named, confirmed) is Retired),
    ensures
        fate_spec(named, confirmed) is Kept,
{
}

// ---- the answer to a bless ----

#[cfg(not(feature = "mut_marker_kept_when_bless_settled"))]
pub open spec fn run_releases_spec(v: Promote) -> bool {
    true
}

/// Mutation: only the run that wrote the base releases its markers.
#[cfg(feature = "mut_marker_kept_when_bless_settled")]
pub open spec fn run_releases_spec(v: Promote) -> bool {
    v == Promote::Publish
}

/// Does a bless that was answered `v` release the markers of the packs its manifest names?
pub fn run_releases(v: Promote) -> (r: bool)
    ensures
        r == run_releases_spec(v),
{
    !cfg!(feature = "mut_marker_kept_when_bless_settled") || matches!(v, Promote::Publish)
}

pub proof fn lemma_every_answered_bless_releases_its_markers(v: Promote)
    ensures
        run_releases_spec(v),
{
}

// ---- the key of one try's marker ----

pub open spec fn nibble(t: u64, i: u64) -> u64 {
    (t >> ((60 - 4 * i) as u64)) & 15u64
}

pub open spec fn hex_digit(n: u64) -> u8 {
    if n < 10 { (48 + n) as u8 } else { (87 + n) as u8 }
}

pub open spec fn is_hex(b: u8) -> bool {
    (48 <= b <= 57) || (97 <= b <= 102)
}

#[cfg(not(feature = "mut_marker_try_dropped"))]
pub open spec fn try_spec(t: u64) -> Seq<u8> {
    Seq::new(16, |i: int| hex_digit(nibble(t, i as u64)))
}

/// Mutation: every try of an owner puts the same key.
#[cfg(feature = "mut_marker_try_dropped")]
pub open spec fn try_spec(t: u64) -> Seq<u8> {
    Seq::new(16, |i: int| 48u8)
}

fn digit(t: u64, i: u64) -> (r: u8)
    requires
        i < 16,
    ensures
        r == hex_digit(nibble(t, i)),
{
    let shift: u64 = 60 - 4 * i;
    let n = (t >> shift) & 15u64;
    assert(n < 16) by (bit_vector)
        requires
            n == (t >> shift) & 15u64,
    ;
    if n < 10 { (48 + n) as u8 } else { (87 + n) as u8 }
}

/// The try segment of a marker key: `t` in 16 lowercase hex digits.
pub fn try_segment(t: u64) -> (r: [u8; 16])
    ensures
        r@ == try_spec(t),
{
    let r = if cfg!(feature = "mut_marker_try_dropped") {
        [48u8; 16]
    } else {
        [
            digit(t, 0), digit(t, 1), digit(t, 2), digit(t, 3), digit(t, 4), digit(t, 5), digit(t, 6), digit(t, 7),
            digit(t, 8), digit(t, 9), digit(t, 10), digit(t, 11), digit(t, 12), digit(t, 13), digit(t, 14), digit(t, 15),
        ]
    };
    assert(r@ =~= try_spec(t));
    r
}

/// Safety: two tries write different segments, so their keys differ (a marker's key is `{pack}.pack.{owner}.{segment}.mk`).
pub proof fn thm_two_tries_never_share_a_marker_key(a: u64, b: u64)
    requires
        a != b,
    ensures
        try_spec(a) != try_spec(b),
{
    if try_spec(a) == try_spec(b) {
        assert forall|i: u64| i < 16 implies #[trigger] nibble(a, i) == nibble(b, i) by {
            let x = nibble(a, i);
            let y = nibble(b, i);
            let sh = (60 - 4 * i) as u64;
            assert(x < 16) by (bit_vector)
                requires
                    x == (a >> sh) & 15u64,
            ;
            assert(y < 16) by (bit_vector)
                requires
                    y == (b >> sh) & 15u64,
            ;
            assert(try_spec(a)[i as int] == try_spec(b)[i as int]);
        }
        assert(nibble(a, 0) == nibble(b, 0) && nibble(a, 1) == nibble(b, 1) && nibble(a, 2) == nibble(b, 2) && nibble(a, 3) == nibble(b, 3));
        assert(nibble(a, 4) == nibble(b, 4) && nibble(a, 5) == nibble(b, 5) && nibble(a, 6) == nibble(b, 6) && nibble(a, 7) == nibble(b, 7));
        assert(nibble(a, 8) == nibble(b, 8) && nibble(a, 9) == nibble(b, 9) && nibble(a, 10) == nibble(b, 10) && nibble(a, 11) == nibble(b, 11));
        assert(nibble(a, 12) == nibble(b, 12) && nibble(a, 13) == nibble(b, 13) && nibble(a, 14) == nibble(b, 14) && nibble(a, 15) == nibble(b, 15));
        assert(a == b) by (bit_vector)
            requires
                (a >> 60u64) & 15u64 == (b >> 60u64) & 15u64,
                (a >> 56u64) & 15u64 == (b >> 56u64) & 15u64,
                (a >> 52u64) & 15u64 == (b >> 52u64) & 15u64,
                (a >> 48u64) & 15u64 == (b >> 48u64) & 15u64,
                (a >> 44u64) & 15u64 == (b >> 44u64) & 15u64,
                (a >> 40u64) & 15u64 == (b >> 40u64) & 15u64,
                (a >> 36u64) & 15u64 == (b >> 36u64) & 15u64,
                (a >> 32u64) & 15u64 == (b >> 32u64) & 15u64,
                (a >> 28u64) & 15u64 == (b >> 28u64) & 15u64,
                (a >> 24u64) & 15u64 == (b >> 24u64) & 15u64,
                (a >> 20u64) & 15u64 == (b >> 20u64) & 15u64,
                (a >> 16u64) & 15u64 == (b >> 16u64) & 15u64,
                (a >> 12u64) & 15u64 == (b >> 12u64) & 15u64,
                (a >> 8u64) & 15u64 == (b >> 8u64) & 15u64,
                (a >> 4u64) & 15u64 == (b >> 4u64) & 15u64,
                (a >> 0u64) & 15u64 == (b >> 0u64) & 15u64,
        ;
    }
}

// ---- reading the token back ----

pub open spec fn has_dot(s: Seq<u8>, end: int) -> bool {
    exists|j: int| 0 <= j < end && #[trigger] s[j] == 46u8
}

/// `s` ends in `.` and a try, after at least one `.` of the token itself.
pub open spec fn ends_in_try(s: Seq<u8>) -> bool {
    s.len() >= 17 && s[s.len() - 17] == 46u8 && (forall|i: int| s.len() - 16 <= i < s.len() ==> is_hex(#[trigger] s[i])) && has_dot(s, s.len() - 17)
}

#[cfg(not(any(feature = "mut_marker_try_unread", feature = "mut_marker_try_strips_lease")))]
pub open spec fn fence_len_spec(s: Seq<u8>) -> int {
    if ends_in_try(s) { s.len() - 17 } else { s.len() as int }
}

/// Mutations: a try is read as part of the token; or a key is cut 17 bytes from its end whatever precedes them.
#[cfg(any(feature = "mut_marker_try_unread", feature = "mut_marker_try_strips_lease"))]
pub open spec fn fence_len_spec(s: Seq<u8>) -> int {
    if cfg!(feature = "mut_marker_try_unread") || s.len() < 17 || s[s.len() - 17] != 46u8 { s.len() as int } else { s.len() - 17 }
}

/// How many bytes of `s` (what follows the `@` of a marker key's owner segment, without `.mk`) are the holder's token `{gen}.{lease}`.
#[allow(clippy::manual_range_contains)] // Verus has no spec for `RangeInclusive::contains`
pub fn fence_len(s: &[u8]) -> (r: usize)
    ensures
        r as int == fence_len_spec(s@),
        r <= s@.len(),
{
    let n = s.len();
    if cfg!(feature = "mut_marker_try_unread") || n < 17 || s[n - 17] != 46u8 {
        return n;
    }
    if cfg!(feature = "mut_marker_try_strips_lease") {
        return n - 17;
    }
    let mut i = n - 16;
    while i < n
        invariant
            n == s@.len(),
            n >= 17,
            n - 16 <= i <= n,
            forall|k: int| n - 16 <= k < i ==> is_hex(#[trigger] s@[k]),
        decreases n - i,
    {
        let b = s[i];
        if !((48 <= b && b <= 57) || (97 <= b && b <= 102)) {
            assert(!is_hex(s@[i as int]));
            return n;
        }
        i += 1;
    }
    let mut j = 0;
    while j < n - 17
        invariant
            n == s@.len(),
            n >= 17,
            j <= n - 17,
            s@[n - 17] == 46u8,
            forall|k: int| n - 16 <= k < n ==> is_hex(#[trigger] s@[k]),
            forall|k: int| 0 <= k < j ==> #[trigger] s@[k] != 46u8,
        decreases n - 17 - j,
    {
        if s[j] == 46u8 {
            assert(has_dot(s@, n - 17));
            return n - 17;
        }
        j += 1;
    }
    n
}

/// A key from before tries, `{gen}.{lease}` with its one `.`, is read whole: its token is what its writer wrote.
pub proof fn thm_a_key_without_a_try_reads_whole(s: Seq<u8>, dot: int)
    requires
        forall|i: int| 0 <= i < s.len() && i != dot ==> #[trigger] s[i] != 46u8,
    ensures
        fence_len_spec(s) == s.len(),
{
    if s.len() >= 17 && s[s.len() - 17] == 46u8 {
        assert(s.len() - 17 == dot);
        assert(!has_dot(s, s.len() - 17));
    }
}

/// Liveness partner: the try [`try_segment`] wrote is taken off, so the token is read and the marker can be reclaimed.
pub proof fn thm_a_try_is_not_part_of_the_token(token: Seq<u8>, t: u64)
    requires
        has_dot(token, token.len() as int),
    ensures
        fence_len_spec(token + seq![46u8] + try_spec(t)) == token.len(),
        (token + seq![46u8] + try_spec(t)).subrange(0, token.len() as int) == token,
{
    let s = token + seq![46u8] + try_spec(t);
    assert(s.len() == token.len() + 17);
    assert(s[token.len() as int] == 46u8);
    assert forall|i: int| s.len() - 16 <= i < s.len() implies is_hex(#[trigger] s[i]) by {
        let k = i - token.len() - 1;
        assert(s[i] == try_spec(t)[k]);
        let n = nibble(t, k as u64);
        let sh = (60 - 4 * (k as u64)) as u64;
        assert(n < 16) by (bit_vector)
            requires
                n == (t >> sh) & 15u64,
        ;
    }
    let j = choose|j: int| 0 <= j < token.len() && #[trigger] token[j] == 46u8;
    assert(s[j] == 46u8);
    assert(has_dot(s, s.len() - 17));
    assert(s.subrange(0, token.len() as int) =~= token);
}

} // verus!
