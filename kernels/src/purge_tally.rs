//! When a snapshot purge may report done (`ContentStore::purge_incarnation_keys`): a tally proven with Verus and folded verbatim by the
//! purge, over every listing and delete it issues.
//!
//! A purge lists the objects under a disk's snapshot and owner-marker prefixes and deletes each. Each listing entry's outcome, and each
//! failure of a listing, is an [`Item`]; the purge folds them with [`tally_step`] and asks [`purge_verdict`] whether it may report done.
//!
//! * [`thm_done_means_every_item_was_removed`]: for every sequence of items, the verdict is `Done` exactly when each item is `Gone` (the
//!   delete succeeded, or the object was already gone): a failed listing, a failed delete and a refused key each keep the verdict from
//!   `Done`, whatever order the items arrive in and however many there are.
//! * Typed kinds: the verdict names the failing kind by rank (a failed listing, then a failed delete, then a refusal).
//! * Liveness partner [`thm_a_clean_retry_completes`]: the tally starts empty on every call, so a failure in one purge does not poison the
//!   next; a pass whose items are all `Gone` is `Done` (delete is idempotent, an absent object counts as gone). A retried purge completes
//!   under axiom `E-s3-available` (the store eventually answers a whole pass without a fault); ranking: the objects still under the
//!   prefix, which a pass that deletes any of them strictly lowers.
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red): `mut_s4_purge_swallows` (today: failures are lost, the purge
//! always reports done), `mut_purge_refuses_clean` (the liveness partner: a pass of only `Gone` items is not done).

#[cfg(verus_only)]
use crate::key_grammar::{lit_exports as exports_lit, no_slash};
use vstd::prelude::*;

verus! {

/// `/snapshots/`
pub open spec fn snapshots_word() -> Seq<u8> {
    seq![47u8, 115u8, 110u8, 97u8, 112u8, 115u8, 104u8, 111u8, 116u8, 115u8, 47u8]
}

/// `/snapshot-owners/`
pub open spec fn owners_word() -> Seq<u8> {
    seq![47u8, 115u8, 110u8, 97u8, 112u8, 115u8, 104u8, 111u8, 116u8, 45u8, 111u8, 119u8, 110u8, 101u8, 114u8, 115u8, 47u8]
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Item {
    /// The object was deleted, or was already gone.
    Gone,
    /// A listing under a purge prefix failed.
    ListFailed,
    /// A delete failed (anything but not-found).
    DeleteFailed,
    /// The purge gate refused the key (it is a pack's).
    Refused,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Tally {
    pub list_failed: bool,
    pub delete_failed: bool,
    pub refused: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    /// Nothing under the prefixes remains: report done.
    Done,
    /// A listing failed: objects may remain unseen.
    ListFailed,
    /// A delete failed: objects remain.
    DeleteFailed,
    /// A key was refused: an object remains by the gate's decision.
    Refused,
}

pub open spec fn empty_spec() -> Tally {
    Tally { list_failed: false, delete_failed: false, refused: false }
}

#[cfg(not(feature = "mut_s4_purge_swallows"))]
pub open spec fn step_spec(t: Tally, i: Item) -> Tally {
    match i {
        Item::Gone => t,
        Item::ListFailed => Tally { list_failed: true, ..t },
        Item::DeleteFailed => Tally { delete_failed: true, ..t },
        Item::Refused => Tally { refused: true, ..t },
    }
}

/// Mutation (today): a failed listing, a failed delete and a refusal are logged and lost.
#[cfg(feature = "mut_s4_purge_swallows")]
pub open spec fn step_spec(t: Tally, i: Item) -> Tally {
    t
}

#[cfg(not(feature = "mut_purge_refuses_clean"))]
pub open spec fn verdict_spec(t: Tally) -> Verdict {
    if t.list_failed {
        Verdict::ListFailed
    } else if t.delete_failed {
        Verdict::DeleteFailed
    } else if t.refused {
        Verdict::Refused
    } else {
        Verdict::Done
    }
}

/// Mutation: a pass that found nothing wrong is not done.
#[cfg(feature = "mut_purge_refuses_clean")]
pub open spec fn verdict_spec(t: Tally) -> Verdict {
    if t.list_failed {
        Verdict::ListFailed
    } else {
        Verdict::DeleteFailed
    }
}

pub fn tally_empty() -> (r: Tally)
    ensures
        r == empty_spec(),
{
    Tally { list_failed: false, delete_failed: false, refused: false }
}

pub fn tally_step(t: Tally, i: Item) -> (r: Tally)
    ensures
        r == step_spec(t, i),
{
    #[cfg(not(feature = "mut_s4_purge_swallows"))]
    {
        match i {
            Item::Gone => t,
            Item::ListFailed => Tally { list_failed: true, ..t },
            Item::DeleteFailed => Tally { delete_failed: true, ..t },
            Item::Refused => Tally { refused: true, ..t },
        }
    }
    #[cfg(feature = "mut_s4_purge_swallows")]
    {
        t
    }
}

pub fn purge_verdict(t: Tally) -> (r: Verdict)
    ensures
        r == verdict_spec(t),
{
    #[cfg(not(feature = "mut_purge_refuses_clean"))]
    {
        if t.list_failed {
            Verdict::ListFailed
        } else if t.delete_failed {
            Verdict::DeleteFailed
        } else if t.refused {
            Verdict::Refused
        } else {
            Verdict::Done
        }
    }
    #[cfg(feature = "mut_purge_refuses_clean")]
    {
        if t.list_failed { Verdict::ListFailed } else { Verdict::DeleteFailed }
    }
}

/// The tally after folding `items` in order from the empty tally.
pub open spec fn tally_of(items: Seq<Item>) -> Tally
    decreases items.len(),
{
    if items.len() == 0 {
        empty_spec()
    } else {
        step_spec(tally_of(items.drop_last()), items.last())
    }
}

pub open spec fn occurs(items: Seq<Item>, x: Item) -> bool {
    exists|k: int| 0 <= k < items.len() && items[k] == x
}

pub open spec fn absent(items: Seq<Item>, x: Item) -> bool {
    !occurs(items, x)
}

/// A tally records exactly the failures among the items folded into it.
pub open spec fn tally_inv(t: Tally, items: Seq<Item>) -> bool {
    &&& t.list_failed <==> occurs(items, Item::ListFailed)
    &&& t.delete_failed <==> occurs(items, Item::DeleteFailed)
    &&& t.refused <==> occurs(items, Item::Refused)
}

proof fn lemma_has_extends(items: Seq<Item>, x: Item)
    requires
        items.len() > 0,
    ensures
        occurs(items, x) <==> (occurs(items.drop_last(), x) || items.last() == x),
{
    let init = items.drop_last();
    if occurs(items, x) && items.last() != x {
        let k = choose|k: int| 0 <= k < items.len() && items[k] == x;
        assert(k < init.len());
        assert(init[k] == x);
    }
    if occurs(init, x) {
        let k = choose|k: int| 0 <= k < init.len() && init[k] == x;
        assert(items[k] == x);
    }
    if items.last() == x {
        assert(items[items.len() - 1] == x);
    }
}

proof fn lemma_the_tally_records_every_failure(items: Seq<Item>)
    ensures
        tally_inv(tally_of(items), items),
    decreases items.len(),
{
    if items.len() > 0 {
        let init = items.drop_last();
        lemma_the_tally_records_every_failure(init);
        lemma_has_extends(items, Item::ListFailed);
        lemma_has_extends(items, Item::DeleteFailed);
        lemma_has_extends(items, Item::Refused);
    }
}

/// The row's whole text: the purge reports done exactly when every item it met was removed (deleted or already gone); no failed listing,
/// failed delete or refused key is reported as done.
pub proof fn thm_done_means_every_item_was_removed(items: Seq<Item>)
    ensures
        verdict_spec(tally_of(items)) is Done <==> forall|k: int| 0 <= k < items.len() ==> #[trigger] items[k] == Item::Gone,
{
    lemma_the_tally_records_every_failure(items);
    let t = tally_of(items);
    if verdict_spec(t) is Done {
        assert forall|k: int| 0 <= k < items.len() implies #[trigger] items[k] == Item::Gone by {
            match items[k] {
                Item::Gone => {},
                Item::ListFailed => { assert(occurs(items, Item::ListFailed)); },
                Item::DeleteFailed => { assert(occurs(items, Item::DeleteFailed)); },
                Item::Refused => { assert(occurs(items, Item::Refused)); },
            }
        }
    }
    if forall|k: int| 0 <= k < items.len() ==> #[trigger] items[k] == Item::Gone {
        assert(absent(items, Item::ListFailed));
        assert(absent(items, Item::DeleteFailed));
        assert(absent(items, Item::Refused));
    }
}

/// Liveness partner: a pass whose every item is `Gone` is done, whatever came before it (the tally starts empty), and the empty pass is
/// done.
pub proof fn thm_a_clean_retry_completes(items: Seq<Item>)
    requires
        forall|k: int| 0 <= k < items.len() ==> #[trigger] items[k] == Item::Gone,
    ensures
        verdict_spec(tally_of(items)) is Done,
        verdict_spec(empty_spec()) is Done,
{
    thm_done_means_every_item_was_removed(items);
    assert(tally_of(Seq::<Item>::empty()) == empty_spec());
}

/// What a purge makes of a listed key after the delete: the gate refuses every key but the shapes today's deleters name (`key_grammar::purge_allowed`), else the delete's result.
pub open spec fn item_spec(db: Seq<u8>, key: Seq<u8>, deleted_ok: bool) -> Item {
    if !crate::key_grammar::purge_allowed_spec(db, key) {
        Item::Refused
    } else if deleted_ok {
        Item::Gone
    } else {
        Item::DeleteFailed
    }
}

/// The prefix a purge lists: `{db}/exports/{pool}/snapshots/{name}/`, or `.../snapshot-owners/{name}/` for owner markers.
pub open spec fn prefix_spec(db: Seq<u8>, pool: Seq<u8>, name: Seq<u8>, owners: bool) -> Seq<u8> {
    db + exports_lit() + pool + (if owners { owners_word() } else { snapshots_word() }) + name + seq![47u8]
}

proof fn lemma_base_facts(db: Seq<u8>, base: Seq<u8>, pool: Seq<u8>)
    requires
        base == db + exports_lit() + pool,
    ensures
        base.len() >= db.len() + 9,
        base.subrange(0, db.len() as int) =~= db,
        base.subrange(db.len() as int, db.len() + 9int) =~= exports_lit(),
        base.skip(db.len() + 9int) =~= pool,
{
    assert(exports_lit().len() == 9);
}

proof fn lemma_base_of_facts(db: Seq<u8>, base: Seq<u8>)
    requires
        base.len() >= db.len() + 9,
        base.subrange(0, db.len() as int) =~= db,
        base.subrange(db.len() as int, db.len() + 9int) =~= exports_lit(),
    ensures
        base =~= db + exports_lit() + base.skip(db.len() + 9int),
{
    assert(exports_lit().len() == 9);
}

fn append(v: &mut Vec<u8>, s: &[u8])
    ensures
        final(v)@ == old(v)@ + s@,
{
    let ghost before = v@;
    v.extend_from_slice(s);
    proof {
        assert(v@ =~= before + s@);
    }
}

/// No byte of `s[from..]` is a slash.
fn no_slash_from(s: &[u8], from: usize) -> (r: bool)
    requires
        from <= s.len(),
    ensures
        r == no_slash(s@.skip(from as int)),
{
    let mut i = from;
    while i < s.len()
        invariant
            from <= i <= s.len(),
            forall|k: int| from <= k < i ==> #[trigger] s@[k] != 47u8,
        decreases s.len() - i,
    {
        if s[i] == 47u8 {
            proof {
                assert(s@.skip(from as int)[(i - from) as int] == s@[i as int]);
            }
            return false;
        }
        i += 1;
    }
    proof {
        assert forall|k: int| 0 <= k < s@.skip(from as int).len() implies #[trigger] s@.skip(from as int)[k] != 47u8 by {
            assert(s@.skip(from as int)[k] == s@[from as int + k]);
        }
    }
    true
}

/// The prefix a purge lists, built only for a `base` that is `{db}/exports/{pool}` with a one-segment pool and a one-segment `name`
/// (`ContentStore`'s base path and `validate_export_name`): `None` otherwise, and the purge fails closed. Every key a listing under the
/// prefix returns is then a `snapshots_key` or `owner_marker_key` of that pool, which is no pack's key
/// ([`thm_a_listed_key_is_never_refused`]).
#[cfg(not(any(feature = "mut_purge_prefix_unchecked", feature = "mut_purge_prefix_refuses_all")))]
pub fn purge_prefix(db: &[u8], base: &[u8], name: &[u8], owners: bool) -> (r: Option<Vec<u8>>)
    ensures
        r is Some ==> exists|pool: Seq<u8>| #![trigger prefix_spec(db@, pool, name@, owners)]
            no_slash(pool) && no_slash(name@) && base@ == db@ + exports_lit() + pool
                && r.unwrap()@ == prefix_spec(db@, pool, name@, owners),
        (exists|pool: Seq<u8>| no_slash(pool) && base@ == db@ + exports_lit() + pool) && no_slash(name@) ==> r is Some,
{
    let exports: [u8; 9] = [47u8, 101u8, 120u8, 112u8, 111u8, 114u8, 116u8, 115u8, 47u8];
    let snapshots: [u8; 11] = [47u8, 115u8, 110u8, 97u8, 112u8, 115u8, 104u8, 111u8, 116u8, 115u8, 47u8];
    let owner_word: [u8; 17] = [47u8, 115u8, 110u8, 97u8, 112u8, 115u8, 104u8, 111u8, 116u8, 45u8, 111u8, 119u8, 110u8, 101u8, 114u8, 115u8, 47u8];
    proof {
        assert(exports@ =~= exports_lit());
        assert(snapshots@ =~= snapshots_word());
        assert(owner_word@ =~= owners_word());
    }
    if !crate::key_grammar::matches_at(base, 0, db) {
        proof {
            assert forall|pool: Seq<u8>| !(no_slash(pool) && base@ == db@ + exports_lit() + pool) by {
                if no_slash(pool) && base@ == db@ + exports_lit() + pool {
                    lemma_base_facts(db@, base@, pool);
                }
            }
        }
        return None;
    }
    if !crate::key_grammar::matches_at(base, db.len(), exports.as_slice()) {
        proof {
            assert forall|pool: Seq<u8>| !(no_slash(pool) && base@ == db@ + exports_lit() + pool) by {
                if no_slash(pool) && base@ == db@ + exports_lit() + pool {
                    lemma_base_facts(db@, base@, pool);
                }
            }
        }
        return None;
    }
    let start = db.len() + 9;
    proof {
        lemma_base_of_facts(db@, base@);
    }
    if !no_slash_from(base, start) {
        proof {
            assert forall|pool: Seq<u8>| !(no_slash(pool) && base@ == db@ + exports_lit() + pool) by {
                if no_slash(pool) && base@ == db@ + exports_lit() + pool {
                    lemma_base_facts(db@, base@, pool);
                }
            }
        }
        return None;
    }
    if !no_slash_from(name, 0) {
        proof {
            assert(name@.skip(0) =~= name@);
        }
        return None;
    }
    proof {
        assert(name@.skip(0) =~= name@);
    }
    let mut v: Vec<u8> = Vec::new();
    append(&mut v, base);
    if owners {
        append(&mut v, owner_word.as_slice());
    } else {
        append(&mut v, snapshots.as_slice());
    }
    append(&mut v, name);
    append(&mut v, &[47u8]);
    proof {
        let pool = base@.skip(start as int);
        assert(base@ =~= db@ + exports_lit() + pool);
        assert(v@ =~= prefix_spec(db@, pool, name@, owners));
    }
    Some(v)
}

/// Mutations: `mut_purge_prefix_unchecked` admits a pool of several segments (`x/chunks/y` makes the purge's keys a pack's);
/// `mut_purge_prefix_refuses_all` is the liveness partner: no base is accepted.
#[cfg(any(feature = "mut_purge_prefix_unchecked", feature = "mut_purge_prefix_refuses_all"))]
pub fn purge_prefix(db: &[u8], base: &[u8], name: &[u8], owners: bool) -> (r: Option<Vec<u8>>)
    ensures
        r is Some ==> exists|pool: Seq<u8>| #![trigger prefix_spec(db@, pool, name@, owners)]
            no_slash(pool) && no_slash(name@) && base@ == db@ + exports_lit() + pool
                && r.unwrap()@ == prefix_spec(db@, pool, name@, owners),
        (exists|pool: Seq<u8>| no_slash(pool) && base@ == db@ + exports_lit() + pool) && no_slash(name@) ==> r is Some,
{
    #[cfg(feature = "mut_purge_prefix_refuses_all")]
    {
        None
    }
    #[cfg(all(feature = "mut_purge_prefix_unchecked", not(feature = "mut_purge_prefix_refuses_all")))]
    {
        let mut v: Vec<u8> = Vec::new();
        append(&mut v, base);
        append(&mut v, if owners { &[47u8, 115u8, 110u8, 97u8, 112u8, 115u8, 104u8, 111u8, 116u8, 45u8, 111u8, 119u8, 110u8, 101u8, 114u8, 115u8, 47u8][..] } else { &[47u8, 115u8, 110u8, 97u8, 112u8, 115u8, 104u8, 111u8, 116u8, 115u8, 47u8][..] });
        append(&mut v, name);
        append(&mut v, &[47u8]);
        Some(v)
    }
}

/// `Refused` has no exit by retry, so it must be unreachable for the keys a purge lists. Every key under a prefix [`purge_prefix`] built
/// is `prefix + rest`, a `snapshots_key` or `owner_marker_key` of a one-segment pool, which is no pack's key
/// (`key_grammar::thm_the_keys_a_purge_deletes_today_are_allowed`; a listed rest is one or two non-empty segments). So a pass over such keys whose listing and deletes all succeed is `Done`,
/// with no axiom beyond `E-s3-available` (the faults clear).
pub proof fn thm_a_listed_key_is_never_refused(db: Seq<u8>, pool: Seq<u8>, name: Seq<u8>, owners: bool, rest: Seq<u8>)
    requires
        no_slash(pool),
        pool.len() > 0,
        no_slash(name),
        name.len() > 0,
        crate::key_grammar::listed_rest(rest),
    ensures
        crate::key_grammar::purge_allowed_spec(db, prefix_spec(db, pool, name, owners) + rest),
{
    crate::key_grammar::thm_the_keys_a_purge_deletes_today_are_allowed(db, pool, name, rest);
    let word = if owners { crate::key_grammar::word_snapshot_owners() } else { crate::key_grammar::word_snapshots() };
    assert(prefix_spec(db, pool, name, owners) + rest =~= crate::key_grammar::pool_key(db, pool, word + seq![47u8] + name + seq![47u8] + rest)) by {
        assert((if owners { owners_word() } else { snapshots_word() }) =~= seq![47u8] + word + seq![47u8]);
    }
}

/// A retried purge completes: a pass over keys listed under a built prefix whose deletes all succeed is `Done`.
pub proof fn thm_a_retry_over_listed_keys_completes(db: Seq<u8>, pool: Seq<u8>, name: Seq<u8>, keys: Seq<Seq<u8>>, owners: Seq<bool>, rests: Seq<Seq<u8>>)
    requires
        no_slash(pool),
        pool.len() > 0,
        no_slash(name),
        name.len() > 0,
        forall|i: int| 0 <= i < rests.len() ==> crate::key_grammar::listed_rest(#[trigger] rests[i]),
        keys.len() == owners.len(),
        keys.len() == rests.len(),
        forall|i: int| 0 <= i < keys.len() ==> #[trigger] keys[i] == prefix_spec(db, pool, name, owners[i]) + rests[i],
    ensures
        verdict_spec(tally_of(Seq::new(keys.len(), |i: int| item_spec(db, keys[i], true)))) is Done,
{
    let items = Seq::new(keys.len(), |i: int| item_spec(db, keys[i], true));
    assert forall|k: int| 0 <= k < items.len() implies #[trigger] items[k] == Item::Gone by {
        thm_a_listed_key_is_never_refused(db, pool, name, owners[k], rests[k]);
    }
    thm_a_clean_retry_completes(items);
}

} // verus!