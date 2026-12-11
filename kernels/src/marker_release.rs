//! Which pending-publish markers a published manifest releases (`ContentStore::end_publish`): pure per marker, proven with Verus, called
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
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red, and glidefs's `an_unnamed_marker_stays_and_an_unconfirmed_one_returns`
//! fail): `mut_marker_released_unnamed` (every marker of the ticket is deleted), `mut_marker_retired_unconfirmed` (a delete that was not
//! confirmed retires the marker: the pack loses its guard).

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

} // verus!
