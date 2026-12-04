//! Whether an export's lifecycle operation may run while a resize holds the export, as a pure function proven with Verus, called verbatim by
//! `glidefs`'s `ExportRouter` (`create_export`, `remove_export`, `promote_export`, `enforce_attach_fence`, and `resize_export` itself).
//!
//! A resize drains the export, removes it from the router and recreates it as a fork of its own manifest. Between the remove and the create
//! the name is registered nowhere: an attach, a create, a detach, a purge or a promote of that name that ran in that window found no export,
//! or created a second one, while the manifest still belonged to the resize (N4). A resize therefore CLAIMS the name before it drains and
//! releases it when it ends, on every path (the claim is a guard that releases on drop), and every other operation on the name is refused
//! while the claim stands.
//!
//! * [`op_admits`]: a second claim, and every foreign operation, is refused while the name is claimed; the resize's own steps run only
//!   under its claim.
//! * [`thm_no_foreign_operation_runs_inside_a_resize`]: through any interleaving of claim, the resize's remove and recreate, release and any
//!   foreign operation, no foreign operation was admitted while the claim stood.
//! * Liveness: [`lemma_a_released_claim_admits_every_operation`] (a refusal ends when the claim is released) and
//!   [`lemma_a_resize_that_ends_releases_its_claim`] (the claim guard's release is the last event of every resize, whether it succeeded or failed:
//!   from any state the release leaves the name unclaimed).
//!
//! Mutation (`scripts/verify-kernels.sh --features mut_n4_today` must go red): every operation is admitted, as before the claim.

use vstd::prelude::*;

verus! {

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Op {
    /// A resize asks to claim the name.
    Claim,
    /// A step of the resize that holds the claim (remove, recreate, save).
    OwnerStep,
    /// Any other operation on the name: create, attach, detach, purge, promote.
    Foreign,
}

pub open spec fn admits_spec(op: Op, claimed: bool, mine: bool) -> bool {
    if cfg!(feature = "mut_n4_today") {
        true
    } else {
        match op {
            Op::Claim => !claimed,
            Op::OwnerStep => claimed && mine,
            Op::Foreign => !claimed,
        }
    }
}

/// `claimed`: some resize holds the name; `mine`: this task is that resize.
pub fn op_admits(op: Op, claimed: bool, mine: bool) -> (b: bool)
    ensures
        b == admits_spec(op, claimed, mine),
{
    if cfg!(feature = "mut_n4_today") {
        return true;
    }
    match op {
        Op::Claim => !claimed,
        Op::OwnerStep => claimed && mine,
        Op::Foreign => !claimed,
    }
}

/// The name's state: whether a resize holds it, whether an export is registered under it, and whether a foreign operation was ever admitted
/// while the claim stood.
pub struct Name {
    pub claimed: bool,
    pub registered: bool,
    pub intruded: bool,
}

pub enum Event {
    Claim,
    /// The resize removes the export (the window opens).
    Remove,
    /// The resize recreates it (the window closes).
    Recreate,
    /// The resize ends, by success or failure: the guard drops.
    Release,
    /// A foreign operation arrives.
    Foreign,
}

pub open spec fn step(n: Name, e: Event) -> Name {
    match e {
        Event::Claim => if admits_spec(Op::Claim, n.claimed, false) { Name { claimed: true, intruded: false, ..n } } else { n },
        Event::Remove => if admits_spec(Op::OwnerStep, n.claimed, true) { Name { registered: false, ..n } } else { n },
        Event::Recreate => if admits_spec(Op::OwnerStep, n.claimed, true) { Name { registered: true, ..n } } else { n },
        Event::Release => Name { claimed: false, ..n },
        Event::Foreign => if admits_spec(Op::Foreign, n.claimed, false) {
            Name { intruded: n.intruded || n.claimed, ..n }
        } else {
            n
        },
    }
}

/// While a resize holds the name no foreign operation was admitted.
pub open spec fn inv(n: Name) -> bool {
    n.claimed ==> !n.intruded
}

pub proof fn lemma_every_event_keeps_the_invariant(n: Name, e: Event)
    requires
        inv(n),
    ensures
        inv(step(n, e)),
{
}

/// N4: no foreign operation runs inside a resize: from any state in the invariant, whatever events follow, while the claim stands nothing
/// foreign was admitted (so none saw the name unregistered between the remove and the recreate).
pub proof fn thm_no_foreign_operation_runs_inside_a_resize(n: Name, e: Event)
    requires
        inv(n),
    ensures
        step(n, e).claimed ==> !step(n, e).intruded,
{
    lemma_every_event_keeps_the_invariant(n, e);
}

/// Liveness: a refusal ends when the claim is released: with no claim every operation is admitted.
pub proof fn lemma_a_released_claim_admits_every_operation(n: Name)
    requires
        !step(n, Event::Release).claimed,
    ensures
        admits_spec(Op::Foreign, step(n, Event::Release).claimed, false),
        admits_spec(Op::Claim, step(n, Event::Release).claimed, false),
{
}

/// Liveness: the release is the last event of every resize, and from any state it leaves the name unclaimed.
pub proof fn lemma_a_resize_that_ends_releases_its_claim(n: Name)
    ensures
        !step(n, Event::Release).claimed,
{
}

} // verus!

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nothing_foreign_runs_while_a_resize_holds_the_name() {
        assert!(op_admits(Op::Claim, false, false));
        assert!(!op_admits(Op::Claim, true, false), "a second resize is refused");
        assert!(!op_admits(Op::Foreign, true, false), "a create, attach, detach, purge or promote is refused");
        assert!(op_admits(Op::Foreign, false, false));
        assert!(op_admits(Op::OwnerStep, true, true));
        assert!(!op_admits(Op::OwnerStep, true, false), "another task's step is foreign");
        assert!(!op_admits(Op::OwnerStep, false, true), "no step without a claim");
    }
}
