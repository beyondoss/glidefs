//! Order at the CAS of an export head. Each decision is for the exact predecessor
//! the store checks, including a retry after a lost answer. A request in flight
//! has no effect until its CAS applies. The empty key and a retired key differ.
use vstd::prelude::*;

verus! {

/// A mode-only caller may write only before the first numbered command. An
/// equal generation is a retry only with the same payload.
pub open spec fn accepts_mode(last: Option<u64>, next: Option<u64>, same: bool) -> bool {
    match last {
        None => true,
        Some(l) => match next {
            None => false,
            Some(n) => n > l || (n == l && same),
        },
    }
}

pub fn set_mode(last: Option<u64>, next: Option<u64>, same: bool) -> (ok: bool)
    ensures ok == accepts_mode(last, next, same),
{
    if cfg!(feature = "mut_flush_order_ignored") { return true; }
    match (last, next) {
        (None, _) => true,
        (Some(_), None) => false,
        (Some(l), Some(n)) => n > l || (n == l && same),
    }
}

pub proof fn thm_an_applied_mode_never_goes_back(g: u64, next: Option<u64>, same: bool)
    ensures
        accepts_mode(Some(g), next, same) ==> next is Some && (next->Some_0 >= g),
        accepts_mode(Some(g), next, false) ==> next is Some && (next->Some_0 > g),
        accepts_mode(Some(g), Some(g), true),
{}

/// A successor uses the retired key's own ETag, never create-if-absent.
/// Only a strictly newer composite token may make one.
#[derive(Debug, PartialEq, Eq)]
pub struct Successor {
    through: u128,
}

impl Successor {
    pub closed spec fn floor(&self) -> u128 { self.through }

    pub fn through(&self) -> (r: u128)
        ensures r == self.floor(),
    {
        self.through
    }
}

pub fn successor(through: u128, token: u128) -> (r: Option<Successor>)
    ensures
        r is Some <==> token > through,
        r is Some ==> (r->Some_0).floor() == through,
{
    if cfg!(feature = "mut_reopen_retired_head") || token > through {
        Some(Successor { through })
    } else {
        None
    }
}

/// A purge advances a floor. A failed successor's unwind removes its own
/// physical volume and restores the floor, even at token zero.
pub fn after_delete(before: Option<u128>, retire: Option<u128>) -> (r: Option<u128>)
    ensures
        (r is None) <==> (before is None && retire is None),
        before is Some ==> r is Some && (r->Some_0 >= before->Some_0),
        retire is Some ==> r is Some && (r->Some_0 >= retire->Some_0),
        r == before || r == retire,
{
    if cfg!(feature = "mut_retired_floor_lost") { return retire; }
    match (before, retire) {
        (Some(b), Some(n)) if b > n => before,
        (_, Some(_)) => retire,
        (_, None) => before,
    }
}

/// The entire history after a retirement. Each entry is the floor and an
/// optional new creation token. An unwind has no live creation but still
/// carries the same floor. A stale CAS adds no entry.
pub open spec fn follows_retirement(history: Seq<(u128, Option<u128>)>, floor: u128) -> bool {
    forall|i: int| 0 <= i < history.len() ==> {
        let step = #[trigger] history[i];
        &&& (if i == 0 { step.0 >= floor } else { step.0 >= history[i-1].0 })
        &&& step.1 is Some ==> (step.1->Some_0 > step.0)
    }
}

pub proof fn thm_a_delayed_birth_never_crosses_retirement(h: Seq<(u128, Option<u128>)>, floor: u128, i: int)
    requires follows_retirement(h, floor), 0 <= i < h.len(),
    ensures h[i].0 >= floor, h[i].1 is Some ==> (h[i].1->Some_0 > floor),
    decreases i,
{
    if i > 0 {
        thm_a_delayed_birth_never_crosses_retirement(h, floor, i-1);
    }
}

} // verus!
