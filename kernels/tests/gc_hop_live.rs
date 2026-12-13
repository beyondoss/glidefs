//! Liveness of the collector's re-LIST (Theorem H): a pass under forks is verified, never refused, as long as the forks that land during a
//! round are at most half of what that round reads; when they are not, it gives up (nothing is deleted) and the model says so.
//! The model drives the production kernels (`needs_reread`, `relist_next`): a mutant that changes them turns a property red.
use glidefs_kernels::gc_hop::{MAX_RELIST_ROUNDS, RelistStep, needs_reread, relist_next};
use stateright::{Checker, Model, Property};
use std::collections::BTreeMap;

const KEYS: u8 = 6;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct S {
    /// key -> version in the store (a fork lands a key; an overwrite gives it a new version).
    store: BTreeMap<u8, u32>,
    /// key -> version the pass read.
    read: BTreeMap<u8, u32>,
    /// keys the last re-LIST asked the pass to read, not yet read.
    todo: Vec<u8>,
    round: u32,
    /// arrivals since the last re-LIST, and the reads of the round before.
    arrived: u32,
    reads_prev: u32,
    reads_now: u32,
    phase: Phase,
    /// the pass was verified while the store held a manifest it had not read at its version.
    verified_unread: bool,
    next_ver: u32,
    forks_left: u8,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Phase {
    /// The first scan read what its LIST showed; the re-LIST has not run.
    Scanned,
    /// Reading what a re-LIST asked for.
    Rereading,
    Done,
    GaveUp,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum A {
    Fork(u8),
    Overwrite(u8),
    Relist,
    Read(u8),
}

struct M {
    forks: u8,
    /// forks per round are at most half of the previous round's reads (the rate the liveness claim holds under).
    bounded: bool,
}

impl M {
    fn unread(s: &S) -> Vec<u8> {
        s.store
            .iter()
            .filter(|(k, v)| needs_reread(s.read.contains_key(*k), s.read.get(*k) == Some(*v)))
            .map(|(k, _)| *k)
            .collect()
    }
}

impl Model for M {
    type State = S;
    type Action = A;

    fn init_states(&self) -> Vec<S> {
        let store: BTreeMap<u8, u32> = (0..3u8).map(|k| (k, 1)).collect();
        vec![S {
            read: store.clone(),
            store,
            todo: vec![],
            round: 0,
            arrived: 0,
            reads_prev: 4,
            reads_now: 0,
            phase: Phase::Scanned,
            verified_unread: false,
            next_ver: 2,
            forks_left: self.forks,
        }]
    }

    fn actions(&self, s: &S, out: &mut Vec<A>) {
        let open = matches!(s.phase, Phase::Scanned | Phase::Rereading);
        // A fork lands a new key, an overwrite gives a key a new version; both only while the pass runs (afterwards nothing is claimed).
        if open && s.forks_left > 0 && (!self.bounded || (s.arrived + 1) * 2 <= s.reads_prev) {
            for k in 0..KEYS {
                if s.store.contains_key(&k) {
                    out.push(A::Overwrite(k));
                } else {
                    out.push(A::Fork(k));
                }
            }
        }
        match s.phase {
            Phase::Scanned => out.push(A::Relist),
            Phase::Rereading => {
                for k in &s.todo {
                    out.push(A::Read(*k));
                }
                if s.todo.is_empty() {
                    out.push(A::Relist);
                }
            }
            _ => {}
        }
    }

    fn next_state(&self, s: &S, a: A) -> Option<S> {
        let mut n = s.clone();
        match a {
            A::Fork(k) | A::Overwrite(k) => {
                n.store.insert(k, n.next_ver);
                n.next_ver += 1;
                n.forks_left -= 1;
                n.arrived += 1;
            }
            A::Read(k) => {
                if let Some(v) = n.store.get(&k) {
                    n.read.insert(k, *v);
                }
                n.todo.retain(|x| *x != k);
                n.reads_now += 1;
            }
            A::Relist => {
                let unread = M::unread(s);
                match relist_next(unread.is_empty(), s.round) {
                    RelistStep::Done => {
                        n.verified_unread = !unread.is_empty();
                        n.phase = Phase::Done;
                    }
                    RelistStep::Reread => {
                        n.todo = unread;
                        n.round += 1;
                        n.reads_prev = n.reads_now.max(1);
                        n.reads_now = 0;
                        n.arrived = 0;
                        n.phase = Phase::Rereading;
                    }
                    RelistStep::GiveUp => n.phase = Phase::GaveUp,
                }
            }
        }
        Some(n)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            // Safety on the kernels: a verified pass never left a manifest unread (red under `mut_hop_no_relist`, `mut_hop_relist_keys_only`).
            Property::always("a verified pass left nothing unread", |_, s: &S| {
                !s.verified_unread
            }),
            // Liveness: under the rate bound the pass is verified, never given up on.
            Property::eventually("the pass is verified", |m: &M, s: &S| {
                !m.bounded || s.phase == Phase::Done
            }),
            Property::always(
                "the pass does not give up under the rate bound",
                |m: &M, s: &S| !m.bounded || s.phase != Phase::GaveUp,
            ),
        ]
    }
}

#[test]
fn a_pass_under_bounded_forks_is_verified() {
    M {
        bounded: true,
        forks: 6,
    }
    .checker()
    .spawn_dfs()
    .join()
    .assert_properties();
}

/// Without the rate bound the liveness claim does not hold (the rounds can run out and the pass gives up, deleting nothing: see
/// `a_pass_that_runs_out_of_rounds_gives_up`), but safety does: no verified pass left a manifest unread.
#[test]
fn an_unbounded_pass_is_still_never_verified_with_a_manifest_unread() {
    let c = M {
        bounded: false,
        forks: 4,
    }
    .checker()
    .spawn_dfs()
    .join();
    c.assert_no_discovery("a verified pass left nothing unread");
}

#[test]
fn a_pass_that_runs_out_of_rounds_gives_up() {
    assert_eq!(
        relist_next(false, MAX_RELIST_ROUNDS - 1),
        RelistStep::Reread
    );
    assert_eq!(relist_next(false, MAX_RELIST_ROUNDS), RelistStep::GiveUp);
    assert_eq!(relist_next(true, MAX_RELIST_ROUNDS), RelistStep::Done);
}

#[test]
fn an_overwritten_manifest_is_read_again_and_a_read_one_is_not() {
    assert!(needs_reread(false, false), "never read");
    assert!(needs_reread(true, false), "read, then overwritten");
    assert!(!needs_reread(true, true), "read at its version");
}
