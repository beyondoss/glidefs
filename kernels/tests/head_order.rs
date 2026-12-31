//! Complete finite search over one head, two mode generations plus legacy, three birth tokens,
//! and one arbitrarily delayed store call. All other calls may run while the first is in flight.
//! A crash forgets the response, leaving the call in flight. A retry is another send from the
//! durable state. The store checks the original precondition at delivery, never at send alone.
use glidefs_kernels::head_order::{after_delete, set_mode, successor};
use std::collections::{HashSet, VecDeque};

#[derive(Clone, Copy, Debug, Default, Hash, PartialEq, Eq)]
struct Key {
    floor: Option<u128>,
    live: Option<u128>,
    claimed: bool,
    mode: (Option<u64>, bool),
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
enum Op {
    Birth(u128),
    Retire(u128),
    Claim(u128),
    Unwind,
    Mode(Option<u64>, bool),
    Resize,
}
use Op::*;

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
enum Condition {
    Missing,
    Marker(u128),
    Exact,
    Invalidated,
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
struct Put {
    op: Op,
    condition: Condition,
    value: Key,
}

impl Key {
    fn send(self, op: Op) -> Option<Put> {
        let condition = match (self.live, self.floor) {
            (None, None) => Condition::Missing,
            (None, Some(f)) => Condition::Marker(f),
            _ => Condition::Exact,
        };
        let value = match op {
            Birth(t) if self.live.is_none() => {
                let floor = match self.floor {
                    None => None,
                    Some(f) => Some(successor(f, t)?.through()),
                };
                Key {
                    live: Some(t),
                    floor,
                    ..Key::default()
                }
            }
            Claim(t) if !self.claimed && self.live.is_some_and(|l| t >= l) => Key {
                floor: after_delete(self.floor, Some(t)),
                claimed: true,
                ..self
            },
            Retire(t) if self.live.is_none_or(|l| t >= l) => Key {
                floor: after_delete(self.floor, Some(t)),
                ..Key::default()
            },
            // Also a different process finishing an existing claim after a crash.
            Unwind if self.live.is_some() => Key {
                floor: after_delete(self.floor, None),
                ..Key::default()
            },
            Mode(g, m) if self.live.is_some() && !self.claimed && set_mode(self.mode.0, g, self.mode.1 == m) => Key { mode: (g, m), ..self },
            Resize if self.live.is_some() && !self.claimed => self,
            _ => return None,
        };
        Some(Put { op, condition, value })
    }

    fn accepts(self, put: Put) -> bool {
        match put.condition {
            Condition::Missing => self.live.is_none() && self.floor.is_none(),
            Condition::Marker(f) => self.live.is_none() && self.floor == Some(f),
            Condition::Exact => true,
            Condition::Invalidated => false,
        }
    }

    // Independent observer. No production decision is reused in the assertion.
    fn safe(self, put: Put) -> bool {
        let next = put.value;
        if next.floor < self.floor {
            return false;
        }
        match put.op {
            Birth(t) => self.live.is_none() && self.floor.is_none_or(|f| t > f),
            Claim(t) => !self.claimed && self.live.is_some_and(|l| t >= l) && next.floor >= Some(t),
            Retire(t) => self.live.is_none_or(|l| t >= l) && next.floor >= Some(t),
            Unwind => self.live.is_some(),
            Mode(g, m) => {
                !self.claimed && self.live == next.live && self.live.is_some() && (self.mode.0.is_none() || g > self.mode.0 || (g, m) == self.mode)
            }
            Resize => self == next,
        }
    }
}

#[test]
fn all_orders_of_retire_create_unwind_and_mode_with_a_delayed_call() {
    let start = (Key::default(), None::<Put>);
    let mut todo = VecDeque::from([start]);
    let mut seen = HashSet::from([start]);
    let mut deliveries = 0;
    let mut refused = 0;
    while let Some((key, pending)) = todo.pop_front() {
        let mut visit = |k, p| {
            if seen.insert((k, p)) {
                todo.push_back((k, p));
            }
        };
        if let Some(put) = pending {
            visit(key, None); // lost request
            if key.accepts(put) {
                assert!(key.safe(put), "late {put:?} on {key:?}");
                deliveries += 1;
                visit(put.value, None);
            } else {
                refused += 1;
            }
        }
        for op in [
            Birth(0),
            Birth(1),
            Birth(2),
            Retire(0),
            Retire(1),
            Retire(2),
            Claim(0),
            Claim(1),
            Claim(2),
            Unwind,
            Resize,
            Mode(None, false),
            Mode(None, true),
            Mode(Some(0), false),
            Mode(Some(0), true),
            Mode(Some(1), false),
            Mode(Some(1), true),
        ] {
            let Some(put) = key.send(op) else { continue };
            assert!(key.safe(put), "resent {put:?} on {key:?}");
            if pending.is_none() {
                visit(key, Some(put));
            }
            if put.value != key || op == Resize {
                // A live head version is unique. Marker ETags may recur when an unwind restores the same bytes.
                let pending = pending.map(|mut p| {
                    if p.condition == Condition::Exact {
                        p.condition = Condition::Invalidated;
                    }
                    p
                });
                visit(put.value, pending);
            }
        }
    }
    eprintln!("{} states, {deliveries} late deliveries, {refused} late refusals", seen.len());
    assert!(deliveries > 0 && refused > 0);
}
