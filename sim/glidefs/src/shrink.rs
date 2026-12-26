//! The smallest plan that breaks the same promise the same way.
//!
//! Delta debugging over the steps (ddmin: Zeller and Hildebrandt, "Simplifying and Isolating Failure-Inducing Input", 2002), then whole lanes,
//! volumes and nodes, then smaller values, until a pass changes nothing. A schedule depends on the plan, so a removed step changes everything after
//! it: a candidate is tried with the seed that last failed and then with others, and the seed is part of the result.
//!
//! The answer does not depend on how many run at once: of the trials of a round, the first that fails in their fixed order wins, and every trial
//! before it has run.
use crate::check::Violation;
use crate::plan::{BLOCK_PAGES, Act, Control, Fault, Fill, Io, LinkFault, NodeId, Plan, Step, When};
use std::collections::BTreeSet;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

pub struct Options<'a> {
    pub jobs: usize,
    /// How many seeds besides the failing one a candidate is tried with.
    pub other_seeds: usize,
    /// Time is up: keep what there is.
    pub stop: &'a (dyn Fn() -> bool + Sync),
}

pub struct Shrunk {
    pub plan: Plan,
    pub violation: Violation,
    pub tried: usize,
    pub stopped: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Refused {
    DoesNotFail,
    /// The smallest plan found failed once and not when tried again.
    NotRepeatable,
}

/// `test` runs a plan and says what it broke.
pub fn shrink(plan: &Plan, options: &Options, test: impl Fn(&Plan) -> Option<Violation> + Sync) -> Result<Shrunk, Refused> {
    let violation = test(plan).ok_or(Refused::DoesNotFail)?;
    let mut rng = simos::Rng::new(plan.seed);
    let others = std::iter::from_fn(|| Some(rng.next())).take(options.other_seeds).collect();
    let mut s = Shrinker { best: plan.clone(), violation, others, options, test, tried: AtomicUsize::new(1) };
    while s.ddmin() | s.parts() | s.values() {}
    let again = (s.test)(&s.best).filter(|v| v.key() == s.violation.key()).ok_or(Refused::NotRepeatable)?;
    Ok(Shrunk { plan: s.best, violation: again, tried: s.tried.into_inner() + 1, stopped: (options.stop)() })
}

struct Shrinker<'a, T> {
    best: Plan,
    violation: Violation,
    others: Vec<u64>,
    options: &'a Options<'a>,
    test: T,
    tried: AtomicUsize,
}

impl<T: Fn(&Plan) -> Option<Violation> + Sync> Shrinker<'_, T> {
    /// Make the first of `candidates` that still fails the best so far, and say which it was.
    fn take(&mut self, candidates: &[Plan]) -> Option<usize> {
        let seeds: Vec<u64> = std::iter::once(self.best.seed).chain(self.others.iter().copied().filter(|s| *s != self.best.seed)).collect();
        // Every candidate under one seed before any under the next: most reductions that work, work under the seed at hand.
        let trials = candidates.len() * seeds.len();
        let next = AtomicUsize::new(0);
        let found: Mutex<Option<(usize, Plan, Violation)>> = Mutex::new(None);
        std::thread::scope(|scope| {
            for _ in 0..self.options.jobs.clamp(1, trials.max(1)) {
                scope.spawn(|| {
                    loop {
                        let i = next.fetch_add(1, Ordering::Relaxed);
                        let beaten = found.lock().expect("no panic").as_ref().is_some_and(|f| f.0 < i);
                        if i >= trials || beaten || (self.options.stop)() {
                            return;
                        }
                        let plan = Plan { seed: seeds[i / candidates.len()], ..candidates[i % candidates.len()].clone() };
                        self.tried.fetch_add(1, Ordering::Relaxed);
                        if let Some(v) = (self.test)(&plan).filter(|v| v.key() == self.violation.key()) {
                            let mut found = found.lock().expect("no panic");
                            if found.as_ref().is_none_or(|f| i < f.0) {
                                *found = Some((i, plan, v));
                            }
                        }
                    }
                });
            }
        });
        let (i, plan, violation) = found.into_inner().expect("no panic")?;
        (self.best, self.violation) = (plan, violation);
        Some(i % candidates.len())
    }

    fn with(&self, steps: Vec<Step>) -> Plan {
        Plan { steps, ..self.best.clone() }
    }

    fn ddmin(&mut self) -> bool {
        if self.best.steps.is_empty() {
            return false;
        }
        let mut changed = self.take(&[self.with(Vec::new())]).is_some();
        let mut n = 2;
        while self.best.steps.len() >= 2 {
            let len = self.best.steps.len();
            n = n.min(len);
            let cut = |i: usize| i * len / n;
            let steps = &self.best.steps;
            let chunks = (0..n).map(|i| self.with(steps[cut(i)..cut(i + 1)].to_vec()));
            // With two chunks a complement is the other chunk.
            let complements = (0..n).filter(|_| n > 2).map(|i| self.with([&steps[..cut(i)], &steps[cut(i + 1)..]].concat()));
            let candidates: Vec<Plan> = chunks.chain(complements).collect();
            match self.take(&candidates) {
                Some(i) => {
                    changed = true;
                    n = if i < n { 2 } else { (n - 1).max(2) };
                }
                None if n < len => n *= 2,
                None => break,
            }
        }
        changed
    }

    /// Whole lanes, whole volumes, whole nodes.
    fn parts(&mut self) -> bool {
        let mut changed = false;
        loop {
            let steps = &self.best.steps;
            let without = |gone: &dyn Fn(&Act) -> bool| self.with(steps.iter().filter(|s| !gone(&s.act)).cloned().collect());
            let lanes: BTreeSet<_> = steps.iter().map(|s| s.act.lane()).collect();
            let volumes: BTreeSet<_> = steps.iter().filter_map(|s| volume(&s.act)).collect();
            let mut candidates: Vec<Plan> = lanes.into_iter().map(|l| without(&|a| a.lane() == l)).collect();
            candidates.extend(volumes.into_iter().map(|v| without(&|a| volume(a) == Some(v))));
            candidates.extend((0..self.best.nodes).filter(|_| self.best.nodes > 1).map(|n| without_node(&self.best, n)));
            if self.take(&candidates).is_none() {
                return changed;
            }
            changed = true;
        }
    }

    /// One value of one step made smaller at a time; every gap at once first.
    fn values(&mut self) -> bool {
        let mut changed = false;
        loop {
            let steps = &self.best.steps;
            let mut candidates = Vec::new();
            if steps.iter().filter(|s| s.gap_ms > 0).count() > 1 {
                candidates.push(self.with(steps.iter().map(|s| Step { gap_ms: 0, ..s.clone() }).collect()));
            }
            for (i, step) in steps.iter().enumerate() {
                // A step kept only for the time it takes its lane: drop it and give that time to the lane's next step.
                let next = steps[i + 1..].iter().position(|s| s.act.lane() == step.act.lane()).filter(|_| step.gap_ms > 0);
                if let Some(next) = next {
                    let mut steps = steps.clone();
                    steps[i + 1 + next].gap_ms += step.gap_ms;
                    steps.remove(i);
                    candidates.push(self.with(steps));
                }
                let gaps = down(step.gap_ms).map(|gap_ms| Step { gap_ms, ..step.clone() });
                let acts = smaller(&step.act).into_iter().map(|act| Step { act, ..step.clone() });
                let sooner = match step.when {
                    None => vec![],
                    Some(When::Asked { step: s, by, nth }) => {
                        std::iter::once(None).chain(down(nth).map(|nth| Some(When::Asked { step: s, by, nth }))).collect()
                    }
                    Some(When::Synced { step: s, by, nth }) => {
                        std::iter::once(None).chain(down(nth).map(|nth| Some(When::Synced { step: s, by, nth }))).collect()
                    }
                    Some(_) => vec![None],
                };
                let whens = sooner.into_iter().map(|when| Step { when, ..step.clone() });
                for new in gaps.chain(acts).chain(whens) {
                    let mut steps = steps.clone();
                    steps[i] = new;
                    candidates.push(self.with(steps));
                }
            }
            if self.take(&candidates).is_none() {
                return changed;
            }
            changed = true;
        }
    }
}

fn volume(act: &Act) -> Option<u8> {
    match act {
        Act::Guest(v, _) | Act::Control(v, _) | Act::Stale(v, _) => Some(*v),
        Act::Gc { .. } | Act::Bless { .. } | Act::AbandonBless { .. } | Act::Chaos(_) => None,
    }
}

fn node_of(act: &mut Act) -> Option<&mut NodeId> {
    match act {
        Act::Control(_, Control::Create { on } | Control::Fork { on, .. } | Control::Attach { on } | Control::Takeover { to: on, .. }) => Some(on),
        Act::Chaos(
            Fault::Kill { node, .. }
            | Fault::PowerLoss { node, .. }
            | Fault::LoseDisk { node, .. }
            | Fault::Stall { node, .. }
            | Fault::Handoff { node }
            | Fault::KillSuccessor { node }
            | Fault::DiskFull { node, .. }
            | Fault::FailSyncs { node, .. }
            | Fault::FailReads { node, .. }
            | Fault::FlipBits { node, .. }
            | Fault::Stop { node }
            | Fault::ClockSkew { node, .. }
            | Fault::Link { node, .. },
        ) => Some(node),
        _ => None,
    }
}

/// `plan` on one node fewer: steps naming `gone` are dropped and higher numbers move down, the collector's (`node == nodes`) with them.
fn without_node(plan: &Plan, gone: NodeId) -> Plan {
    let steps = plan.steps.iter().filter_map(|s| {
        let mut s = s.clone();
        if let Some(n) = node_of(&mut s.act) {
            if *n == gone {
                return None;
            }
            *n -= u8::from(*n > gone);
        }
        s.when = match s.when {
            Some(When::Asked { by, .. } | When::Synced { by, .. }) if by == gone => None,
            Some(When::Asked { step, by, nth }) => Some(When::Asked { step, by: by - u8::from(by > gone), nth }),
            Some(When::Synced { step, by, nth }) => Some(When::Synced { step, by: by - u8::from(by > gone), nth }),
            other => other,
        };
        Some(s)
    });
    Plan { nodes: plan.nodes - 1, steps: steps.collect(), ..*plan }
}

/// Zero, then half.
fn down(v: u32) -> impl Iterator<Item = u32> {
    [(v > 0).then_some(0), (v > 1).then_some(v / 2)].into_iter().flatten()
}

fn one(v: u32) -> Option<u32> {
    (v > 1).then_some(1)
}

/// `act` with one of its values made smaller.
fn smaller(act: &Act) -> Vec<Act> {
    match *act {
        Act::Guest(v, io) => {
            let ios = match io {
                Io::Write { page, pages, fua, fill } => {
                    let fewer = one(pages).map(|pages| Io::Write { page, pages, fua, fill });
                    let plain = (fill != Fill::Own).then_some(Io::Write { page, pages, fua, fill: Fill::Own });
                    [fewer, fua.then_some(Io::Write { page, pages, fua: false, fill }), plain].into_iter().flatten().collect()
                }
                Io::Zero { page, pages, trim, fua, cut } => {
                    let fewer = [one(pages), (pages > 2 * BLOCK_PAGES).then_some(2 * BLOCK_PAGES)].into_iter().flatten();
                    let plain = (cut != [0, 0]).then_some(Io::Zero { page, pages, trim, fua, cut: [0, 0] });
                    fewer.map(|pages| Io::Zero { page, pages, trim, fua, cut }).chain(plain).collect()
                }
                Io::Read { page, pages } => one(pages).map(|pages| Io::Read { page, pages }).into_iter().collect(),
                Io::Flush => Vec::new(),
            };
            ios.into_iter().map(|io| Act::Guest(v, io)).collect()
        }
        Act::Control(v, Control::Resize { grow_pages }) => one(grow_pages).map(|grow_pages| Act::Control(v, Control::Resize { grow_pages })).into_iter().collect(),
        Act::Control(..) | Act::Stale(..) => Vec::new(),
        Act::Gc { grace_ms } => down(grace_ms).map(|grace_ms| Act::Gc { grace_ms }).collect(),
        // A bless that runs to its end is the simpler one.
        Act::Bless { base, image, kill_ms: Some(_) } => vec![Act::Bless { base, image, kill_ms: None }],
        Act::Bless { .. } | Act::AbandonBless { .. } => Vec::new(),
        Act::Chaos(fault) => {
            let faults: Vec<Fault> = match fault {
                Fault::Kill { node, down_ms } => down(down_ms).map(|down_ms| Fault::Kill { node, down_ms }).collect(),
                Fault::PowerLoss { node, down_ms } => down(down_ms).map(|down_ms| Fault::PowerLoss { node, down_ms }).collect(),
                Fault::LoseDisk { node, down_ms, keeps_holder } => down(down_ms).map(|down_ms| Fault::LoseDisk { node, down_ms, keeps_holder }).collect(),
                Fault::Stall { node, for_ms } => down(for_ms).map(|for_ms| Fault::Stall { node, for_ms }).collect(),
                Fault::Handoff { .. } | Fault::KillSuccessor { .. } | Fault::Stop { .. } => Vec::new(),
                Fault::DiskFull { node, for_ms } => down(for_ms).map(|for_ms| Fault::DiskFull { node, for_ms }).collect(),
                Fault::FailSyncs { node, n } => (n > 1).then_some(Fault::FailSyncs { node, n: 1 }).into_iter().collect(),
                Fault::FailReads { node, n } => (n > 1).then_some(Fault::FailReads { node, n: 1 }).into_iter().collect(),
                Fault::FlipBits { node, n } => (n > 1).then_some(Fault::FlipBits { node, n: 1 }).into_iter().collect(),
                Fault::ClockSkew { node, ms } => {
                    let toward_zero = down(ms.unsigned_abs()).map(|m| m.cast_signed() * ms.signum());
                    toward_zero.map(|ms| Fault::ClockSkew { node, ms }).collect()
                }
                Fault::Link { node, store, what, for_ms } => {
                    let slower = match what {
                        LinkFault::Slow { ms } => down(ms).map(|ms| LinkFault::Slow { ms }).collect(),
                        // A wider link is the simpler one.
                        LinkFault::Narrow { kib_s } => (kib_s < 8192).then_some(LinkFault::Narrow { kib_s: kib_s * 2 }).into_iter().collect(),
                        LinkFault::Down | LinkFault::Errors { .. } | LinkFault::LostReplies { .. } | LinkFault::Damaged { .. } => Vec::new(),
                    };
                    let shorter = down(for_ms).map(|for_ms| Fault::Link { node, store, what, for_ms });
                    shorter.chain(slower.into_iter().map(|what| Fault::Link { node, store, what, for_ms })).collect()
                }
            };
            faults.into_iter().map(Act::Chaos).collect()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::Setup;

    fn never() -> bool {
        false
    }

    const OPTIONS: Options = Options { jobs: 8, other_seeds: 20, stop: &never };

    /// 50 writes of 8 pages with FUA, on three nodes and two volumes, with a kill among them.
    fn long() -> Plan {
        let steps = (0..50).map(|id| {
            let act = match id {
                25 => Act::Chaos(Fault::Kill { node: 2, down_ms: 900 }),
                _ => Act::Guest((id % 2) as u8, Io::Write { page: id, pages: 8, fua: true, fill: Fill::Own }),
            };
            Step { id, gap_ms: 7, act, when: None }
        });
        Plan { seed: 1, nodes: 3, setup: Setup::default(), steps: steps.collect() }
    }

    fn broken(yes: bool) -> Option<Violation> {
        yes.then(|| Violation { rule: "r".into(), kind: "k".into(), text: String::new() })
    }

    fn ids(p: &Plan) -> Vec<u32> {
        p.steps.iter().map(|s| s.id).collect()
    }

    /// Steps 3, 17 and 40, in that order.
    fn in_order(p: &Plan) -> Option<Violation> {
        let mut want = [3, 17, 40].into_iter().peekable();
        for id in ids(p) {
            want.next_if_eq(&id);
        }
        broken(want.peek().is_none())
    }

    #[test]
    fn keeps_exactly_the_steps_that_are_needed_and_makes_them_small() {
        let got = shrink(&long(), &OPTIONS, in_order).ok().expect("it fails");
        assert_eq!(ids(&got.plan), [3, 17, 40]);
        assert!(got.plan.steps.iter().all(|s| s.gap_ms == 0 && matches!(s.act, Act::Guest(_, Io::Write { pages: 1, fua: false, .. }))), "{:?}", got.plan);
        assert_eq!(got.plan.nodes, 1);
        assert!(!got.stopped);
        assert!(in_order(&got.plan).is_some());
    }

    #[test]
    fn two_of_a_kind_is_two_steps() {
        let fua = |p: &Plan| broken(p.steps.iter().filter(|s| matches!(s.act, Act::Guest(_, Io::Write { fua: true, .. }))).count() >= 2);
        let got = shrink(&long(), &OPTIONS, fua).ok().expect("it fails");
        assert_eq!(got.plan.steps.len(), 2);
        assert!(got.plan.steps.iter().all(|s| matches!(s.act, Act::Guest(_, Io::Write { pages: 1, fua: true, .. }))));
    }

    #[test]
    fn a_node_that_is_needed_stays_and_is_renumbered() {
        let kill = |p: &Plan| broken(p.steps.iter().any(|s| matches!(s.act, Act::Chaos(Fault::Kill { node, .. }) if node < p.nodes)));
        let got = shrink(&long(), &OPTIONS, kill).ok().expect("it fails");
        assert_eq!(got.plan.nodes, 1);
        assert_eq!(got.plan.steps, [Step { id: 25, gap_ms: 0, act: Act::Chaos(Fault::Kill { node: 0, down_ms: 0 }), when: None }]);
    }

    /// Fails only under some seeds, and which depends on the plan, as a schedule does.
    fn under_some_seeds(p: &Plan) -> Option<Violation> {
        in_order(p).filter(|_| p.seed == 1 && p.steps.len() == 50 || simos::Rng::new(p.seed ^ p.steps.len() as u64).below(4) == 0)
    }

    #[test]
    fn tries_other_seeds_and_the_answer_does_not_depend_on_jobs() {
        let with = |jobs| shrink(&long(), &Options { jobs, ..OPTIONS }, under_some_seeds).ok().expect("it fails");
        let got = with(1);
        assert_eq!(ids(&got.plan), [3, 17, 40]);
        assert!(under_some_seeds(&got.plan).is_some());
        assert_ne!(got.plan.seed, 1);
        assert_eq!(with(13).plan, got.plan);
        let alone = shrink(&long(), &Options { other_seeds: 0, ..OPTIONS }, under_some_seeds).ok().expect("it fails");
        assert!(alone.plan.steps.len() > 3, "without other seeds it cannot get there");
    }

    #[test]
    fn keeps_to_the_same_violation() {
        let two = |p: &Plan| in_order(p).or_else(|| broken(true).map(|v| Violation { kind: "other".into(), ..v }));
        let got = shrink(&long(), &OPTIONS, two).ok().expect("it fails");
        assert_eq!(ids(&got.plan), [3, 17, 40]);
    }

    #[test]
    fn out_of_time_returns_a_plan_that_still_fails() {
        let asked = AtomicUsize::new(0);
        let stop = || asked.fetch_add(1, Ordering::Relaxed) >= 6;
        let got = shrink(&long(), &Options { jobs: 1, other_seeds: 0, stop: &stop }, in_order).ok().expect("it fails");
        assert!(got.stopped);
        assert!(got.plan.steps.len() > 3);
        assert!(in_order(&got.plan).is_some());
    }

    #[test]
    fn refuses_a_plan_that_does_not_fail_or_not_twice() {
        assert_eq!(shrink(&long(), &OPTIONS, |_| None).err(), Some(Refused::DoesNotFail));
        let calls = AtomicUsize::new(0);
        let once = |_: &Plan| broken(calls.fetch_add(1, Ordering::Relaxed) == 0);
        assert_eq!(shrink(&long(), &OPTIONS, once).err(), Some(Refused::NotRepeatable));
    }
}
