//! A plan made from a plan: what `explore` does with a story that reached something new. Pure: the same plans and rng give the same plan.
//!
//! Every variation is a plan by the plan's own rule, a step without a target is skipped, and keeps what the generator promises the world: nodes
//! and volumes in range, step ids distinct, and a write of equal bytes repeats an earlier write of the same pages. A step is only moved, copied
//! or altered, never built from parts, so whatever a step carries goes with it.
use crate::plan::{Act, Control, Fault, Fill, Io, NodeId, Plan, Source, Stale, Step, StepId, Vol};
use simos::Rng;
use std::collections::{BTreeMap, BTreeSet};

/// The generator's volumes.
const VOLS: usize = 4;
/// The generator's longest story: a longer one only costs more.
const STEPS: usize = 150;
/// The longest wait drawn: past a `Creating` head's reaping (`gen.rs`).
const GAP_MS: usize = 1_300_000;

/// `plan` changed in one to three places. `donor` is where foreign steps come from.
pub fn vary(plan: &Plan, donor: &Plan, rng: &mut Rng) -> Plan {
    let mut out = plan.clone();
    for _ in 0..1 + rng.below(3) {
        OPERATORS[rng.below(OPERATORS.len())](&mut out, donor, rng);
    }
    tidy(&mut out);
    out
}

type Operator = fn(&mut Plan, &Plan, &mut Rng);

const OPERATORS: [Operator; 10] = [drop_steps, repeat_steps, swap_steps, splice_stretch, splice_lane, move_fault, change_gap, change_node, change_vol, reschedule];

/// A run of up to `most` steps of a list that long, which is not empty.
fn stretch(len: usize, most: usize, rng: &mut Rng) -> std::ops::Range<usize> {
    let from = rng.below(len);
    from..len.min(from + 1 + rng.below(most))
}

fn next_id(plan: &Plan) -> StepId {
    plan.steps.iter().map(|s| s.id).max().map_or(1, |id| id + 1)
}

fn drop_steps(plan: &mut Plan, _: &Plan, rng: &mut Rng) {
    if plan.steps.len() > 1 {
        // Sometimes most of a story, so that what mattered in it is left alone with what comes next.
        let most = if rng.below(4) == 0 { plan.steps.len() / 2 } else { 4 };
        let gone = stretch(plan.steps.len(), most, rng);
        if gone.len() < plan.steps.len() {
            plan.steps.drain(gone);
        }
    }
}

fn repeat_steps(plan: &mut Plan, _: &Plan, rng: &mut Rng) {
    if plan.steps.is_empty() {
        return;
    }
    let from = stretch(plan.steps.len(), 8, rng);
    let at = from.end + rng.below(plan.steps.len() - from.end + 1);
    let mut id = next_id(plan);
    let copies: Vec<Step> = plan.steps[from]
        .iter()
        .map(|s| {
            let copy = Step { id, ..s.clone() };
            id += 1;
            copy
        })
        .collect();
    plan.steps.splice(at..at, copies);
}

fn swap_steps(plan: &mut Plan, _: &Plan, rng: &mut Rng) {
    if plan.steps.len() > 1 {
        let a = rng.below(plan.steps.len());
        // Mostly neighbours: an order across the whole story is usually no story.
        let b = if rng.below(4) == 0 { rng.below(plan.steps.len()) } else { (a + 1 + rng.below(3)).min(plan.steps.len() - 1) };
        plan.steps.swap(a, b);
    }
}

/// The donor's `steps` as this plan's: new ids, its nodes, and a repeat among them still repeating.
fn adopted(plan: &Plan, donor: &Plan, steps: Vec<&Step>) -> Vec<Step> {
    let first = next_id(plan);
    let ids: BTreeMap<StepId, StepId> = steps.iter().map(|s| s.id).zip(first..).collect();
    steps
        .into_iter()
        .map(|s| {
            let mut s = s.clone();
            s.id = ids[&s.id];
            if let Act::Guest(_, Io::Write { fill: Fill::Like(of), .. }) | Act::Stale(_, Stale::Io(Io::Write { fill: Fill::Like(of), .. })) = &mut s.act {
                // One left behind is no step of this plan, and `tidy` makes such a write its own.
                *of = ids.get(of).copied().unwrap_or(0);
            }
            if let Some(node) = node_of(&mut s.act) {
                *node = if *node == donor.nodes { plan.nodes } else { *node % plan.nodes };
            }
            s
        })
        .collect()
}

fn splice_stretch(plan: &mut Plan, donor: &Plan, rng: &mut Rng) {
    if donor.steps.is_empty() {
        return;
    }
    let steps = donor.steps[stretch(donor.steps.len(), 24, rng)].iter().collect();
    let steps = adopted(plan, donor, steps);
    let at = rng.below(plan.steps.len() + 1);
    plan.steps.splice(at..at, steps);
}

/// One lane of the donor's in place of this plan's: all its guest did, all its faults, all its collector runs.
fn splice_lane(plan: &mut Plan, donor: &Plan, rng: &mut Rng) {
    if donor.steps.is_empty() {
        return;
    }
    let lane = donor.steps[rng.below(donor.steps.len())].act.lane();
    let steps = donor.steps.iter().filter(|s| s.act.lane() == lane).collect();
    let steps = adopted(plan, donor, steps);
    plan.steps.retain(|s| s.act.lane() != lane);
    // Spread over the story in their order, so that a later write's repeat of an earlier one stays behind it.
    let mut at: Vec<usize> = steps.iter().map(|_| rng.below(plan.steps.len() + 1)).collect();
    at.sort_unstable();
    for (n, (at, step)) in at.into_iter().zip(steps).enumerate() {
        plan.steps.insert(at + n, step);
    }
}

/// A fault or a collector run somewhere else in its lane's order, or at another time.
fn move_fault(plan: &mut Plan, donor: &Plan, rng: &mut Rng) {
    let faults: Vec<usize> = (0..plan.steps.len()).filter(|&i| matches!(plan.steps[i].act, Act::Chaos(_) | Act::Gc { .. })).collect();
    if faults.is_empty() {
        return splice_lane(plan, donor, rng);
    }
    let from = faults[rng.below(faults.len())];
    let mut step = plan.steps.remove(from);
    step.gap_ms = gap(step.gap_ms, rng);
    let at = rng.below(plan.steps.len() + 1);
    plan.steps.insert(at, step);
}

/// Around what it was, or anything at all.
fn gap(was: u32, rng: &mut Rng) -> u32 {
    match rng.below(6) {
        0 => 0,
        1 => was / 2,
        2 => was.saturating_mul(2).saturating_add(1).min(GAP_MS as u32),
        3 => was.saturating_add(1 + rng.below(50) as u32).min(GAP_MS as u32),
        4 => rng.below(5000) as u32,
        _ if rng.below(8) == 0 => rng.below(GAP_MS) as u32,
        _ => 20_000 + rng.below(90_000) as u32,
    }
}

fn change_gap(plan: &mut Plan, _: &Plan, rng: &mut Rng) {
    if !plan.steps.is_empty() {
        let i = rng.below(plan.steps.len());
        plan.steps[i].gap_ms = gap(plan.steps[i].gap_ms, rng);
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
            | Fault::Stop { node }
            | Fault::DiskFull { node, .. }
            | Fault::FailSyncs { node, .. }
            | Fault::FailReads { node, .. }
            | Fault::FlipBits { node, .. }
            | Fault::ClockSkew { node, .. }
            | Fault::Link { node, .. },
        ) => Some(node),
        Act::Control(..) | Act::Guest(..) | Act::Stale(..) | Act::Gc { .. } => None,
    }
}

fn change_node(plan: &mut Plan, _: &Plan, rng: &mut Rng) {
    let with: Vec<usize> = (0..plan.steps.len()).filter(|&i| node_of(&mut plan.steps[i].act.clone()).is_some()).collect();
    if with.is_empty() || plan.nodes < 2 {
        return;
    }
    let act = &mut plan.steps[with[rng.below(with.len())]].act;
    // The collector is the one past the nodes, and only its link and its death are about it.
    let past = usize::from(matches!(act, Act::Chaos(Fault::Kill { .. } | Fault::Link { .. })));
    let to = rng.below(usize::from(plan.nodes) + past) as NodeId;
    if let Some(node) = node_of(act) {
        *node = to;
    }
}

fn vol_of(act: &mut Act) -> Option<&mut Vol> {
    match act {
        Act::Guest(v, _) | Act::Control(v, _) | Act::Stale(v, _) => Some(v),
        Act::Gc { .. } | Act::Chaos(_) => None,
    }
}

fn change_vol(plan: &mut Plan, _: &Plan, rng: &mut Rng) {
    let with: Vec<usize> = (0..plan.steps.len()).filter(|&i| vol_of(&mut plan.steps[i].act.clone()).is_some()).collect();
    if with.is_empty() {
        return;
    }
    // Among the story's volumes and one more, so that most steps still find theirs.
    let used: BTreeSet<Vol> = plan.steps.iter().filter_map(|s| vol_of(&mut s.act.clone()).copied()).collect();
    let to = rng.below(VOLS.min(used.iter().next_back().map_or(0, |&v| usize::from(v) + 1) + 1)) as Vol;
    // One step, or it and all of its volume's that follow.
    let from = with[rng.below(with.len())];
    let was = *vol_of(&mut plan.steps[from].act).expect("picked for it");
    let rest = rng.below(3) == 0;
    for step in &mut plan.steps[from..] {
        if let Some(v) = vol_of(&mut step.act)
            && *v == was
        {
            *v = to;
            if !rest {
                break;
            }
        }
    }
}

fn reschedule(plan: &mut Plan, _: &Plan, rng: &mut Rng) {
    plan.seed = rng.next();
}

/// What the operators may have broken of the generator's promises, and the longest story.
fn tidy(plan: &mut Plan) {
    plan.steps.truncate(STEPS);
    let mut own: BTreeMap<StepId, (u32, u32)> = BTreeMap::new();
    for step in &mut plan.steps {
        match &mut step.act {
            Act::Guest(_, Io::Write { page, pages, fill, .. }) | Act::Stale(_, Stale::Io(Io::Write { page, pages, fill, .. })) => {
                if let Fill::Like(of) = *fill
                    && own.get(&of) != Some(&(*page, *pages))
                {
                    *fill = Fill::Own;
                }
                if *fill == Fill::Own && matches!(step.act, Act::Guest(..)) {
                    let Act::Guest(_, Io::Write { page, pages, .. }) = step.act else { unreachable!("just matched") };
                    own.insert(step.id, (page, pages));
                }
            }
            // A volume is no fork of itself.
            Act::Control(v, Control::Fork { from: Source::Volume(source) | Source::Snapshot(source, _), .. }) if source == v => {
                *source = (*v + 1) % VOLS as Vol;
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::r#gen::plan;

    /// What every plan the world is given holds.
    fn valid(p: &Plan) {
        assert!((1..=STEPS).contains(&p.steps.len()), "{} steps", p.steps.len());
        assert_eq!(p.steps.iter().map(|s| s.id).collect::<BTreeSet<_>>().len(), p.steps.len(), "ids");
        let mut own = BTreeMap::new();
        for s in &p.steps {
            let mut act = s.act.clone();
            if let Some(&mut n) = node_of(&mut act) {
                let past = matches!(act, Act::Chaos(Fault::Kill { .. } | Fault::Link { .. } | Fault::Stall { .. } | Fault::ClockSkew { .. }));
                assert!(n < p.nodes + u8::from(past), "{s:?} of {} nodes", p.nodes);
            }
            assert!(vol_of(&mut act).is_none_or(|v| usize::from(*v) < VOLS), "{s:?}");
            match s.act {
                Act::Guest(_, Io::Write { page, pages, fill, .. }) | Act::Stale(_, Stale::Io(Io::Write { page, pages, fill, .. })) => {
                    if let Fill::Like(of) = fill {
                        assert_eq!(own.get(&of), Some(&(page, pages)), "{s:?}");
                    }
                    if fill == Fill::Own && matches!(s.act, Act::Guest(..)) {
                        own.insert(s.id, (page, pages));
                    }
                }
                Act::Control(v, Control::Fork { from: Source::Volume(of) | Source::Snapshot(of, _), .. }) => assert_ne!(v, of, "{s:?}"),
                _ => {}
            }
        }
        let text = serde_json::to_string(p).expect("a plan is JSON");
        assert_eq!(&serde_json::from_str::<Plan>(&text).expect("and reads back"), p);
    }

    /// `operator` on many plans: each result is a plan, the same each time, and some differ from what went in.
    fn holds(operator: Operator) {
        let mut changed = 0;
        for seed in 0..300 {
            let (p, donor) = (plan(seed), plan(seed + 1000));
            let run = || {
                let (mut out, mut rng) = (p.clone(), Rng::new(seed));
                operator(&mut out, &donor, &mut rng);
                tidy(&mut out);
                out
            };
            let out = run();
            assert_eq!(out, run(), "seed {seed}");
            valid(&out);
            changed += u32::from(out != p);
        }
        assert!(changed > 100, "{changed} of 300 plans changed");
    }

    #[test]
    fn a_dropped_stretch_leaves_a_plan() {
        holds(drop_steps);
    }
    #[test]
    fn a_repeated_stretch_gets_new_ids() {
        holds(repeat_steps);
    }
    #[test]
    fn swapped_steps_leave_a_plan() {
        holds(swap_steps);
    }
    #[test]
    fn a_donors_stretch_takes_this_plans_ids_and_nodes() {
        holds(splice_stretch);
    }
    #[test]
    fn a_donors_lane_replaces_this_plans() {
        holds(splice_lane);
    }
    #[test]
    fn a_moved_fault_leaves_a_plan() {
        holds(move_fault);
    }
    #[test]
    fn a_changed_gap_leaves_a_plan() {
        holds(change_gap);
    }
    #[test]
    fn a_changed_node_is_one_of_the_plans() {
        holds(change_node);
    }
    #[test]
    fn a_changed_volume_is_one_of_the_generators() {
        holds(change_vol);
    }
    #[test]
    fn a_new_schedule_keeps_the_steps() {
        holds(reschedule);
    }

    #[test]
    fn plans_varied_many_times_over_stay_plans() {
        let mut rng = Rng::new(1);
        let mut pool: Vec<Plan> = (0..50).map(plan).collect();
        for n in 0..20_000 {
            let (a, b) = (rng.below(pool.len()), rng.below(pool.len()));
            let out = vary(&pool[a], &pool[b], &mut rng);
            valid(&out);
            // Each takes a parent's place, so that variations pile up on variations.
            pool[n % 50] = out;
        }
    }
}
