//! A plan from a seed. (The skeleton: one node, one volume, no faults.)
use crate::history::Event;
use crate::plan::{Act, Control, Io, Plan, Step};
use std::collections::BTreeMap;

pub fn plan(seed: u64) -> Plan {
    let mut rng = simos::Rng::new(seed);
    let mut acts = vec![Act::Control(0, Control::Create { on: 0 })];
    for _ in 0..30 {
        let (page, pages) = (rng.below(64) as u32, 1 + rng.below(8) as u32);
        acts.push(Act::Guest(0, match rng.below(10) {
            0..4 => Io::Write { page, pages, fua: rng.below(8) == 0 },
            4 => Io::Zero { page, pages, trim: rng.below(2) == 0 },
            5 => Io::Flush,
            _ => Io::Read { page, pages },
        }));
    }
    let steps = acts.into_iter().zip(1..).map(|(act, id)| Step { id, gap_ms: rng.below(20) as u32, act }).collect();
    Plan { seed, nodes: 1, steps }
}

/// How often each rare situation truly happened in a story. (A stub: none is named yet.)
pub fn reach(_history: &[Event]) -> BTreeMap<&'static str, u32> {
    BTreeMap::new()
}
