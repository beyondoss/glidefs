//! An operator who publishes images while the story runs: blesses, some cut short, some run again, now and then abandoned, with forks and
//! collector runs beside them.
use super::Gen;
use crate::history::IMAGES;
use crate::plan::{Act, Control, Fault, Lane, Source};
use simos::Rng;

/// How many base names the story uses: the ones promotes use too.
const BASES: u8 = 2;
/// Past the lease a bless leaves behind, so an abandon may be allowed.
pub(super) const LONG_MS: u32 = 1_300_000;

/// How often a story blesses, out of 100 per beat: one story in ten does. A stream of its own, so that the others are as they were.
pub(super) fn rate(seed: u64) -> usize {
    let mut rng = Rng::new(seed ^ 0x626c_6573_7300);
    if rng.below(10) < 1 { 2 + rng.below(8) } else { 0 }
}

impl Gen {
    fn bless(&mut self, at: u32, base: u8, image: u8) {
        let kill_ms = self.chance(25).then(|| self.below(500));
        self.at(at, Act::Bless { base, image, kill_ms });
        self.bases = self.bases.max(base + 1);
        // What can befall the operator's machine: it is the collector's.
        if self.chance(self.profile.fault * 3) {
            let (node, kinds) = (self.nodes, self.profile.faults.clone());
            let kinds: Vec<_> = kinds.into_iter().filter(|k| matches!(k, super::Kind::Kill | super::Kind::Stall | super::Kind::Link)).collect();
            if let Some(kind) = self.pick(&kinds) {
                let mut fault = self.fault(kind, node);
                // `fault` draws a node's link more often than not.
                if let Fault::Link { node: on, .. } = &mut fault {
                    *on = node;
                }
                let at = at + self.below(200);
                self.at(at, Act::Chaos(fault));
            }
        }
    }

    /// One beat of the operator's.
    pub(super) fn publish(&mut self) {
        let (base, image) = (self.below(usize::from(BASES)) as u8, self.below(usize::from(IMAGES)) as u8);
        self.bless(self.now, base, image);
        // Run again by its caller, or another beside it, under the same name or not.
        if self.chance(35) {
            let base = if self.chance(70) { base } else { self.below(usize::from(BASES)) as u8 };
            let image = if self.chance(60) { image } else { self.below(usize::from(IMAGES)) as u8 };
            let at = self.now + self.below(1500);
            self.bless(at, base, image);
        }
        if self.chance(10) {
            let after = if self.chance(30) { LONG_MS } else { self.below(2000) };
            self.at(self.now + after, Act::AbandonBless { base });
        }
        if self.chance(30) {
            self.collect();
        }
        if self.on(4) && self.chance(50) {
            if self.chance(80) {
                self.now = self.free.get(&Lane::Bless).map_or(self.now, |&free| free.max(self.now));
            }
            let absent = (0..self.vols.len()).find(|&v| self.vols[v].home == super::Home::Absent);
            if let Some(vol) = absent {
                let on = self.node();
                self.call(vol as u8, Control::Fork { on, from: Source::Base(base) });
            }
        }
    }
}
