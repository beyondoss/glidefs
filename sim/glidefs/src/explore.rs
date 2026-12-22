//! A campaign that learns from its own stories (`../ARCHITECTURE.md`, layer 5). A plan whose story showed something no story had ([`gen::signal`])
//! joins a pool; half of each round's plans are fresh from the generator and half are the pool's, varied ([`gen::vary`]).
//!
//! The stories of a campaign, and their order, follow from its seed, its length and the build, whatever `jobs`: a round has a fixed size, its
//! plans are all drawn before any of it runs, and what they showed is taken in by their place in it, not by when they finished.
use crate::r#gen::{self, Feature};
use crate::plan::Plan;
use simos::Rng;
use std::collections::BTreeMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;

/// Stories between two looks at what was learnt.
const ROUND: u64 = 64;
/// The most plans kept to vary.
const POOL: usize = 128;
/// A plan whose variations showed nothing this many times in a row leaves.
const BARREN: u32 = 32;
/// Where a campaign's fresh seeds start: campaign S draws `run`'s seeds from S million on, in order.
pub const SEEDS_PER_CAMPAIGN: u64 = 1_000_000;

pub struct Campaign {
    pub seed: u64,
    pub stories: u64,
    pub jobs: usize,
    /// Learn nothing: every plan fresh.
    pub fresh: bool,
}

/// One story of a campaign, told once its round is taken in.
pub struct Told<T> {
    /// Its place in the campaign, from 0.
    pub index: u64,
    pub plan: Plan,
    /// The story whose plan this one varies.
    pub from: Option<u64>,
    /// What it showed that no earlier story had.
    pub new: usize,
    /// How many distinct things the campaign's stories have shown so far.
    pub seen: usize,
    /// A digest of all it showed; `None` for a story that did not end.
    pub signal: Option<u64>,
    pub result: T,
}

struct Entry {
    plan: Plan,
    features: Vec<Feature>,
    index: u64,
    barren: u32,
}

#[derive(Default)]
struct Pool {
    entries: Vec<Entry>,
    /// The stories that showed each thing.
    seen: BTreeMap<Feature, u32>,
}

impl Pool {
    /// A plan to vary: of two drawn, the one that showed the rarest thing.
    fn parent(&self, rng: &mut Rng) -> &Entry {
        let rarest = |e: &Entry| e.features.iter().map(|f| self.seen[f]).min();
        let (a, b) = (&self.entries[rng.below(self.entries.len())], &self.entries[rng.below(self.entries.len())]);
        if rarest(b) < rarest(a) { b } else { a }
    }

    /// Take in one story: its plan, what it showed, and the entry it was varied from. Returns what was new.
    fn take(&mut self, index: u64, plan: &Plan, features: Vec<Feature>, from: Option<u64>) -> usize {
        let mut new = 0;
        for f in &features {
            let n = self.seen.entry(*f).or_default();
            new += usize::from(*n == 0);
            *n += 1;
        }
        if let Some(i) = from.and_then(|from| self.entries.iter().position(|e| e.index == from)) {
            let parent = &mut self.entries[i];
            parent.barren = if new > 0 { 0 } else { parent.barren + 1 };
            if parent.barren >= BARREN {
                self.entries.remove(i);
            }
        }
        if new > 0 {
            if self.entries.len() == POOL {
                // The one that has gone longest without paying; of equals the oldest.
                let worst = (0..POOL).max_by_key(|&i| (self.entries[i].barren, POOL - i)).expect("a full pool");
                self.entries.remove(worst);
            }
            self.entries.push(Entry { plan: plan.clone(), features, index, barren: 0 });
        }
        new
    }
}

/// Run a campaign. `play` runs one story: what it showed, `None` if it did not end, and what else came of it; `None` if the user stopped it,
/// which ends the campaign. `told` hears every story, in order.
pub fn campaign<T: Send>(how: &Campaign, play: impl Fn(&Plan) -> Option<(Option<Vec<Feature>>, T)> + Sync, mut told: impl FnMut(Told<T>)) {
    // Not the stream a plan draws from the same seed.
    let mut rng = Rng::new(how.seed ^ 0x6578_706c);
    let mut pool = Pool::default();
    let mut fresh = how.seed.wrapping_mul(SEEDS_PER_CAMPAIGN);
    let mut first = 0;
    while first < how.stories {
        // A round is drawn whole, so that a shorter campaign is a longer one's beginning.
        let round: Vec<(Plan, Option<u64>)> = (0..ROUND)
            .map(|i| {
                if i % 2 == 0 || how.fresh || pool.entries.is_empty() {
                    fresh += 1;
                    (r#gen::plan(fresh - 1), None)
                } else {
                    let parent = pool.parent(&mut rng);
                    let donor = &pool.entries[rng.below(pool.entries.len())];
                    (r#gen::vary(&parent.plan, &donor.plan, &mut rng), Some(parent.index))
                }
            })
            .take((how.stories - first).min(ROUND) as usize)
            .collect();
        let next = AtomicUsize::new(0);
        let (results, result) = mpsc::channel();
        std::thread::scope(|scope| {
            for _ in 0..how.jobs.clamp(1, round.len()) {
                let (results, next, round, play) = (results.clone(), &next, &round, &play);
                scope.spawn(move || {
                    loop {
                        let i = next.fetch_add(1, Ordering::Relaxed);
                        let Some((plan, _)) = round.get(i) else { break };
                        let Some(played) = play(plan) else { break };
                        results.send((i, played)).expect("the round waits");
                    }
                });
            }
        });
        drop(results);
        let mut played: Vec<_> = result.into_iter().collect();
        played.sort_unstable_by_key(|p| p.0);
        let stopped = played.len() < round.len();
        let mut played = played.into_iter().peekable();
        for (i, (plan, from)) in round.into_iter().enumerate() {
            let Some((_, (features, result))) = played.next_if(|p| p.0 == i) else { continue };
            let index = first + i as u64;
            let signal = features.as_ref().map(|f| {
                let mut digest = DefaultHasher::new();
                f.hash(&mut digest);
                digest.finish()
            });
            let new = features.map_or(0, |f| pool.take(index, &plan, f, from));
            told(Told { index, plan, from, new, seen: pool.seen.len(), signal, result });
        }
        if stopped {
            break;
        }
        first += ROUND;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A story that is a function of its plan and takes a while that is not. Some do not end.
    fn made_up(plan: &Plan) -> Option<(Option<Vec<Feature>>, ())> {
        let mut digest = DefaultHasher::new();
        serde_json::to_string(plan).expect("a plan is JSON").hash(&mut digest);
        let d = digest.finish();
        std::thread::sleep(std::time::Duration::from_micros(u64::from(std::process::id()) % 3 + d % 500));
        let showed = (!d.is_multiple_of(7)).then(|| {
            let mut f: Vec<Feature> = plan.steps.iter().take(8).map(|s| s.gap_ms % 97).collect();
            f.sort_unstable();
            f.dedup();
            f
        });
        Some((showed, ()))
    }

    fn stories(stories: u64, jobs: usize) -> Vec<(u64, Plan, Option<u64>, usize)> {
        let mut all = Vec::new();
        campaign(&Campaign { seed: 3, stories, jobs, fresh: false }, made_up, |t| all.push((t.index, t.plan, t.from, t.new)));
        all
    }

    #[test]
    fn a_campaign_is_the_same_stories_in_the_same_order_for_any_jobs() {
        let one = stories(400, 1);
        assert_eq!(one.len(), 400);
        assert!(one.iter().enumerate().all(|(i, s)| s.0 == i as u64));
        assert!(one.iter().filter(|s| s.2.is_some()).count() > 100, "plans are varied");
        assert_eq!(one, stories(400, 4));
        assert_eq!(one, stories(400, 64));
        // And a shorter campaign is this one's beginning.
        assert_eq!(one[..100], stories(100, 4));
    }

    #[test]
    fn only_a_plan_that_showed_something_new_is_kept_and_one_that_stops_paying_leaves() {
        let (mut pool, plan) = (Pool::default(), r#gen::plan(0));
        assert_eq!(pool.take(0, &plan, vec![1, 2], None), 2);
        assert_eq!(pool.take(1, &plan, vec![2], None), 0);
        assert_eq!(pool.entries.len(), 1);
        for i in 0..BARREN {
            assert_eq!(pool.entries.len(), 1, "after {i}");
            pool.take(2 + u64::from(i), &plan, vec![1], Some(0));
        }
        assert!(pool.entries.is_empty());
        for f in 0..2 * POOL as u32 {
            pool.take(100 + u64::from(f), &plan, vec![10 + f], None);
        }
        assert_eq!((pool.entries.len(), pool.entries[0].index), (POOL, 100 + POOL as u64));
    }

    #[test]
    fn a_campaigns_fresh_plans_are_the_seeds_run_would_draw() {
        let mut plans = Vec::new();
        campaign(&Campaign { seed: 2, stories: 70, jobs: 2, fresh: true }, made_up, |t| plans.push(t.plan));
        assert_eq!(plans, (2_000_000..2_000_070).map(r#gen::plan).collect::<Vec<_>>());
    }

    #[test]
    fn a_campaign_the_user_stops_ends_with_that_round() {
        let played = AtomicUsize::new(0);
        let mut told = 0;
        let play = |p: &Plan| (played.fetch_add(1, Ordering::Relaxed) < 10).then(|| made_up(p)).flatten();
        campaign(&Campaign { seed: 1, stories: 500, jobs: 4, fresh: false }, play, |_| told += 1);
        assert_eq!(told, 10);
    }
}
