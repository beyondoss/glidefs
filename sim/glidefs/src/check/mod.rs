//! The promises. A rule sees the history, event by event, and nothing else, so it cannot excuse what it was not told.
mod content;
mod copies;
mod data;
mod owners;
mod ownership;
pub(crate) mod progress;
mod storage;
mod trim;
#[cfg(test)]
mod tests;

use crate::history::Event;
use serde::{Deserialize, Serialize};

/// A broken promise. `key` stays the same while a plan is cut down; the text is for people.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Violation {
    pub rule: String,
    /// Which way the rule broke, as a stable word: `lost_flushed_write`, `two_owners`.
    pub kind: String,
    pub text: String,
}

impl Violation {
    pub fn key(&self) -> (&str, &str) {
        (&self.rule, &self.kind)
    }
}

pub trait Rule {
    fn name(&self) -> &'static str;
    /// The next event. An `Err` ends the run.
    fn see(&mut self, event: &Event) -> Result<(), Violation>;
    /// Nothing more will happen.
    fn end(&mut self) -> Result<(), Violation> {
        Ok(())
    }
}

pub fn rules() -> Vec<Box<dyn Rule>> {
    vec![
        Box::new(data::Data::default()),
        Box::new(owners::Owners::default()),
        Box::new(storage::Storage::default()),
        Box::new(trim::Trim::default()),
        Box::new(progress::Progress::default()),
    ]
}

/// The first broken promise, with every rule over the whole history.
pub fn judge(history: &[Event]) -> Result<(), Violation> {
    let mut rules = rules();
    for e in history {
        for r in &mut rules {
            r.see(e)?;
        }
    }
    rules.iter_mut().try_for_each(|r| r.end())
}
