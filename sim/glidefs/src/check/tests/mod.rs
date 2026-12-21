//! The judge judged: hand-written histories, legal ones a naive checker would refuse and illegal ones it would pass, then a correct in-memory
//! store whose histories must pass and whose broken variants must not.
mod stories;
mod store;

use crate::history::{Answer, Boot, DiskLeft, Event, Page, Token, What};
use crate::plan::{Control, Io, NodeId, StepId, Vol};
use std::time::Duration;

/// Builds a history, one fact at a time.
#[derive(Default)]
struct H {
    events: Vec<Event>,
    step: StepId,
    boots: [u32; 3],
}

impl H {
    fn push(&mut self, what: What) {
        self.events.push(Event { at: Duration::ZERO, what });
    }

    fn boot(&self, node: NodeId) -> Boot {
        Boot { node, boot: self.boots[usize::from(node)] + 1 }
    }

    fn send(&mut self, node: NodeId, vol: Vol, io: Io) -> StepId {
        self.step += 1;
        let on = self.boot(node);
        self.push(What::Io { step: self.step, vol, on, io });
        self.step
    }

    fn answer(&mut self, step: StepId, answer: Answer) {
        self.push(What::Answer { step, call: 0, answer });
    }

    /// A call of a new step, with the token of `generation`.
    fn call(&mut self, node: NodeId, vol: Vol, op: Control, generation: u64) -> StepId {
        self.step += 1;
        let on = self.boot(node);
        self.push(What::Control { step: self.step, call: 0, vol, on, op, token: Token { generation, lease: 0 } });
        self.step
    }

    fn down(&mut self, node: NodeId, disk: DiskLeft) {
        let boot = self.boot(node);
        self.push(What::Down { boot, disk });
        self.boots[usize::from(node)] += 1;
    }
}
