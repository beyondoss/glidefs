//! The judge judged: hand-written histories, legal ones a naive checker would refuse and illegal ones it would pass, then a correct in-memory
//! store whose histories must pass and whose broken variants must not.
mod stories;
mod store;
mod trim;
mod untidy;

use crate::history::{Answer, Boot, DiskLeft, Event, Request, Token, What};
use crate::plan::{Control, Io, NodeId, StepId, Vol};
use std::time::Duration;
use super::Violation;

/// The first broken promise of those these histories are written for. They are not whole stories, so `progress`, which holds its own, is left out.
fn judge(events: &[Event]) -> Result<(), Violation> {
    let mut rules = super::rules();
    rules.retain(|r| r.name() != "progress");
    for e in events {
        rules.iter_mut().try_for_each(|r| r.see(e))?;
    }
    rules.iter_mut().try_for_each(|r| r.end())
}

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

    /// A call of a new step, with the token of `generation`: the request its `op` is made of.
    fn call(&mut self, node: NodeId, vol: Vol, op: Control, generation: u64) -> StepId {
        let request = match op {
            Control::Create { .. } | Control::Fork { .. } => Request::Create,
            Control::Attach { .. } | Control::Takeover { .. } | Control::Resize { .. } => Request::Attach,
            Control::Detach => Request::Detach,
            Control::Drain => Request::Drain,
            Control::Snapshot => Request::Snapshot,
            Control::DeleteSnapshot { .. } => Request::DeleteSnapshot,
            Control::Promote { .. } => Request::Promote,
            Control::Purge => Request::Purge,
            Control::RollbackLate => Request::Rollback,
            Control::GiveUp | Control::Hold { .. } | Control::Deliver { .. } => unreachable!("no request of their own"),
        };
        self.request(node, vol, op, request, generation)
    }

    /// What follows of the next step is a replaced holder's.
    fn stale(&mut self) {
        self.push(What::Stale { step: self.step + 1 });
    }

    /// The rollback a takeover makes.
    fn rollback(&mut self, node: NodeId, vol: Vol, generation: u64) {
        let s = self.request(node, vol, Control::Takeover { to: node, accept_loss: true }, Request::Rollback, generation);
        self.answer(s, Answer::Ok);
    }

    fn request(&mut self, node: NodeId, vol: Vol, op: Control, request: Request, generation: u64) -> StepId {
        self.step += 1;
        let on = self.boot(node);
        self.push(What::Control { step: self.step, call: 0, vol, on, op, request, token: Token { generation, lease: 0 } });
        self.step
    }

    fn down(&mut self, node: NodeId, disk: DiskLeft) {
        let boot = self.boot(node);
        self.push(What::Down { boot, disk });
        self.boots[usize::from(node)] += 1;
    }
}
