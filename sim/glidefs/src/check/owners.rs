//! A closed owner tag: after its close returns, the tag's listing only shrinks (the repository's `ARCHITECTURE.md`, "Management API",
//! `snapshot-owners/{owner}/close`; `kernels/src/snapshot_owner.rs`, `a_closed_tags_listing_is_final`), so a caller that dropped what the tag
//! listed has fenced out a cut still on its way, however late it arrives.
use super::{Rule, Violation};
use crate::history::{Answer, Event, Request, What};
use crate::plan::{StepId, Vol};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

/// How long after a close the listing is held to it: far inside the age at which the closed marker is removed
/// (`CLOSED_MARKER_KEEP_SECS`, 2,520 s), with any clock skew a plan draws.
const HELD_FOR: Duration = Duration::from_secs(600);

#[derive(Default)]
struct Tag {
    /// When a close of it was first answered Ok: the event's place in the history, and its time.
    closed: Option<(usize, Duration)>,
    /// The newest listing asked for after that.
    listed: Option<BTreeSet<u64>>,
}

struct Call {
    vol: Vol,
    request: Request,
    sent: (usize, Duration),
    /// The step of the cut whose tag it names.
    tag: Option<StepId>,
}

#[derive(Default)]
pub struct Owners {
    seen: usize,
    tags: BTreeMap<(Vol, StepId), Tag>,
    calls: BTreeMap<(StepId, u32), Call>,
}

impl Rule for Owners {
    fn name(&self) -> &'static str {
        "copies"
    }

    fn see(&mut self, event: &Event) -> Result<(), Violation> {
        self.seen += 1;
        match &event.what {
            What::Control { step, call, vol, request, .. } => {
                // A name purged or made anew takes its tags with it.
                if matches!(request, Request::Create | Request::Purge) {
                    self.tags.retain(|(v, _), _| v != vol);
                }
                self.calls.insert((*step, *call), Call { vol: *vol, request: *request, sent: (self.seen, event.at), tag: None });
            }
            What::Owner { step, call, cut } => {
                if let Some(c) = self.calls.get_mut(&(*step, *call)) {
                    c.tag = Some(*cut);
                }
            }
            What::Answer { step, call, answer } => {
                let Some(Call { vol, request, sent, tag: Some(cut) }) = self.calls.remove(&(*step, *call)) else { return Ok(()) };
                let tag = self.tags.entry((vol, cut)).or_default();
                // Whether it left after the close returned, while the tag is still held to it.
                let after = tag.closed.is_some_and(|(n, at)| sent.0 > n && event.at.saturating_sub(at) < HELD_FOR);
                let broke = |what: String| Violation {
                    rule: "copies".into(),
                    kind: "cut_under_closed_tag".into(),
                    text: format!("step {step}: the tag of step {cut}'s cut of volume {vol} was closed, and {what}"),
                };
                match (request, answer) {
                    (Request::CloseOwner, Answer::Ok) => drop(tag.closed.get_or_insert((self.seen, event.at))),
                    (Request::ListOwned, Answer::Listed(all)) if after => {
                        let now: BTreeSet<u64> = all.iter().copied().collect();
                        if tag.listed.as_ref().is_some_and(|before| !now.is_subset(before)) {
                            return Err(broke(format!("its listing grew from {:?} to {now:?}", tag.listed)));
                        }
                        tag.listed = Some(now);
                    }
                    (Request::Snapshot, Answer::Snapshot(seq)) if after && tag.listed.as_ref().is_some_and(|l| !l.contains(seq)) => {
                        return Err(broke(format!("a cut under it that left afterwards made {seq}, which {:?} did not list", tag.listed)));
                    }
                    _ => {}
                }
            }
            _ => {}
        }
        Ok(())
    }
}
