//! A read returns the newest write. (The skeleton: no crash, no racing writes, no copies. See `ARCHITECTURE.md`, "The promises".)
use super::{Rule, Violation};
use crate::history::{Answer, Event, Page, What};
use crate::plan::{Io, StepId, Vol};
use std::collections::BTreeMap;

#[derive(Default)]
pub struct Data {
    pages: BTreeMap<(Vol, u32), Page>,
    sent: BTreeMap<StepId, (Vol, Io)>,
}

impl Rule for Data {
    fn name(&self) -> &'static str {
        "data"
    }

    fn see(&mut self, event: &Event) -> Result<(), Violation> {
        match &event.what {
            What::Io { step, vol, io, .. } => {
                self.sent.insert(*step, (*vol, *io));
            }
            What::Answer { step, answer, .. } => match (self.sent.remove(step), answer) {
                (Some((vol, Io::Write { page, pages, .. })), Answer::Ok) => self.pages.extend((page..page + pages).map(|p| ((vol, p), Page::Written(*step)))),
                (Some((vol, Io::Zero { page, pages, .. })), Answer::Ok) => self.pages.extend((page..page + pages).map(|p| ((vol, p), Page::Zero))),
                (Some((vol, Io::Read { page, .. })), Answer::Pages(got)) => {
                    for (p, got) in (page..).zip(got) {
                        let want = self.pages.get(&(vol, p)).copied().unwrap_or(Page::Zero);
                        if *got != want {
                            return Err(Violation { rule: "data".into(), kind: "wrong_read".into(), text: format!("step {step} read page {p} of volume {vol}: {got:?}, not {want:?}") });
                        }
                    }
                }
                _ => {}
            },
            _ => {}
        }
        Ok(())
    }
}
