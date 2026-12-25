//! What GlideFS itself logs while a story runs, each line with the virtual time and the process that said it.
//!
//! Every story is played with them. A line that is not wanted is not worked out either, clock reads and all, so a story with logs and one without
//! would be two stories.
use crate::history::Boot;
use crate::runner::Msg;
use serde::{Deserialize, Serialize};
use std::fmt::Write;
use std::time::Duration;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Level, Metadata, Subscriber};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Line {
    pub at: Duration,
    /// `simos::Proc`: 0 is the simulation, a node's boot is `node * 1000 + boot`.
    pub proc: u32,
    pub text: String,
    /// The log statement, `file:line` from the repo's root.
    pub from: String,
}

impl Line {
    /// The node that said it, if one did.
    pub fn boot(&self) -> Option<Boot> {
        let (node, boot) = (self.proc / 1000, self.proc % 1000);
        (boot > 0).then(|| u8::try_from(node).ok().map(|node| Boot { node, boot })).flatten()
    }
}

pub struct Logs(pub fn(&Msg));

struct Text(String);

impl Visit for Text {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        let said = if field.name() == "message" { write!(self.0, " {value:?}") } else { write!(self.0, " {}={value:?}", field.name()) };
        said.expect("a String takes everything");
    }
}

impl Subscriber for Logs {
    fn enabled(&self, m: &Metadata<'_>) -> bool {
        m.is_event() && *m.level() <= Level::DEBUG && m.target().starts_with("glidefs")
    }
    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn event(&self, e: &tracing::Event<'_>) {
        let m = e.metadata();
        let mut text = Text(format!("{} {}:", m.level(), m.target()));
        e.record(&mut text);
        let from = format!("{}:{}", m.file().unwrap_or_default(), m.line().unwrap_or_default());
        (self.0)(&Msg::Log(Line { at: simos::now(), proc: simos::current().0, text: text.0.replace('\n', " "), from }));
    }
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}
