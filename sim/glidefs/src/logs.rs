//! What GlideFS itself logs while a story runs, each line with the virtual time and the process that said it.
//!
//! Every story is played with them. A line that is not wanted is not worked out either, clock reads and all, so a story with logs and one without
//! would be two stories.
use crate::history::{Boot, What, note};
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
        seen(&text.0);
        (self.0)(&Msg::Log(Line { at: simos::now(), proc: simos::current().0, text: text.0.replace('\n', " "), from }));
    }
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}

/// The moments of a node's own that a story is judged to have reached or not, from the lines that say them.
fn seen(text: &str) {
    let Ok(node) = u8::try_from(simos::current().0 / 1000) else { return };
    let number = |field: &str| text.split_once(field).and_then(|(_, rest)| rest.split(|c: char| !c.is_ascii_digit()).next()?.parse::<u32>().ok());
    let said = |what: &str| text.contains(what);
    let what = if said("rotated data file for flush") {
        What::Uploading { node, done: false }
    } else if said(" flush complete") && said("packs_uploaded=") {
        What::Uploading { node, done: true }
    } else {
        let Some(chunk) = number("chunk_idx=") else { return };
        if said("starting compaction") {
            What::Compacting { node, chunk }
        } else if said("compaction complete") {
            What::Compacted { node, chunk, done: true, emptied: false }
        } else if said("compacted chunk") && said("new_pack=None") {
            What::Compacted { node, chunk, done: true, emptied: true }
        } else if said("compaction failed") || said("compaction aborted") {
            What::Compacted { node, chunk, done: false, emptied: false }
        } else {
            return;
        }
    };
    note(what);
}
