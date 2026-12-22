//! Everything a live name needs exists and is intact, at every moment; after settle nothing else is left. The judge is `glidefs::fsck`.
//!
//! One leftover is documented (`ARCHITECTURE.md`, `glidefs fsck`): a snapshot delete that dies between its tomb and its index delete leaves an
//! index entry of a snapshot the collector then removes, `Missing` until the delete is retried. Only a delete the caller asked for and was never
//! answered Ok can have left it; one refused below 500 did nothing. A fork of a live volume cuts a snapshot of its own and deletes it, so a fork
//! never answered Ok leaves the same, of a sequence the caller was never told.
use super::{Rule, Violation};
use crate::history::{Answer, Event, Request, What};
use crate::plan::{Control, Source, StepId, Vol};
use glidefs::fsck::{Finding, Severity};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Default)]
struct Snapshots {
    /// The distinct sequences answered to `Snapshot` steps, in order: what `DeleteSnapshot`'s ordinal counts.
    cut: Vec<u64>,
    deleted: BTreeSet<u64>,
    /// Sequences a delete of which may have half happened.
    unanswered: BTreeMap<(StepId, u32), u64>,
}

#[derive(Default)]
pub struct Storage {
    vols: BTreeMap<Vol, Snapshots>,
    /// The `Snapshot` and `DeleteSnapshot` calls in flight.
    calls: BTreeMap<(StepId, u32), Vol>,
    stale: BTreeSet<StepId>,
    /// The calls the network delivers late or twice: no caller counts what they answer.
    late: BTreeSet<(StepId, u32)>,
    /// The forks of a live volume that may have stopped half way, with their source.
    forks: BTreeMap<(StepId, u32), Vol>,
}

impl Storage {
    fn saw(&mut self, what: &What) {
        match what {
            What::Stale { step } => {
                self.stale.insert(*step);
            }
            What::Late { step, call } => {
                self.late.insert((*step, *call));
            }
            What::Control { step, call, vol, op, request, .. } => match (*request, *op) {
                // A new name, or a new life of one: its sequences start again.
                (Request::Create, _) => {
                    if !self.late.contains(&(*step, *call)) {
                        self.vols.remove(vol);
                    }
                    if let Control::Fork { from: Source::Volume(source), .. } = *op {
                        self.forks.insert((*step, *call), source);
                    }
                }
                (Request::Snapshot, Control::Snapshot) => drop(self.calls.insert((*step, *call), *vol)),
                (Request::DeleteSnapshot, Control::DeleteSnapshot { nth }) => {
                    let v = self.vols.entry(*vol).or_default();
                    if let Some(&seq) = v.cut.get(usize::from(nth)) {
                        v.unanswered.insert((*step, *call), seq);
                        self.calls.insert((*step, *call), *vol);
                    }
                }
                _ => {}
            },
            What::Answer { step, call, answer } => {
                let key = (*step, *call);
                if matches!(answer, Answer::Ok | Answer::Refused { status: ..500, .. }) {
                    self.forks.remove(&key);
                }
                let Some(vol) = self.calls.remove(&key) else { return };
                let v = self.vols.entry(vol).or_default();
                match answer {
                    Answer::Snapshot(seq) if !self.stale.contains(step) && !self.late.contains(&key) && !v.cut.contains(seq) => v.cut.push(*seq),
                    Answer::Ok => v.deleted.extend(v.unanswered.remove(&key)),
                    Answer::Refused { status: ..500, .. } => drop(v.unanswered.remove(&key)),
                    _ => {}
                }
            }
            _ => {}
        }
    }

    /// Whether `f` is the documented leftover of a snapshot delete, the caller's or a fork's own, that was never answered Ok.
    fn leftover(&self, f: &Finding) -> bool {
        if f.severity != Severity::Missing || f.family != "snapshot" || !f.via.starts_with("snapshot-index:") {
            return false;
        }
        // `snapshot:{pool}/{volume}@{incarnation}@{sequence}`
        let mut id = f.name.rsplit('/').next().unwrap_or_default().split('@');
        let (vol, seq) = (id.next().and_then(|v| v.strip_prefix("vol-")?.parse::<Vol>().ok()), id.nth(1).and_then(|s| s.parse::<u64>().ok()));
        let (Some(vol), Some(seq)) = (vol, seq) else { return false };
        let v = self.vols.get(&vol);
        let told = v.is_some_and(|v| v.cut.contains(&seq));
        let half_deleted = v.is_some_and(|v| !v.deleted.contains(&seq) && v.unanswered.values().any(|s| *s == seq));
        half_deleted || (!told && self.forks.values().any(|source| *source == vol))
    }
}

impl Rule for Storage {
    fn name(&self) -> &'static str {
        "storage"
    }

    fn see(&mut self, event: &Event) -> Result<(), Violation> {
        let What::Stored { settled, findings, gc_error } = &event.what else {
            self.saw(&event.what);
            return Ok(());
        };
        if let Some(e) = gc_error {
            return Err(violation("gc_failed".into(), format!("a collector run of a healed world failed: {e}")));
        }
        match findings.iter().find(|f| broken(f, *settled) && !self.leftover(f)) {
            None => Ok(()),
            Some(Finding { severity, family, key, name, via }) => {
                let word = match severity {
                    Severity::Missing => "missing",
                    Severity::Corrupt => "corrupt",
                    Severity::Unreadable => "unreadable",
                    Severity::Unreachable => "leak",
                };
                Err(violation(format!("{word}_{family}"), format!("at {:?}: {key} (needed by {name:?}; {via})", event.at)))
            }
        }
    }
}

fn broken(f: &Finding, settled: bool) -> bool {
    match f.severity {
        Severity::Missing | Severity::Corrupt | Severity::Unreadable => true,
        // Not garbage yet: GlideFS keeps a pack its writer may still name until a seize, the second commit after it or a purge (the repository's `ARCHITECTURE.md`,
        // the slot rule; `kernels/src/pack_window.rs`), and a volume that is idle at settle reaches none of them.
        Severity::Unreachable if f.family.starts_with("pending-") => false,
        // The simulated collector has no `index_delete` (it needs a real S3 endpoint), so it cannot sweep orphaned snapshot index entries.
        Severity::Unreachable => settled && f.family != "snapshot-index",
    }
}

fn violation(kind: String, text: String) -> Violation {
    Violation { rule: "storage".into(), kind, text }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn judge(severity: Severity, family: &str, settled: bool) -> Option<String> {
        let finding = Finding { severity, family: family.into(), key: "k".into(), name: "volume:p/v".into(), via: String::new() };
        let what = What::Stored { settled, findings: vec![finding], gc_error: None };
        Storage::default().see(&Event { at: Default::default(), what }).err().map(|v| v.kind)
    }

    #[test]
    fn lost_or_damaged_data_breaks_the_promise_at_any_moment() {
        for settled in [false, true] {
            assert_eq!(judge(Severity::Missing, "pack", settled).as_deref(), Some("missing_pack"));
            assert_eq!(judge(Severity::Corrupt, "head", settled).as_deref(), Some("corrupt_head"));
            assert_eq!(judge(Severity::Unreadable, "root", settled).as_deref(), Some("unreadable_root"));
        }
    }

    #[test]
    fn garbage_is_a_leak_only_after_settle() {
        assert_eq!(judge(Severity::Unreachable, "pack", false), None);
        assert_eq!(judge(Severity::Unreachable, "pack", true).as_deref(), Some("leak_pack"));
        assert_eq!(judge(Severity::Unreachable, "snapshot-index", true), None);
        assert_eq!(judge(Severity::Unreachable, "pending-pack", true), None);
        assert_eq!(judge(Severity::Unreachable, "creating-head", true).as_deref(), Some("leak_creating-head"));
    }

    #[test]
    fn a_settle_whose_collector_failed_is_not_quiet() {
        let what = What::Stored { settled: true, findings: vec![], gc_error: Some("x".into()) };
        assert_eq!(Storage::default().see(&Event { at: Default::default(), what }).err().map(|v| v.kind).as_deref(), Some("gc_failed"));
    }
}
