//! Everything a live name needs exists and is intact, at every moment; after settle nothing else is left. The judge is `glidefs::fsck`.
//!
//! One leftover is documented (`ARCHITECTURE.md`, `glidefs fsck`): a snapshot delete that dies between its tomb and its index delete leaves an
//! index entry of a snapshot the collector then removes, `Missing` until the delete is retried. Only a delete the caller asked for and was never
//! answered Ok can have left it; one refused below 500 did nothing. A fork of a live volume cuts a snapshot of its own and deletes it, so a fork
//! never answered Ok leaves the same, of a sequence the caller was never told.
//!
//! The same holds of a node's own disk: a node that answered a purge Ok removed its files durably, so whatever crashes follow, it owes the volume
//! nothing at settle unless it was asked to open it again.
use super::{Rule, Violation};
use crate::history::{Answer, DiskLeft, Event, Request, What};
use crate::plan::{Control, NodeId, Source, StepId, Vol};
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
    /// The purges in flight, and where.
    purges: BTreeMap<(StepId, u32), (NodeId, Vol)>,
    /// The creates and attaches in flight, and where: one that runs beside a purge may open the volume after it.
    opens: BTreeMap<(StepId, u32), (NodeId, Vol)>,
    /// The nodes that answered a purge of the volume Ok and were not asked to open it since.
    rid: BTreeSet<(NodeId, Vol)>,
    /// The volumes a purge of which was answered Ok, with no request since or beside it that may make one of the name.
    gone: BTreeSet<Vol>,
    /// The nodes whose power was cut: an export's lock files are removed last and that is not synced, so they may be back, empty.
    cut: BTreeSet<NodeId>,
}

impl Storage {
    fn saw(&mut self, what: &What) {
        self.saw_files(what);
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

    /// Which nodes have no files of which volume, and which volumes are gone.
    fn saw_files(&mut self, what: &What) {
        match what {
            What::Control { step, call, vol, on, request: Request::Create | Request::Attach, .. } => {
                self.rid.remove(&(on.node, *vol));
                self.gone.remove(vol);
                self.opens.insert((*step, *call), (on.node, *vol));
            }
            What::Control { step, call, vol, on, request: Request::Purge, .. } => drop(self.purges.insert((*step, *call), (on.node, *vol))),
            What::Answer { step, call, answer } => {
                let key = (*step, *call);
                // Unanswered in time, it may still run.
                if !matches!(answer, Answer::TimedOut) {
                    self.opens.remove(&key);
                }
                if let Some(of) = self.purges.remove(&key)
                    && *answer == Answer::Ok
                {
                    if !self.opens.values().any(|o| *o == of) {
                        self.rid.insert(of);
                    }
                    if !self.opens.values().any(|o| o.1 == of.1) {
                        self.gone.insert(of.1);
                    }
                }
            }
            What::Down { boot, disk: DiskLeft::SyncedAtLeast } => drop(self.cut.insert(boot.node)),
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
        if let What::Withheld { on, vol, why } = &event.what
            && self.rid.contains(&(on.node, *vol))
        {
            let text = format!("node {} answered a purge of volume {vol} Ok and still withholds it at settle: {why}", on.node);
            return Err(violation("withholds_a_purged_volume".into(), text));
        }
        if let What::Files { on, vol, files } = &event.what
            && self.rid.contains(&(on.node, *vol))
            && files.iter().any(|f| !(f.ends_with(".lock") && self.cut.contains(&on.node)))
        {
            let text = format!("node {} answered a purge of volume {vol} Ok and still has {} at settle", on.node, files.join(", "));
            return Err(violation("files_of_a_purged_volume".into(), text));
        }
        if let What::Standing { heads, indexed } = &event.what {
            if let Some(vol) = heads.intersection(&self.gone).next() {
                return Err(violation("head_of_a_purged_volume".into(), format!("a purge of volume {vol} was answered Ok and its head is in the store at settle")));
            }
            let deleted = |vol: &Vol, seq: &u64| self.gone.contains(vol) || self.vols.get(vol).is_some_and(|v| v.deleted.contains(seq));
            if let Some((vol, seq)) = indexed.iter().find(|(vol, seq)| deleted(vol, seq)) {
                let text = format!("snapshot {seq} of volume {vol} is still listed at settle, though the delete of it or of the volume was answered Ok");
                return Err(violation("lists_a_deleted_snapshot".into(), text));
            }
        }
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
        Severity::Unreachable => settled,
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
        assert_eq!(judge(Severity::Unreachable, "snapshot-index", true).as_deref(), Some("leak_snapshot-index"));
        assert_eq!(judge(Severity::Unreachable, "pending-pack", true), None);
        assert_eq!(judge(Severity::Unreachable, "creating-head", true).as_deref(), Some("leak_creating-head"));
    }

    /// Node 0 is asked to purge volume 0 with an attach of it `beside` or `after`; at settle it withholds it, or has a file of it, which is judged alike.
    fn withheld(answer: Answer, beside: bool, after: bool, on: NodeId) -> Option<String> {
        use crate::history::{Boot, Token};
        let mut s = Storage::default();
        let mut see = |what| s.see(&Event { at: Default::default(), what }).err().map(|v| v.kind);
        let ask = |step, request| What::Control { step, call: 0, vol: 0, on: Boot { node: 0, boot: 1 }, op: Control::Purge, request, token: Token::default() };
        let mut story = vec![ask(1, Request::Purge), What::Answer { step: 1, call: 0, answer }, What::Down { boot: Boot { node: 0, boot: 1 }, disk: crate::history::DiskLeft::SyncedAtLeast }];
        if beside {
            story.insert(0, ask(2, Request::Attach));
        }
        if after {
            story.push(ask(3, Request::Attach));
        }
        assert!(story.into_iter().all(|what| see(what).is_none()));
        let on = Boot { node: on, boot: 2 };
        let withheld = see(What::Withheld { on, vol: 0, why: "x".into() });
        assert_eq!(withheld.is_some(), see(What::Files { on, vol: 0, files: vec!["vol-0.wal".into()] }).is_some_and(|k| k == "files_of_a_purged_volume"));
        assert_eq!(see(What::Files { on, vol: 0, files: vec!["vol-0.wal.lock".into()] }), None, "its power was cut");
        withheld
    }

    #[test]
    fn a_node_that_answered_a_purge_owes_the_volume_nothing() {
        assert_eq!(withheld(Answer::Ok, false, false, 0).as_deref(), Some("withholds_a_purged_volume"));
        assert_eq!(withheld(Answer::Ok, false, false, 1), None, "another node may still have files of it");
        assert_eq!(withheld(Answer::TimedOut, false, false, 0), None, "a purge never answered promises nothing");
        assert_eq!(withheld(Answer::Ok, true, false, 0), None, "an attach beside it may have opened it after");
        assert_eq!(withheld(Answer::Ok, false, true, 0), None, "asked to open it again");
    }

    /// Node 0 answers a purge of volume 0 Ok, then `next` happens, and the store still lists its head or its snapshot.
    fn standing(next: Option<Request>, head: bool) -> Option<String> {
        use crate::history::{Boot, Token};
        let mut s = Storage::default();
        let mut see = |what| s.see(&Event { at: Default::default(), what }).err().map(|v| v.kind);
        let ask = |step, request| What::Control { step, call: 0, vol: 0, on: Boot { node: 1, boot: 1 }, op: Control::Purge, request, token: Token::default() };
        let story = [Some(ask(1, Request::Purge)), Some(What::Answer { step: 1, call: 0, answer: Answer::Ok }), next.map(|r| ask(2, r))];
        assert!(story.into_iter().flatten().all(|what| see(what).is_none()));
        see(What::Standing { heads: head.then_some(0).into_iter().collect(), indexed: (!head).then_some((0, 3)).into_iter().collect() })
    }

    #[test]
    fn what_was_purged_is_not_in_the_store() {
        assert_eq!(standing(None, true).as_deref(), Some("head_of_a_purged_volume"));
        assert_eq!(standing(None, false).as_deref(), Some("lists_a_deleted_snapshot"));
        assert_eq!(standing(Some(Request::Create), true), None, "asked to make it again");
        assert_eq!(standing(Some(Request::Drain), true).as_deref(), Some("head_of_a_purged_volume"), "a drain makes none");
    }

    #[test]
    fn a_settle_whose_collector_failed_is_not_quiet() {
        let what = What::Stored { settled: true, findings: vec![], gc_error: Some("x".into()) };
        assert_eq!(Storage::default().see(&Event { at: Default::default(), what }).err().map(|v| v.kind).as_deref(), Some("gc_failed"));
    }
}
