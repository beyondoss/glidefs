//! Everything a live name needs exists and is intact, at every moment; after settle nothing else is left. The judge is `glidefs::fsck`.
use super::{Rule, Violation};
use crate::history::{Event, What};
use glidefs::fsck::{Finding, Severity};

#[derive(Default)]
pub struct Storage;

impl Rule for Storage {
    fn name(&self) -> &'static str {
        "storage"
    }

    fn see(&mut self, event: &Event) -> Result<(), Violation> {
        let What::Stored { settled, findings, gc_error } = &event.what else { return Ok(()) };
        if let Some(e) = gc_error {
            return Err(violation("gc_failed".into(), format!("a collector run of a healed world failed: {e}")));
        }
        match findings.iter().find(|f| broken(f, *settled)) {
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
        Storage.see(&Event { at: Default::default(), what }).err().map(|v| v.kind)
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
        assert_eq!(Storage.see(&Event { at: Default::default(), what }).err().map(|v| v.kind).as_deref(), Some("gc_failed"));
    }
}
