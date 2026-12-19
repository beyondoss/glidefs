//! The successor's gate through a handoff (`handoff_phase::succ_hold`, `succ_release`): a recovered device's gate is held until the
//! predecessor's COMMIT. Red under `mut_h_succ_serves_today` (the successor serves from the recovery) and `mut_h_succ_releases_uncommitted`
//! (the gate opens without a COMMIT). The same properties are proven in Verus (`thm_a_successor_acknowledges_no_write_before_the_predecessor_commits`).
use glidefs_kernels::handoff_phase::{enter, succ_hold, succ_release, Gate, Phase};

const SERVING: Gate = Gate { phase: Phase::Serving, inflight: 0 };

#[test]
fn a_held_gate_admits_no_write() {
    assert!(enter(succ_hold(SERVING)).is_none(), "the successor admits nothing between the device recovery and COMMIT");
}

#[test]
fn a_release_without_a_commit_leaves_the_gate_held() {
    let held = succ_hold(SERVING);
    assert!(enter(succ_release(held, false)).is_none(), "no COMMIT: the gate stays held");
}

#[test]
fn a_commit_opens_the_held_gate() {
    let held = succ_hold(SERVING);
    assert!(enter(succ_release(held, true)).is_some(), "COMMIT: the gate admits (liveness partner)");
}

#[test]
fn a_commit_wait_without_a_commit_fails_loudly() {
    use glidefs_kernels::handoff_phase::{commit_wait, CommitWait};
    assert_eq!(commit_wait(false), CommitWait::FailLoud, "no COMMIT: the successor returns an error, never serves with its gates held");
    assert_eq!(commit_wait(true), CommitWait::Serve);
}
