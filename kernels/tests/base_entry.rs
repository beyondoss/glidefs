//! `glidefs_kernels::base_entry`: the life of a base as the kind of its index entry. Each test is red under the mutant it names
//! (`cargo test -p glidefs-kernels --features mut_x --test base_entry`).

use glidefs_kernels::base_entry::*;

const ALL_OPS: [Op; 5] = [Op::Claim, Op::Stage, Op::Live, Op::Abandon, Op::Retire];

fn entries() -> Vec<Entry> {
    let mut v = vec![Entry::Abandoning, Entry::Retired];
    for ours in [false, true] {
        v.push(Entry::Base { ours });
        for staged in [false, true] {
            v.push(Entry::Promoting { ours, staged });
        }
    }
    v
}

/// A Base is never deleted by any command: the reaper leaves it. Red under `mut_entry_base_deletable`.
#[test]
fn a_live_base_survives_every_command() {
    for why in [Why::Aged, Why::Named, Why::ScratchReapable, Why::Fresh] {
        for ours in [false, true] {
            assert_eq!(
                abandon_plan(Entry::Base { ours }, why),
                Reap::Leave,
                "{why:?}"
            );
        }
        assert_eq!(abandon_plan(Entry::Retired, why), Reap::Leave);
    }
    // And no write changes a Base but Retire.
    for op in ALL_OPS {
        for ours in [false, true] {
            let p = write_plan(op, Some(Entry::Base { ours }));
            assert!(
                op == Op::Retire && p == Plan::PutIf || p != Plan::PutIf && p != Plan::Create,
                "{op:?} {p:?}"
            );
        }
    }
}

/// Stage and Live write only over the claim they read (ours, and staged for Live); over no entry or another kind they refuse. Red under
/// `mut_stage_unconditioned`: a promoter whose claim was taken writes nothing.
#[test]
fn a_stalled_promoter_writes_nothing() {
    for e in [
        None,
        Some(Entry::Abandoning),
        Some(Entry::Retired),
        Some(Entry::Base { ours: true }),
    ] {
        assert_eq!(write_plan(Op::Stage, e), Plan::Refuse, "{e:?}");
        assert_eq!(write_plan(Op::Live, e), Plan::Refuse, "{e:?}");
    }
    assert_eq!(
        write_plan(
            Op::Stage,
            Some(Entry::Promoting {
                ours: false,
                staged: false
            })
        ),
        Plan::Refuse
    );
    assert_eq!(
        write_plan(
            Op::Live,
            Some(Entry::Promoting {
                ours: true,
                staged: false
            })
        ),
        Plan::Refuse
    );
    assert_eq!(
        write_plan(
            Op::Stage,
            Some(Entry::Promoting {
                ours: true,
                staged: false
            })
        ),
        Plan::PutIf
    );
    assert_eq!(
        write_plan(
            Op::Live,
            Some(Entry::Promoting {
                ours: true,
                staged: true
            })
        ),
        Plan::PutIf
    );
}

/// A claim over another writer's Promoting is refused (a promote meeting a bless claim answers 409); over our own it adopts. Red under
/// `mut_promote_over_claim`.
#[test]
fn a_claim_never_adopts_a_foreign_claim() {
    for staged in [false, true] {
        assert_eq!(
            write_plan(
                Op::Claim,
                Some(Entry::Promoting {
                    ours: false,
                    staged
                })
            ),
            Plan::Refuse
        );
        assert_eq!(
            write_plan(Op::Claim, Some(Entry::Promoting { ours: true, staged })),
            Plan::Adopt
        );
    }
    assert_eq!(write_plan(Op::Claim, None), Plan::Create);
    assert_eq!(
        write_plan(Op::Claim, Some(Entry::Base { ours: true })),
        Plan::AlreadyThere
    );
    assert_eq!(
        write_plan(Op::Claim, Some(Entry::Base { ours: false })),
        Plan::Refuse
    );
    assert_eq!(write_plan(Op::Claim, Some(Entry::Retired)), Plan::Refuse);
    assert_eq!(write_plan(Op::Claim, Some(Entry::Abandoning)), Plan::Refuse);
}

/// Only an Abandoning entry is deleted; an expired claim is abandoned first. Liveness: aged, named and reapable claims are abandoned, a fresh one
/// is left.
#[test]
fn the_reaper_abandons_then_deletes_only_a_claim() {
    for e in entries() {
        let r = abandon_plan(e, Why::Aged);
        assert_eq!(r == Reap::Delete, e == Entry::Abandoning, "{e:?}");
    }
    assert_eq!(
        abandon_plan(
            Entry::Promoting {
                ours: false,
                staged: true
            },
            why(PROMOTE_REAP_MS, false, false)
        ),
        Reap::Abandon
    );
    assert_eq!(
        abandon_plan(
            Entry::Promoting {
                ours: false,
                staged: false
            },
            why(PROMOTE_REAP_MS - 1, false, false)
        ),
        Reap::Leave
    );
    assert_eq!(
        abandon_plan(
            Entry::Promoting {
                ours: false,
                staged: false
            },
            why(0, true, false)
        ),
        Reap::Abandon
    );
    assert_eq!(
        abandon_plan(
            Entry::Promoting {
                ours: false,
                staged: false
            },
            why(0, false, true)
        ),
        Reap::Abandon
    );
}

/// A fork reads only a Base.
#[test]
fn a_fork_reads_only_a_base() {
    assert!(!serves_fork(None));
    for e in entries() {
        assert_eq!(
            serves_fork(Some(e)),
            matches!(e, Entry::Base { .. }),
            "{e:?}"
        );
    }
}
