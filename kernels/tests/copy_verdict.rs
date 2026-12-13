//! `glidefs_kernels::copy_verdict` as the fork, tag fork, promote and cut call it. Each test is red under the mutant it names.

use glidefs_kernels::copy_verdict::*;

const INC: u128 = 7;

fn live() -> SourceRead {
    SourceRead {
        s_inc: INC,
        s: SObs::Present {
            sameness: Sameness::Same,
        },
        tomb: false,
        head: Head::Present {
            inc: INC,
            purging: false,
        },
    }
}

#[test]
fn a_source_that_still_names_commits_on_every_use_and_phase() {
    for via in [Via::Snapshot, Via::Tag, Via::Promote] {
        for phase in [Phase::First, Phase::Recheck] {
            assert_eq!(copy_verdict(via, phase, live()), Verdict::Commit);
        }
    }
}

/// `mut_g3_no_recheck`: a recheck that finds the source changed or gone refuses.
#[test]
fn a_recheck_refuses_a_changed_or_gone_source() {
    let changed = SourceRead {
        s: SObs::Present {
            sameness: Sameness::Differs,
        },
        ..live()
    };
    let unknown = SourceRead {
        s: SObs::Present {
            sameness: Sameness::Unknown,
        },
        ..live()
    };
    let gone = SourceRead {
        s: SObs::Absent,
        ..live()
    };
    assert_eq!(
        copy_verdict(Via::Snapshot, Phase::Recheck, changed),
        Verdict::Refuse(Why::SourceChanged)
    );
    assert_eq!(
        copy_verdict(Via::Snapshot, Phase::Recheck, unknown),
        Verdict::Refuse(Why::SourceChanged)
    );
    assert_eq!(
        copy_verdict(Via::Snapshot, Phase::Recheck, gone),
        Verdict::Refuse(Why::SourceGone)
    );
    // Liveness: the first read of the same source commits.
    assert_eq!(
        copy_verdict(Via::Snapshot, Phase::First, changed),
        Verdict::Commit
    );
}

/// `mut_unknown_version_is_same`: a source whose recheck HEAD carries no ETag (`Some(None)`), or whose first read had none, is `Unknown` and the
/// recheck refuses; the same version commits.
#[test]
fn a_fork_source_without_an_etag_refuses() {
    use glidefs_kernels::copy_verdict::{SourceHead, fork_source_read};
    let live = SourceHead::Present {
        inc: 7,
        purging: false,
    };
    let v = |r| copy_verdict(Via::Snapshot, Phase::Recheck, r);
    assert_eq!(
        v(fork_source_read(Some("v1"), &Some(None), live)),
        Verdict::Refuse(Why::SourceChanged)
    );
    assert_eq!(
        v(fork_source_read(None, &Some(Some("v1".into())), live)),
        Verdict::Refuse(Why::SourceChanged)
    );
    assert_eq!(
        v(fork_source_read(Some("v1"), &Some(Some("v2".into())), live)),
        Verdict::Refuse(Why::SourceChanged)
    );
    assert_eq!(
        v(fork_source_read(Some("v1"), &None, live)),
        Verdict::Refuse(Why::SourceGone)
    );
    assert_eq!(
        v(fork_source_read(Some("v1"), &Some(Some("v1".into())), live)),
        Verdict::Commit
    );
}

/// `mut_fork_source_read_fabricated`: the source's head is read, not assumed. A Purging head refuses the fork (its packs are being deleted); another
/// reading of the same head commits; a wiped volume's snapshot (no head) is forkable (CE-9). The mutant ignores the head reply and commits all three.
#[test]
fn a_fork_source_read_carries_the_heads_reply() {
    use glidefs_kernels::copy_verdict::{SourceHead, fork_source_read};
    let same = Some(Some("v1".to_string()));
    let v = |h| {
        copy_verdict(
            Via::Snapshot,
            Phase::Recheck,
            fork_source_read(Some("v1"), &same, h),
        )
    };
    assert_eq!(
        v(SourceHead::Present {
            inc: 7,
            purging: true
        }),
        Verdict::Refuse(Why::HeadPurging)
    );
    assert_eq!(
        v(SourceHead::Present {
            inc: 7,
            purging: false
        }),
        Verdict::Commit
    );
    assert_eq!(v(SourceHead::Absent), Verdict::Commit);
}

/// `mut_promote_no_recheck`: a promote's recheck refuses a snapshot that was removed after the base PUT.
#[test]
fn a_promote_recheck_refuses_a_removed_snapshot() {
    let tombed = SourceRead {
        tomb: true,
        ..live()
    };
    assert_eq!(
        copy_verdict(Via::Promote, Phase::Recheck, tombed),
        Verdict::Refuse(Why::SourceTombed)
    );
    assert_eq!(
        copy_verdict(
            Via::Promote,
            Phase::Recheck,
            SourceRead {
                s: SObs::Absent,
                ..live()
            }
        ),
        Verdict::Refuse(Why::SourceGone)
    );
}

/// `mut_tag_fork_skips_recheck`: a fork from a tag rechecks as a fork of its snapshot does.
#[test]
fn a_tag_fork_recheck_refuses_a_removed_snapshot() {
    let tombed = SourceRead {
        tomb: true,
        ..live()
    };
    assert_eq!(
        copy_verdict(Via::Tag, Phase::Recheck, tombed),
        Verdict::Refuse(Why::SourceTombed)
    );
    assert_eq!(
        copy_verdict(
            Via::Tag,
            Phase::Recheck,
            SourceRead {
                s: SObs::Absent,
                ..live()
            }
        ),
        Verdict::Refuse(Why::SourceGone)
    );
}

/// `mut_fork_ignores_tomb`.
#[test]
fn a_tombed_snapshot_is_not_forked() {
    for phase in [Phase::First, Phase::Recheck] {
        assert_eq!(
            copy_verdict(
                Via::Snapshot,
                phase,
                SourceRead {
                    tomb: true,
                    ..live()
                }
            ),
            Verdict::Refuse(Why::SourceTombed)
        );
    }
}

/// `mut_fork_ignores_inc_tomb`: no head and the incarnation tomb present: the volume was purged.
#[test]
fn a_purged_volumes_snapshot_is_not_forked() {
    let r = SourceRead {
        head: Head::Absent { inc_tomb: true },
        ..live()
    };
    for phase in [Phase::First, Phase::Recheck] {
        assert_eq!(
            copy_verdict(Via::Snapshot, phase, r),
            Verdict::Refuse(Why::IncTombed)
        );
    }
}

/// `mut_fork_recheck_ignores_source_head`: a head of another incarnation, or Purging, at the recheck.
#[test]
fn a_recheck_refuses_a_source_whose_head_is_another_incarnation_or_purging() {
    let other = SourceRead {
        head: Head::Present {
            inc: INC + 1,
            purging: false,
        },
        ..live()
    };
    let purging = SourceRead {
        head: Head::Present {
            inc: INC,
            purging: true,
        },
        ..live()
    };
    assert_eq!(
        copy_verdict(Via::Snapshot, Phase::Recheck, other),
        Verdict::Refuse(Why::HeadOfAnotherInc)
    );
    assert_eq!(
        copy_verdict(Via::Snapshot, Phase::Recheck, purging),
        Verdict::Refuse(Why::HeadPurging)
    );
    assert_eq!(
        copy_verdict(Via::Snapshot, Phase::First, other),
        Verdict::Refuse(Why::HeadOfAnotherInc)
    );
    assert!(tombed(INC, other.head) && tombed(INC, purging.head) && !tombed(INC, live().head));
}

/// `mut_absent_head_refuses_fork` (liveness, CE-9, D24): a wiped volume's snapshot stays forkable.
#[test]
fn a_wiped_volumes_snapshot_is_forkable() {
    let r = SourceRead {
        head: Head::Absent { inc_tomb: false },
        ..live()
    };
    for phase in [Phase::First, Phase::Recheck] {
        assert_eq!(copy_verdict(Via::Snapshot, phase, r), Verdict::Commit);
    }
    assert!(!tombed(INC, r.head));
}

fn cut() -> CutCommit {
    CutCommit {
        inc: INC,
        published: 5,
        man: 11,
        ver: 3,
    }
}
fn head(published: u64, man: u128, ver: u64) -> CutHead {
    CutHead::Present {
        inc: INC,
        purging: false,
        published,
        man,
        ver,
    }
}

/// `mut_cut_reports_without_recheck`.
#[test]
fn a_cut_whose_head_moved_or_went_is_refused() {
    assert_eq!(cut_recheck(cut(), head(5, 11, 3)), Verdict::Commit);
    assert_eq!(
        cut_recheck(cut(), head(6, 11, 4)),
        Verdict::Refuse(Why::CutHeadMoved)
    );
    assert_eq!(
        cut_recheck(cut(), head(5, 12, 4)),
        Verdict::Refuse(Why::CutHeadMoved)
    );
    assert_eq!(
        cut_recheck(cut(), CutHead::Absent),
        Verdict::Refuse(Why::CutHeadGone)
    );
    assert_eq!(
        cut_recheck(
            cut(),
            CutHead::Present {
                inc: INC + 1,
                purging: false,
                published: 5,
                man: 11,
                ver: 3
            }
        ),
        Verdict::Refuse(Why::HeadOfAnotherInc)
    );
    assert_eq!(
        cut_recheck(
            cut(),
            CutHead::Present {
                inc: INC,
                purging: true,
                published: 5,
                man: 11,
                ver: 3
            }
        ),
        Verdict::Refuse(Why::HeadPurging)
    );
}

/// `mut_cut_recheck_on_ver` (liveness, D22): a promote flag or a resize moves the head's version, not the published count or the manifest.
#[test]
fn a_cut_whose_head_moved_only_in_version_commits() {
    assert_eq!(cut_recheck(cut(), head(5, 11, 4)), Verdict::Commit);
    assert_eq!(cut_recheck(cut(), head(5, 11, 99)), Verdict::Commit);
}

#[test]
fn a_version_is_the_same_only_when_both_are_known_and_equal() {
    assert_eq!(sameness(Some(b"a"), Some(b"a")), Sameness::Same);
    assert_eq!(sameness(Some(b"a"), Some(b"b")), Sameness::Differs);
    assert_eq!(sameness(Some(b"a"), Some(b"ab")), Sameness::Differs);
    assert_eq!(sameness(None, None), Sameness::Unknown);
    assert_eq!(sameness(Some(b"a"), None), Sameness::Unknown);
}

/// Liveness of every refusal (`lemma_a_source_gone_*` ... `lemma_a_inc_tombed_*`): each refuses with exactly its own reason when it is the only fault, and the read with
/// that fault cured commits. Red under the mutant that ignores that fault (`mut_fork_ignores_tomb`, `mut_fork_ignores_inc_tomb`, `mut_g3_no_recheck`) and under
/// `mut_absent_head_refuses_fork`.
#[test]
fn every_refusal_is_exactly_its_cause_and_its_cure_commits() {
    for via in [Via::Snapshot, Via::Tag, Via::Promote] {
        for phase in [Phase::First, Phase::Recheck] {
            let gone = SourceRead {
                s: SObs::Absent,
                ..live()
            };
            assert_eq!(
                copy_verdict(via, phase, gone),
                Verdict::Refuse(Why::SourceGone)
            );
            assert_eq!(
                copy_verdict(
                    via,
                    phase,
                    SourceRead {
                        s: live().s,
                        ..gone
                    }
                ),
                Verdict::Commit
            );

            let tomb = SourceRead {
                tomb: true,
                ..live()
            };
            assert_eq!(
                copy_verdict(via, phase, tomb),
                Verdict::Refuse(Why::SourceTombed)
            );
            assert_eq!(
                copy_verdict(
                    via,
                    phase,
                    SourceRead {
                        tomb: false,
                        ..tomb
                    }
                ),
                Verdict::Commit
            );

            for purging in [false, true] {
                let other = SourceRead {
                    head: Head::Present {
                        inc: INC + 1,
                        purging,
                    },
                    ..live()
                };
                assert_eq!(
                    copy_verdict(via, phase, other),
                    Verdict::Refuse(Why::HeadOfAnotherInc)
                );
                assert_eq!(
                    copy_verdict(
                        via,
                        phase,
                        SourceRead {
                            head: live().head,
                            ..other
                        }
                    ),
                    Verdict::Commit
                );
            }

            let purging = SourceRead {
                head: Head::Present {
                    inc: INC,
                    purging: true,
                },
                ..live()
            };
            assert_eq!(
                copy_verdict(via, phase, purging),
                Verdict::Refuse(Why::HeadPurging)
            );
            assert_eq!(
                copy_verdict(
                    via,
                    phase,
                    SourceRead {
                        head: live().head,
                        ..purging
                    }
                ),
                Verdict::Commit
            );

            let inc_tomb = SourceRead {
                head: Head::Absent { inc_tomb: true },
                ..live()
            };
            assert_eq!(
                copy_verdict(via, phase, inc_tomb),
                Verdict::Refuse(Why::IncTombed)
            );
            assert_eq!(
                copy_verdict(
                    via,
                    phase,
                    SourceRead {
                        head: Head::Absent { inc_tomb: false },
                        ..inc_tomb
                    }
                ),
                Verdict::Commit
            );
        }
    }
}

/// `lemma_a_cut_refusal_is_exactly_its_cause`: each cut refusal is its own cause and nothing else (`mut_cut_reports_without_recheck`).
#[test]
fn every_cut_refusal_is_exactly_its_cause() {
    let c = cut();
    let hs = [
        CutHead::Absent,
        head(5, 11, 3),
        head(9, 11, 3),
        CutHead::Present {
            inc: INC + 1,
            purging: true,
            published: 5,
            man: 11,
            ver: 3,
        },
        CutHead::Present {
            inc: INC,
            purging: true,
            published: 5,
            man: 11,
            ver: 3,
        },
    ];
    for h in hs {
        let v = cut_recheck(c, h);
        assert_eq!(
            v == Verdict::Refuse(Why::CutHeadGone),
            matches!(h, CutHead::Absent)
        );
        assert_eq!(
            v == Verdict::Refuse(Why::HeadOfAnotherInc),
            matches!(h, CutHead::Present { inc, .. } if inc != INC)
        );
        assert_eq!(
            v == Verdict::Refuse(Why::HeadPurging),
            matches!(h, CutHead::Present { inc, purging: true, .. } if inc == INC)
        );
    }
}
