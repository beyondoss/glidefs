//! `glidefs_kernels::create_kernel` as the create, the fork and the attach of a head call it. Each test is red under the mutant it names.

use glidefs_kernels::copy_verdict::{Head, SObs, Sameness, SourceRead, Why};
use glidefs_kernels::create_kernel::*;

const INC: u128 = 9;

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
fn changed() -> SourceRead {
    SourceRead {
        s: SObs::Present {
            sameness: Sameness::Differs,
        },
        ..live()
    }
}
fn creating(req: Req, inc: u128) -> HeadView {
    HeadView {
        inc,
        life: HLife::Creating,
        req,
    }
}

/// A snapshot or tag create walks read, put, recheck, live; a blank or base create puts and goes live.
#[test]
fn a_create_goes_live_after_its_steps() {
    for req in [Req::Snapshot, Req::Tag] {
        assert_eq!(
            step(req, Ph::Start, Ev::Start),
            (Ph::Start, Act::ReadSource)
        );
        assert_eq!(
            step(req, Ph::Start, Ev::First(live())),
            (Ph::Start, Act::PutCreate)
        );
        let (ph, act) = step(req, Ph::Start, Ev::Put(Put::Created));
        assert_eq!(act, Act::ReadRecheck);
        let (ph, act) = step(req, ph, Ev::Recheck(live()));
        assert_eq!(act, Act::GoLive);
        assert_eq!(step(req, ph, Ev::LiveDone), (Ph::Live, Act::Done));
    }
    for req in [Req::Blank, Req::Base] {
        assert_eq!(step(req, Ph::Start, Ev::Start), (Ph::Start, Act::PutCreate));
        assert_eq!(step(req, Ph::Start, Ev::Put(Put::Created)).1, Act::GoLive);
    }
}

/// `mut_child_live_before_recheck`: a Creating child of a snapshot is not made Live before its recheck.
#[test]
fn a_snapshot_child_is_not_live_before_its_recheck() {
    for req in [Req::Snapshot, Req::Tag] {
        let (ph, act) = step(req, Ph::Start, Ev::Put(Put::Created));
        assert_eq!(act, Act::ReadRecheck);
        // A CAS-landed report before the recheck changes nothing.
        assert_eq!(step(req, ph, Ev::LiveDone).1, Act::Stay);
        // A refused recheck rolls back and never goes live.
        let (ph, act) = step(req, ph, Ev::Recheck(changed()));
        assert_eq!(act, Act::Rollback(Why::SourceChanged));
        assert_eq!(step(req, ph, Ev::LiveDone).1, Act::Stay);
    }
}

#[test]
fn a_source_that_refuses_before_the_put_writes_nothing() {
    let tombed = SourceRead {
        tomb: true,
        ..live()
    };
    assert_eq!(
        step(Req::Snapshot, Ph::Start, Ev::First(tombed)),
        (Ph::Start, Act::Refuse(Why::SourceTombed))
    );
    assert_eq!(
        step(Req::Snapshot, Ph::Start, Ev::Put(Put::Exists)),
        (Ph::Start, Act::Adopt)
    );
}

/// `mut_attach_serves_creating`: only a Live head is served.
#[test]
fn a_creating_head_is_never_served() {
    for req in [Req::Blank, Req::Base, Req::Snapshot, Req::Tag] {
        for read in [None, Some(live()), Some(changed())] {
            assert_ne!(creating_on_attach(creating(req, INC), read), Attach::Serve);
        }
    }
    assert_eq!(
        creating_on_attach(
            HeadView {
                inc: INC,
                life: HLife::Live,
                req: Req::Snapshot
            },
            None
        ),
        Attach::Serve
    );
    assert_eq!(
        creating_on_attach(
            HeadView {
                inc: INC,
                life: HLife::Purging,
                req: Req::Snapshot
            },
            None
        ),
        Attach::Gone
    );
}

/// The attach path completes or rolls back a Creating head by the same recheck.
#[test]
fn a_creating_head_is_completed_or_rolled_back_by_the_recheck() {
    assert_eq!(
        creating_on_attach(creating(Req::Snapshot, INC), None),
        Attach::NeedSource
    );
    assert_eq!(
        creating_on_attach(creating(Req::Snapshot, INC), Some(live())),
        Attach::Complete
    );
    assert_eq!(
        creating_on_attach(creating(Req::Tag, INC), Some(changed())),
        Attach::Rollback(Why::SourceChanged)
    );
    assert_eq!(
        creating_on_attach(creating(Req::Base, INC), None),
        Attach::Complete
    );
    assert_eq!(
        creating_on_attach(creating(Req::Blank, INC), None),
        Attach::Complete
    );
}

/// `mut_rollback_ignores_inc`: the conditional delete is of the incarnation this attempt minted, and only while it is Creating.
#[test]
fn a_rollback_deletes_only_its_own_creating_head() {
    assert_eq!(
        rollback_plan(Some(creating(Req::Snapshot, INC)), INC),
        Rb::Delete
    );
    assert_eq!(
        rollback_plan(Some(creating(Req::Snapshot, INC + 1)), INC),
        Rb::Keep
    );
    assert_eq!(
        rollback_plan(
            Some(HeadView {
                inc: INC,
                life: HLife::Live,
                req: Req::Snapshot
            }),
            INC
        ),
        Rb::Keep
    );
    assert_eq!(
        rollback_plan(
            Some(HeadView {
                inc: INC,
                life: HLife::Purging,
                req: Req::Snapshot
            }),
            INC
        ),
        Rb::Keep
    );
    assert_eq!(rollback_plan(None, INC), Rb::Keep);
}

/// `mut_create_retry_adopts_other`: a head at the name is the create's own only when it records the same definition and is not being purged.
#[test]
fn a_retry_adopts_only_a_head_with_its_own_definition() {
    use glidefs_kernels::create_kernel::{Retry, retry_of};
    assert_eq!(retry_of(HLife::Live, true), Retry::Own);
    assert_eq!(retry_of(HLife::Creating, true), Retry::Own);
    assert_eq!(
        retry_of(HLife::Live, false),
        Retry::Other,
        "another writer's volume is refused"
    );
    assert_eq!(retry_of(HLife::Creating, false), Retry::Other);
    assert_eq!(
        retry_of(HLife::Purging, true),
        Retry::Other,
        "a head being purged is not adopted"
    );
}
/// `mut_exists_retries_put` (liveness, `lemma_a_an_existing_head_is_adopted_and_decided`): a put that found a head at the name adopts it, and the head found is
/// decided: never put again, never left for want of a decision.
#[test]
fn a_head_at_the_name_is_adopted_and_decided() {
    for req in [Req::Blank, Req::Base, Req::Snapshot, Req::Tag] {
        assert_eq!(
            step(req, Ph::Start, Ev::Put(Put::Exists)),
            (Ph::Start, Act::Adopt)
        );
        for life in [HLife::Creating, HLife::Live, HLife::Purging] {
            let a = creating_on_attach(
                HeadView {
                    inc: INC,
                    life,
                    req,
                },
                Some(live()),
            );
            assert_ne!(a, Attach::NeedSource);
            match life {
                HLife::Creating => assert!(matches!(a, Attach::Complete | Attach::Rollback(_))),
                HLife::Live => assert_eq!(a, Attach::Serve),
                HLife::Purging => assert_eq!(a, Attach::Gone),
            }
        }
    }
}
