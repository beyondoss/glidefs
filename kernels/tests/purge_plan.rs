//! K8 (`purge_plan::start`, `step`): design v5.1 s8, F4. A step machine over a tiny store, driven by the real kernel. Red under
//! `mut_head_deleted_first`, `mut_head_deleted_before_inc_tomb`, `mut_purge_absent_creates_head`, `mut_fast_path_with_cut_hw`,
//! `mut_purge_plan_ignores_inc`, `mut_ix_deleted_by_cut_hw_range` and `mut_discard_before_accept`.
use glidefs_kernels::purge_plan::{HeadRead, ImageEntry, Next, Obs, PURGING, Plan, Req, Source, accepted, purge_reaches, admit_from, markers_swept, start, step};

const INC: u128 = 9;

#[derive(Clone, Debug, Default)]
struct Store {
    head: Option<HeadRead>,
    tomb: bool,
    ix: bool,
    so: bool,
    /// The name-keyed image-index slot: the incarnation that promoted the entry, and its version.
    image: Option<(u128, u64)>,
    log: Vec<Next>,
}

impl Store {
    fn reply(&mut self, n: Next) -> Obs {
        self.log.push(n);
        match n {
            Next::ReadHead => Obs::Head(self.head),
            Next::Claim { inc, ver } => match self.head {
                Some(h) if h.inc == inc && h.ver == ver && h.tok != PURGING => {
                    self.head = Some(HeadRead { tok: PURGING, ver: ver + 1, ..h });
                    Obs::Applied(ver + 1)
                }
                _ => Obs::Moved,
            },
            Next::PutIncTomb { .. } => {
                self.tomb = true;
                Obs::Ok
            }
            Next::DeleteIx { .. } | Next::DeleteIxRange { .. } => {
                self.ix = true;
                Obs::Ok
            }
            Next::DeleteSo { .. } => {
                self.so = true;
                Obs::Ok
            }
            Next::ReadImage => Obs::Image(self.image.map(|(inc, tag)| ImageEntry { names: Some(inc), tag })),
            Next::DeleteImageIf { tag, .. } => match self.image {
                Some((_, t)) if t == tag => {
                    self.image = None;
                    Obs::Ok
                }
                _ => Obs::Moved,
            },
            Next::DeleteHead { inc, ver } => match self.head {
                Some(h) if h.inc == inc && h.ver == ver => {
                    // The slow head delete waits on every item; the fast one (an uncut, unindexed head) on none.
                    if h.cut_hw > 0 || h.indexed {
                        assert!(self.tomb, "the head was deleted before the incarnation tomb: {:?}", self.log);
                        assert!(self.ix && self.so && self.image.is_none_or(|(inc, _)| inc != INC), "the head was deleted before every item: {:?}", self.log);
                    }
                    self.head = None;
                    Obs::Ok
                }
                _ => Obs::Moved,
            },
            Next::Done | Next::AlreadyGone | Next::AnothersHead | Next::Stale | Next::Failed => Obs::Ok,
        }
    }
}

/// Run a purge to its terminal request against `store`, failing on a runaway.
fn run(store: &mut Store, req: Req) -> Next {
    let (mut plan, mut next): (Plan, Next) = start(req);
    for _ in 0..40 {
        match next {
            Next::Done | Next::AlreadyGone | Next::AnothersHead | Next::Stale | Next::Failed => return next,
            _ => {}
        }
        let obs = store.reply(next);
        (plan, next) = step(plan, obs);
    }
    panic!("a purge did not end: {:?}", store.log);
}

fn head(tok: u128, cut_hw: u64, indexed: bool) -> HeadRead {
    HeadRead { inc: INC, tok, ver: 4, cut_hw, indexed }
}

fn req() -> Req {
    Req { inc: INC, token: 7 }
}

#[test]
fn a_fast_purge_deletes_an_uncut_head_with_one_request_and_no_tomb() {
    let mut s = Store { head: Some(head(5, 0, false)), ..Default::default() };
    assert_eq!(run(&mut s, req()), Next::Done);
    assert!(s.head.is_none() && !s.tomb);
    assert_eq!(s.log.len(), 2, "read, delete: {:?}", s.log);
}

/// `mut_fast_path_with_cut_hw`: a head that was cut (snapshots may exist) is purged on the slow path, with the incarnation tomb.
#[test]
fn a_cut_volume_takes_the_slow_path() {
    let mut s = Store { head: Some(head(5, 3, false)), ..Default::default() };
    assert_eq!(run(&mut s, req()), Next::Done);
    assert!(s.head.is_none() && s.tomb && s.ix && s.so);
    let mut s = Store { head: Some(head(5, 0, true)), image: Some((INC, 11)), ..Default::default() };
    assert_eq!(run(&mut s, req()), Next::Done);
    assert!(s.tomb && s.image.is_none(), "an indexed volume loses its image entry too");
}

/// `mut_head_deleted_first`, `mut_head_deleted_before_inc_tomb`: the order is claim, tomb, ix, so, (image), head last.
#[test]
fn a_slow_purge_deletes_the_head_last() {
    let mut s = Store { head: Some(head(5, 3, true)), image: Some((INC, 11)), ..Default::default() };
    assert_eq!(run(&mut s, req()), Next::Done);
    let want = [
        Next::ReadHead,
        Next::Claim { inc: INC, ver: 4 },
        Next::PutIncTomb { inc: INC },
        Next::DeleteIx { inc: INC },
        Next::DeleteSo { inc: INC },
        Next::ReadImage,
        Next::DeleteImageIf { inc: INC, tag: 11 },
        Next::DeleteHead { inc: INC, ver: 5 },
        Next::Done,
    ];
    assert_eq!(&s.log[..want.len() - 1], &want[..want.len() - 1]);
}

#[test]
fn a_slow_purge_puts_the_inc_tomb_before_the_head_delete() {
    let mut s = Store { head: Some(head(5, 3, false)), ..Default::default() };
    run(&mut s, req());
    let tomb = s.log.iter().position(|n| matches!(n, Next::PutIncTomb { .. })).expect("the slow path puts the inc tomb");
    let del = s.log.iter().position(|n| matches!(n, Next::DeleteHead { .. })).unwrap();
    assert!(tomb < del);
}

/// `mut_purge_absent_creates_head`, `mut_purge_plan_ignores_inc`: nothing is written for an absent head or another incarnation's.
#[test]
fn a_purge_of_an_absent_head_or_another_incarnation_writes_nothing() {
    let mut s = Store::default();
    assert_eq!(run(&mut s, req()), Next::AlreadyGone);
    assert_eq!(s.log, vec![Next::ReadHead], "only the read");
    let other = HeadRead { inc: INC + 1, ..head(5, 3, false) };
    let mut s = Store { head: Some(other), ..Default::default() };
    assert_eq!(run(&mut s, req()), Next::AnothersHead);
    assert_eq!(s.head, Some(other), "the other incarnation is untouched");
    assert_eq!(s.log, vec![Next::ReadHead]);
}

/// A stale token writes nothing, and is admitted once it catches up.
#[test]
fn a_stale_token_is_refused_then_admitted() {
    let mut s = Store { head: Some(head(9, 3, false)), ..Default::default() };
    assert_eq!(run(&mut s, Req { inc: INC, token: 8 }), Next::Stale);
    assert_eq!(s.log, vec![Next::ReadHead]);
    assert_eq!(run(&mut s, Req { inc: INC, token: 9 }), Next::Done);
}

/// A crash anywhere in a slow purge leaves a Purging head, and the retry (any token) resumes at the tomb and completes.
#[test]
fn a_crashed_purge_resumes_from_the_purging_head() {
    let mut s = Store { head: Some(head(5, 3, false)), ..Default::default() };
    let (mut plan, mut next) = start(req());
    // Crash after the claim landed and the tomb PUT was issued.
    for _ in 0..3 {
        let obs = s.reply(next);
        (plan, next) = step(plan, obs);
    }
    let _ = (plan, next);
    assert_eq!(s.head.map(|h| h.tok), Some(PURGING));
    s.log.clear();
    assert_eq!(run(&mut s, Req { inc: INC, token: 1 }), Next::Done);
    assert_eq!(s.log[1], Next::PutIncTomb { inc: INC }, "resume at the tomb: {:?}", s.log);
    assert!(s.head.is_none() && s.tomb && s.ix && s.so);
}

/// An error ends the attempt loudly and the retry starts at admission; an unexpected reply never falls through to Done.
#[test]
fn a_failure_ends_the_attempt_and_restarts_at_admission() {
    let (plan, _) = start(req());
    let (plan, _) = step(plan, Obs::Head(Some(head(5, 3, false))));
    let (plan, next) = step(plan, Obs::Err);
    assert_eq!(next, Next::Failed);
    let (_, next) = step(plan, Obs::Head(None));
    assert_eq!(next, Next::AlreadyGone, "the retry re-reads");
    let (plan, _) = start(req());
    let (_, next) = step(plan, Obs::Ok);
    assert_eq!(next, Next::Failed);
}

/// `mut_ix_deleted_by_cut_hw_range`: the index entries go by LIST of the incarnation's prefix.
#[test]
fn the_index_is_deleted_by_list() {
    let mut s = Store { head: Some(head(5, 1_000_000, false)), ..Default::default() };
    run(&mut s, req());
    assert!(s.log.contains(&Next::DeleteIx { inc: INC }));
    assert!(!s.log.iter().any(|n| matches!(n, Next::DeleteIxRange { .. })));
}

/// `mut_image_delete_ignores_inc`: the image entry is keyed by name only. A purge of INC whose index entry now names a re-created incarnation
/// leaves it alone: the purge reads the entry, sees another incarnation, and deletes nothing.
#[test]
fn a_stalled_purge_does_not_delete_a_recreated_incarnations_image_entry() {
    let mut s = Store { head: Some(head(5, 0, true)), image: Some((INC + 1, 12)), ..Default::default() };
    assert_eq!(run(&mut s, req()), Next::Done);
    assert_eq!(s.image, Some((INC + 1, 12)), "the entry of the re-created incarnation stands: {:?}", s.log);
    assert!(!s.log.iter().any(|n| matches!(n, Next::DeleteImageIf { .. })));
}

/// A conditional delete whose entry moved (a re-promote under a new version) re-reads rather than deleting the new entry.
#[test]
fn a_moved_image_entry_is_re_read_not_deleted() {
    let (plan, _) = start(req());
    let (plan, _) = step(plan, Obs::Head(Some(head(PURGING, 3, true))));
    let (plan, _) = step(plan, Obs::Ok);
    let (plan, _) = step(plan, Obs::Ok);
    let (plan, next) = step(plan, Obs::Ok);
    assert_eq!(next, Next::ReadImage);
    let (plan, next) = step(plan, Obs::Image(Some(ImageEntry { names: Some(INC), tag: 3 })));
    assert_eq!(next, Next::DeleteImageIf { inc: INC, tag: 3 });
    let (_, next) = step(plan, Obs::Moved);
    assert_eq!(next, Next::ReadImage);
}

/// `mut_held_version_dropped`: a held head is deleted at the version held, never another: the fast purge of a held head is ONE request (the
/// conditional delete), with no `ReadHead`.
#[test]
fn a_held_head_is_deleted_at_the_version_held() {
    let h = head(5, 0, false);
    let (_, next) = admit_from(req(), Source::Held(h));
    assert_eq!(next, Next::DeleteHead { inc: INC, ver: h.ver });
    // The same head read from the store admits the same request.
    assert_eq!(admit_from(req(), Source::Read(Some(h))).1, next);
    // A cut head held takes the slow path, claimed at the version held.
    let cut = head(5, 3, false);
    assert_eq!(admit_from(req(), Source::Held(cut)).1, Next::Claim { inc: INC, ver: cut.ver });
}

/// The liveness partner: a head of this incarnation, admitted by the token, is never turned away from either source; an absent head or another
/// incarnation's writes nothing.
#[test]
fn an_admitted_held_head_is_never_turned_away() {
    for h in [head(5, 0, false), head(7, 0, false), head(PURGING, 3, true), head(5, 9, true)] {
        for src in [Source::Held(h), Source::Read(Some(h))] {
            let n = admit_from(req(), src).1;
            assert!(!matches!(n, Next::Failed | Next::Stale | Next::AlreadyGone | Next::AnothersHead), "{n:?}");
        }
    }
    assert_eq!(admit_from(req(), Source::Read(None)).1, Next::AlreadyGone);
    assert_eq!(admit_from(req(), Source::Held(HeadRead { inc: INC + 1, ..head(5, 0, false) })).1, Next::AnothersHead);
}

/// A marker under `so/` is licensed only for a head whose purge lists `so/`; a never-cut head's purge is one DELETE of the head. Red under
/// `mut_marker_before_any_cut`.
#[test]
fn a_marker_is_licensed_only_where_the_purge_lists_the_markers() {
    assert!(markers_swept(0).is_none(), "a never-cut head's purge leaves every marker");
    for cut_hw in [1, u64::MAX] {
        assert!(markers_swept(cut_hw).is_some(), "cut_hw {cut_hw}");
        let mut store = Store { head: Some(HeadRead { inc: INC, tok: 1, ver: 1, cut_hw, indexed: false }), ..Store::default() };
        assert_eq!(run(&mut store, Req { inc: INC, token: 1 }), Next::Done);
        assert!(store.so, "cut_hw {cut_hw}: the purge did not list the markers");
    }
}

/// The local files go only once the head accepted: not while its write is outstanding, never on a refusal, and always once it has.
#[test]
fn a_discard_waits_for_the_heads_answer() {
    let head = |tok, cut_hw| HeadRead { inc: INC, tok, ver: 1, cut_hw, indexed: false };
    let req = Req { inc: INC, token: 5 };
    for h in [head(5, 0), head(5, 3)] {
        let (plan, next) = admit_from(req, Source::Read(Some(h)));
        assert!(accepted(&next, None, INC).is_none(), "{next:?} is still to be answered");
        for refused in [Obs::Moved, Obs::Err] {
            assert!(accepted(&step(plan, refused).1, None, INC).is_none(), "{next:?} answered {refused:?}");
        }
        let granted = if h.cut_hw == 0 { Obs::Ok } else { Obs::Applied(2) };
        assert!(accepted(&step(plan, granted).1, None, INC).is_some(), "{next:?} landed");
    }
    assert!(accepted(&admit_from(req, Source::Read(Some(head(6, 0)))).1, None, INC).is_none(), "a newer token");
    assert!(accepted(&admit_from(req, Source::Read(Some(head(PURGING, 3)))).1, None, INC).is_some(), "already claimed");
    assert!(accepted(&admit_from(req, Source::Read(None)).1, None, INC).is_some(), "no head");
}

/// Another incarnation's head lets only the purged incarnation's own files go. Red under `mut_discard_anothers_files`, `mut_purge_reaches_any_inc`.
#[test]
fn a_purge_takes_nothing_of_another_incarnation() {
    let other = HeadRead { inc: INC + 1, ..head(5, 0, false) };
    let (_, next) = admit_from(req(), Source::Read(Some(other)));
    assert!(accepted(&next, None, INC).is_none(), "the files may be the successor's");
    assert!(accepted(&next, Some(INC), INC).is_some(), "the purged incarnation's own");
    assert!(!purge_reaches(Some(INC + 1), Some(INC)));
    assert!(purge_reaches(Some(INC), Some(INC)) && purge_reaches(None, Some(INC)) && purge_reaches(Some(INC), None));
}
