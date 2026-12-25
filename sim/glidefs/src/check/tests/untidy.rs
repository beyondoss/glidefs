//! The promises about what arrives late or twice, a closed owner tag and a request a handoff carries over: each legal story beside the one that
//! breaks it.
use super::H;
use crate::check::judge;
use crate::history::{Answer, Boot, DiskLeft, Page, Request, Token, What};
use crate::plan::{Control, Fault, Fill, Io, StepId};

const CREATE: Control = Control::Create { on: 0 };
const ATTACH: Control = Control::Attach { on: 0 };
const CUT: Control = Control::Snapshot;

fn legal(h: &H) {
    if let Err(v) = judge(&h.events) {
        panic!("{}/{}: {}", v.rule, v.kind, v.text);
    }
}

fn broken(h: &H, rule: &str, kind: &str) {
    match judge(&h.events) {
        Ok(()) => panic!("{rule}/{kind} passed"),
        Err(v) => assert_eq!(v.key(), (rule, kind), "{}", v.text),
    }
}

fn done(h: &mut H, op: Control, request: Request, generation: u64, answer: Answer) -> StepId {
    let s = h.request(0, 0, op, request, generation);
    if answer == Answer::TimedOut {
        h.push(What::Held { step: s, call: 0 });
    }
    h.answer(s, answer);
    s
}

/// The network delivers the call of `step` again, as its `call`th, and it is answered `answer`.
fn again(h: &mut H, step: StepId, call: u32, op: Control, request: Request, generation: u64, answer: Answer) {
    let (on, token) = (h.boot(0), Token { generation, lease: 0 });
    h.push(What::Late { step, call });
    h.push(What::Control { step, call, vol: 0, on, op, request, token });
    h.push(What::Answer { step, call, answer });
}

fn owned(h: &mut H, request: Request, cut: StepId, answer: Answer) -> StepId {
    let s = h.request(0, 0, CUT, request, 1);
    h.push(What::Owner { step: s, call: 0, cut });
    h.answer(s, answer);
    s
}

/// A created volume, a cut under a tag that was never answered, and the tag closed and listed empty.
fn closed_tag() -> (H, StepId) {
    let mut h = H::default();
    done(&mut h, CREATE, Request::Create, 1, Answer::Ok);
    let cut = h.request(0, 0, CUT, Request::Snapshot, 1);
    h.push(What::Owner { step: cut, call: 0, cut });
    h.push(What::Held { step: cut, call: 0 });
    h.answer(cut, Answer::TimedOut);
    owned(&mut h, Request::CloseOwner, cut, Answer::Ok);
    owned(&mut h, Request::ListOwned, cut, Answer::Listed(vec![]));
    (h, cut)
}

fn late_cut(h: &mut H, cut: StepId, answer: Answer) {
    let (on, token) = (h.boot(0), Token { generation: 1, lease: 0 });
    h.push(What::Late { step: cut, call: 9 });
    h.push(What::Control { step: cut, call: 9, vol: 0, on, op: CUT, request: Request::Snapshot, token });
    h.push(What::Owner { step: cut, call: 9, cut });
    h.push(What::Answer { step: cut, call: 9, answer });
}

#[test]
fn a_cut_that_arrives_under_a_closed_tag_cuts_nothing() {
    let (mut h, cut) = closed_tag();
    late_cut(&mut h, cut, Answer::Refused { status: 409, code: "owner_closed".into() });
    legal(&h);
    let (mut h, cut) = closed_tag();
    late_cut(&mut h, cut, Answer::Snapshot(7));
    broken(&h, "copies", "cut_under_closed_tag");
}

#[test]
fn a_closed_tags_listing_only_shrinks() {
    let (mut h, cut) = closed_tag();
    owned(&mut h, Request::ListOwned, cut, Answer::Listed(vec![7]));
    broken(&h, "copies", "cut_under_closed_tag");
}

#[test]
fn an_attach_delivered_after_a_newer_token_is_refused() {
    for (answer, ok) in [(Answer::Refused { status: 409, code: "fenced".into() }, true), (Answer::Ok, false)] {
        let mut h = H::default();
        done(&mut h, CREATE, Request::Create, 1, Answer::Ok);
        let old = done(&mut h, ATTACH, Request::Attach, 2, Answer::TimedOut);
        done(&mut h, ATTACH, Request::Attach, 3, Answer::Ok);
        again(&mut h, old, 9, ATTACH, Request::Attach, 2, answer);
        if ok { legal(&h) } else { broken(&h, "ownership", "attached_below_the_fence") }
    }
}

/// So does the process a handoff gave it to, and no other.
#[test]
fn an_attach_answered_again_after_a_handoff_claims_nothing() {
    for handed in [true, false] {
        let mut h = H::default();
        let old = done(&mut h, CREATE, Request::Create, 1, Answer::Ok);
        if handed {
            h.push(What::Fault { step: 90, fault: Fault::Handoff { node: 0 } });
        }
        h.down(0, DiskLeft::Whole);
        done(&mut h, ATTACH, Request::Attach, 2, Answer::Ok);
        again(&mut h, old, 9, CREATE, Request::Create, 1, Answer::Ok);
        if handed { legal(&h) } else { broken(&h, "ownership", "attached_below_the_fence") }
    }
}

/// A repeat answered while another node takes the volume with its loss accepted does not give it back: what the old holder is written then is lost.
#[test]
fn an_attach_answered_again_during_a_takeover_does_not_hold_the_volume() {
    let to_1 = Control::Takeover { to: 1, accept_loss: true };
    let mut h = H::default();
    let old = done(&mut h, CREATE, Request::Create, 1, Answer::Ok);
    let lost = h.request(1, 0, to_1, Request::Attach, 2);
    again(&mut h, old, 9, CREATE, Request::Create, 1, Answer::Ok);
    h.answer(lost, Answer::Refused { status: 409, code: "cache_lost".into() });
    let rollback = h.request(1, 0, to_1, Request::Rollback, 2);
    h.answer(rollback, Answer::Ok);
    let attach = h.request(1, 0, to_1, Request::Attach, 2);
    h.answer(attach, Answer::Ok);
    let write = h.send(0, 0, Io::Write { page: 3, pages: 1, fua: true, fill: Fill::Own });
    h.answer(write, Answer::Ok);
    let read = h.send(1, 0, Io::Read { page: 3, pages: 1 });
    h.answer(read, Answer::Pages(vec![Page::Zero]));
    legal(&h);
}

/// One already answered Ok: the process that serves the volume says so again from what it holds.
#[test]
fn an_attach_answered_again_claims_nothing() {
    let mut h = H::default();
    done(&mut h, CREATE, Request::Create, 1, Answer::Ok);
    let old = done(&mut h, ATTACH, Request::Attach, 1, Answer::Ok);
    done(&mut h, ATTACH, Request::Attach, 2, Answer::Ok);
    again(&mut h, old, 9, ATTACH, Request::Attach, 1, Answer::Ok);
    legal(&h);
}

#[test]
fn an_attach_delivered_after_a_purge_attaches_nothing() {
    for (answer, ok) in [(Answer::Refused { status: 404, code: "lineage_lost".into() }, true), (Answer::Ok, false)] {
        let mut h = H::default();
        done(&mut h, CREATE, Request::Create, 1, Answer::Ok);
        let attach = done(&mut h, ATTACH, Request::Attach, 1, Answer::Ok);
        done(&mut h, Control::Purge, Request::Purge, 1, Answer::Ok);
        again(&mut h, attach, 9, ATTACH, Request::Attach, 1, answer);
        if ok { legal(&h) } else { broken(&h, "data", "attached_a_purged_volume") }
    }
}

/// Seed 203934: another node purged the volume. The one that still serves it repeats its own answer from the head it holds and reads nothing; one
/// that has let go of it has nothing to repeat.
#[test]
fn an_attach_is_answered_again_by_a_node_that_did_not_see_the_purge() {
    let to = |to| Control::Takeover { to, accept_loss: true };
    for let_go in [false, true] {
        let mut h = H::default();
        done(&mut h, CREATE, Request::Create, 1, Answer::Ok);
        done(&mut h, Control::Detach, Request::Detach, 1, Answer::Ok);
        let attach = h.request(1, 0, to(1), Request::Attach, 2);
        h.answer(attach, Answer::Ok);
        if let_go {
            let detach = h.request(1, 0, Control::Detach, Request::Detach, 2);
            h.answer(detach, Answer::Ok);
        }
        done(&mut h, Control::Purge, Request::Purge, 2, Answer::Ok);
        h.push(What::Late { step: attach, call: 9 });
        let token = Token { generation: 2, lease: 0 };
        h.push(What::Control { step: attach, call: 9, vol: 0, on: h.boot(1), op: to(1), request: Request::Attach, token });
        h.push(What::Answer { step: attach, call: 9, answer: Answer::Ok });
        if let_go { broken(&h, "data", "attached_a_purged_volume") } else { legal(&h) }
    }
}

/// A purge of an earlier life, delivered again, is answered Ok and takes nothing of the new one: what was written there stays a promise.
#[test]
fn a_purge_delivered_again_leaves_the_name_made_since() {
    let mut h = H::default();
    done(&mut h, CREATE, Request::Create, 1, Answer::Ok);
    let purge = done(&mut h, Control::Purge, Request::Purge, 1, Answer::Ok);
    done(&mut h, CREATE, Request::Create, 2, Answer::Ok);
    let wrote = h.send(0, 0, Io::Write { page: 0, pages: 1, fua: false, fill: Default::default() });
    h.answer(wrote, Answer::Ok);
    again(&mut h, purge, 9, Control::Purge, Request::Purge, 1, Answer::Ok);
    let read = h.send(0, 0, Io::Read { page: 0, pages: 1 });
    h.answer(read, Answer::Pages(vec![Page::Zero]));
    broken(&h, "data", "stale_read");
}

#[test]
fn a_rollback_delivered_after_its_writer_came_back_is_refused() {
    let mut h = H::default();
    done(&mut h, CREATE, Request::Create, 1, Answer::Ok);
    let refused = h.request(1, 0, Control::Takeover { to: 1, accept_loss: false }, Request::Attach, 2);
    h.answer(refused, Answer::Refused { status: 409, code: "cache_lost".into() });
    let rollback = h.request(1, 0, Control::Takeover { to: 1, accept_loss: true }, Request::Rollback, 2);
    h.push(What::Held { step: rollback, call: 0 });
    h.answer(rollback, Answer::TimedOut);
    h.push(What::Fault { step: 90, fault: crate::plan::Fault::Kill { node: 0, down_ms: 1 } });
    h.down(0, DiskLeft::Whole);
    let wrote = h.send(0, 0, Io::Write { page: 0, pages: 1, fua: false, fill: Default::default() });
    h.answer(wrote, Answer::Ok);
    again(&mut h, rollback, 9, Control::Takeover { to: 1, accept_loss: true }, Request::Rollback, 2, Answer::Ok);
    broken(&h, "ownership", "rolled_back_a_returned_writer");
}

/// A write a handoff's device carries to the successor is still on its way when the predecessor dies.
fn across_a_handoff(reissued: bool) -> (H, StepId) {
    let mut h = H::default();
    done(&mut h, CREATE, Request::Create, 1, Answer::Ok);
    let carried = h.send(0, 0, Io::Write { page: 0, pages: 1, fua: false, fill: Default::default() });
    if reissued {
        h.push(What::Reissued { step: carried, on: Boot { node: 0, boot: 2 } });
    }
    h.down(0, DiskLeft::Whole);
    (h, carried)
}

/// So too when a sync failed in the predecessor, and its disk is judged as after a power cut: a read beside the write finds the page without it.
#[test]
fn a_reissued_write_is_not_a_survivor_of_the_disk() {
    let after = |reissued| {
        let mut h = H::default();
        done(&mut h, CREATE, Request::Create, 1, Answer::Ok);
        h.push(What::SyncFailed { node: 0, file: "vol-0.cache".into(), vol: Some(0) });
        let write = h.send(0, 0, Io::Write { page: 0, pages: 1, fua: false, fill: Default::default() });
        let beside = h.send(0, 0, Io::Read { page: 0, pages: 1 });
        for step in [write, beside].into_iter().filter(|_| reissued) {
            h.push(What::Reissued { step, on: Boot { node: 0, boot: 2 } });
        }
        h.down(0, DiskLeft::Whole);
        let zero = if reissued { beside } else { h.send(0, 0, Io::Read { page: 0, pages: 1 }) };
        h.answer(zero, Answer::Pages(vec![Page::Zero]));
        if reissued {
            h.answer(write, Answer::Ok);
        }
        let read = h.send(0, 0, Io::Read { page: 0, pages: 1 });
        h.answer(read, Answer::Pages(vec![Page::Written(write)]));
        h
    };
    legal(&after(true));
    broken(&after(false), "data", "stale_read");
}

#[test]
fn a_reissued_write_may_land_after_what_was_written_meanwhile() {
    let meanwhile = |reissued| {
        let (mut h, carried) = across_a_handoff(reissued);
        let other = h.send(0, 0, Io::Write { page: 0, pages: 1, fua: false, fill: Default::default() });
        h.answer(other, Answer::Ok);
        h.answer(carried, Answer::Ok);
        let read = h.send(0, 0, Io::Read { page: 0, pages: 1 });
        h.answer(read, Answer::Pages(vec![Page::Written(carried)]));
        h
    };
    legal(&meanwhile(true));
    // One that died with its daemon could not have overtaken it.
    broken(&meanwhile(false), "data", "stale_read");
}

#[test]
fn a_reissued_write_answered_ok_has_landed() {
    let (mut h, carried) = across_a_handoff(true);
    h.answer(carried, Answer::Ok);
    let read = h.send(0, 0, Io::Read { page: 0, pages: 1 });
    h.answer(read, Answer::Pages(vec![Page::Zero]));
    match judge(&h.events) {
        Ok(()) => panic!("an acknowledged write was lost"),
        Err(v) => assert_eq!(v.rule, "data", "{}", v.text),
    }
}

/// A cut delivered again is answered with the first one: what was written between is published by neither. A new cut publishes it.
#[test]
fn a_repeated_cut_publishes_nothing_new() {
    for again_the_same in [true, false] {
        let mut h = H::default();
        done(&mut h, CREATE, Request::Create, 1, Answer::Ok);
        let cut = done(&mut h, CUT, Request::Snapshot, 1, Answer::Snapshot(1));
        let wrote = h.send(0, 0, Io::Write { page: 0, pages: 1, fua: false, fill: Default::default() });
        h.answer(wrote, Answer::Ok);
        if again_the_same {
            again(&mut h, cut, 9, CUT, Request::Snapshot, 1, Answer::Snapshot(1));
        } else {
            done(&mut h, CUT, Request::Snapshot, 1, Answer::Snapshot(2));
        }
        h.down(0, DiskLeft::Nothing);
        let refused = h.request(1, 0, Control::Takeover { to: 1, accept_loss: false }, Request::Attach, 2);
        h.answer(refused, Answer::Refused { status: 409, code: "cache_lost".into() });
        let rollback = h.request(1, 0, Control::Takeover { to: 1, accept_loss: true }, Request::Rollback, 2);
        h.answer(rollback, Answer::Ok);
        let attach = h.request(1, 0, Control::Takeover { to: 1, accept_loss: true }, Request::Attach, 2);
        h.answer(attach, Answer::Ok);
        let read = h.send(1, 0, Io::Read { page: 0, pages: 1 });
        h.answer(read, Answer::Pages(vec![Page::Zero]));
        if again_the_same { legal(&h) } else { broken(&h, "data", "lost_flushed_write") }
    }
}

/// Node 1 takes the volume from node 0.
fn taken(h: &mut H) {
    let to = Control::Takeover { to: 1, accept_loss: true };
    let s = h.request(1, 0, to, Request::Attach, 2);
    h.answer(s, Answer::Refused { status: 409, code: "cache_lost".into() });
    h.rollback(1, 0, 2);
    let s = h.request(1, 0, to, Request::Attach, 2);
    h.answer(s, Answer::Ok);
}

/// The holder that was replaced says again what it cut while it held the volume. A cut first asked of it after that is a cut it must not make.
#[test]
fn a_replaced_holder_may_repeat_its_cut_but_not_make_one() {
    let mut h = H::default();
    done(&mut h, CREATE, Request::Create, 1, Answer::Ok);
    let cut = done(&mut h, CUT, Request::Snapshot, 1, Answer::Snapshot(2));
    taken(&mut h);
    again(&mut h, cut, 9, CUT, Request::Snapshot, 1, Answer::Snapshot(2));
    legal(&h);
    let mut h = H::default();
    done(&mut h, CREATE, Request::Create, 1, Answer::Ok);
    taken(&mut h);
    h.stale();
    done(&mut h, CUT, Request::Snapshot, 1, Answer::Snapshot(2));
    broken(&h, "ownership", "old_owner_published");
}
