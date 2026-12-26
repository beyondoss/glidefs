//! Histories that each break one promise of a trim, beside the legal ones nearest them (`check/trim.rs`).
use super::{H, judge};
use crate::history::{Answer, Page, What};
use crate::plan::{BLOCK_PAGES, Control, Fault, Fill, Io, StepId};

const ZERO: Page = Page::Zero;
const BLOCK_BYTES: u64 = 128 * 1024;

fn w(step: StepId) -> Page {
    Page::Written(step)
}

fn new() -> H {
    let mut h = H::default();
    let s = h.call(0, 0, Control::Create { on: 0 }, 1);
    h.answer(s, Answer::Ok);
    h
}

fn write(h: &mut H, page: u32, pages: u32) -> StepId {
    let s = h.send(0, 0, Io::Write { page, pages, fua: false, fill: Fill::Own });
    h.answer(s, Answer::Ok);
    s
}

fn discard(h: &mut H, page: u32, pages: u32, cut: [u16; 2]) -> StepId {
    h.send(0, 0, Io::Zero { page, pages, trim: true, fua: false, cut })
}

fn trim(h: &mut H, page: u32, pages: u32) -> StepId {
    let s = discard(h, page, pages, [0, 0]);
    h.answer(s, Answer::Ok);
    s
}

fn read(h: &mut H, page: u32, found: Vec<Page>) {
    let s = h.send(0, 0, Io::Read { page, pages: found.len() as u32 });
    h.answer(s, Answer::Pages(found));
}

#[track_caller]
fn legal(h: &H) {
    if let Err(v) = judge(&h.events) {
        panic!("legal, but {v:?}");
    }
}

#[track_caller]
fn illegal(h: &H, kind: &str) {
    match judge(&h.events) {
        Ok(()) => panic!("{kind} passed"),
        Err(v) => assert_eq!(v.kind, kind, "{}", v.text),
    }
}

#[test]
fn a_block_of_an_unanswered_trim_is_emptied_whole_or_not_at_all() {
    for (second, ok) in [(true, false), (false, true)] {
        let mut h = new();
        let a = write(&mut h, 0, 2);
        let t = discard(&mut h, 0, BLOCK_PAGES, [0, 0]);
        h.answer(t, Answer::IoError("EIO".into()));
        read(&mut h, 0, vec![ZERO, if second { w(a) } else { ZERO }]);
        if ok { legal(&h) } else { illegal(&h, "trim_half_applied") }
    }
}

#[test]
fn a_write_beside_a_trim_is_not_torn() {
    let torn = |first: Page, second: fn(StepId) -> Page| {
        let mut h = new();
        let t = discard(&mut h, 0, BLOCK_PAGES, [0, 0]);
        let a = h.send(0, 0, Io::Write { page: 0, pages: 2, fua: false, fill: Fill::Own });
        h.answer(a, Answer::Ok);
        h.answer(t, Answer::Ok);
        let first = if first == ZERO { ZERO } else { w(a) };
        read(&mut h, 0, vec![first, second(a)]);
        h
    };
    legal(&torn(ZERO, |_| ZERO));
    legal(&torn(w(0), w));
    illegal(&torn(ZERO, w), "trim_tore_a_write");
}

#[test]
fn a_trim_asks_the_store_for_nothing() {
    let mut h = new();
    let t = trim(&mut h, 0, BLOCK_PAGES);
    h.push(What::TrimAsked { step: t, request: "GET x".into() });
    illegal(&h, "trim_asked_the_store");
}

#[test]
fn a_full_disk_refuses_no_trim_of_whole_blocks() {
    for (cut, ok) in [([0, 0], false), ([512, 0], true)] {
        let mut h = new();
        let t = discard(&mut h, 0, 2 * BLOCK_PAGES, cut);
        h.answer(t, Answer::IoError("NoSpace".into()));
        if ok { legal(&h) } else { illegal(&h, "trim_refused_full_disk") }
    }
    // The flush of a durable trim needs the disk.
    let mut h = new();
    let t = h.send(0, 0, Io::Zero { page: 0, pages: 2 * BLOCK_PAGES, trim: true, fua: true, cut: [0, 0] });
    h.answer(t, Answer::IoError("NoSpace".into()));
    legal(&h);
}

/// A volume with data in block 1 and a trimmed block 0, audited.
fn audited(blocks: u64, chunks: Vec<(u32, Vec<Vec<(u32, bool)>>)>, compacted: bool, flipped: bool) -> H {
    let mut h = new();
    write(&mut h, 0, 1);
    let b = write(&mut h, BLOCK_PAGES, 1);
    trim(&mut h, 0, BLOCK_PAGES);
    if flipped {
        h.push(What::Fault { step: 99, fault: Fault::FlipBits { node: 0, n: 1 } });
    }
    let on = h.boot(0);
    h.push(What::Audit { vol: 0, on, stored: Some(blocks * BLOCK_BYTES), chunks, compacted });
    read(&mut h, 0, vec![ZERO]);
    read(&mut h, BLOCK_PAGES, vec![w(b)]);
    h.push(What::AuditEnd { vol: 0 });
    h
}

#[test]
fn stored_bytes_counts_the_blocks_that_hold_data() {
    legal(&audited(1, vec![], false, false));
    illegal(&audited(2, vec![], false, false), "stored_bytes_counts_empty");
    illegal(&audited(0, vec![], false, false), "stored_bytes_misses_data");
    legal(&audited(2, vec![], false, true));
}

#[test]
fn a_compacted_chunk_with_no_data_names_no_pack() {
    let empty = || vec![(0, vec![vec![(0, true)], vec![(0, false)]])];
    legal(&audited(1, empty(), false, false));
    illegal(&audited(1, empty(), true, false), "empty_chunk_has_pack");
    legal(&audited(1, vec![(0, vec![vec![(0, false)], vec![(0, true)]])], true, false));
}
