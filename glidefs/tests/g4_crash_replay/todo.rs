//! G4 TODO entries: v5.1 operations whose production path is not on this branch. Each FAILS (never skips, never `#[ignore]`) until
//! its wiring PR deletes the entry and adds the op to `OPS` with a replay. Built only with `--features g4-gate`.
//!
//! Design sources: DESIGN-v5.1.txt s13 "CRASH AT EVERY STEP" (the rows each entry must replay), WIRING-LANES.md (the lane).

fn todo(lane: &str, op: &str, rows: &str) -> ! {
    panic!(
        "G4 TODO [{lane}] {op}: not wired on this branch, so it cannot be crash-replayed. Rows to replay (DESIGN-v5.1 s13): {rows}"
    );
}

#[test]
fn todo_w2_packs_at_slots() {
    todo(
        "W2",
        "pack PUTs at may_name slots, p/{vol}/{inc}/{tok}/{seq}.{cid}",
        "some pack PUTs landed; multipart completion in flight (C1-mp)",
    );
}
#[test]
fn todo_w4_cut_recheck() {
    todo(
        "W4",
        "cut with cut_recheck and the owner marker",
        "cut after W-cut commit; after S PUT before recheck; S PUT after a slow purge; recheck failed",
    );
}
#[test]
fn todo_w4_purge() {
    todo(
        "W4",
        "purge_plan with the incarnation tomb (the claim, the head delete and the redelivery are replayed by `purge_replays_at_every_prefix`)",
        "after claim before inc-tomb PUT; inc-tomb PUT ambiguous; redelivered with an old inc",
    );
}
#[test]
fn todo_w5_gc_pass() {
    todo(
        "W5",
        "gc_pass: global root scan, pass records, copy-hop rule",
        "after pass record PUT any phase; pass record PUT ambiguous; second process same id; memo lost; orphan tomb",
    );
}
