//! G4 TODO entries: v5.1 operations whose production path is not on this branch. Each FAILS (never skips, never `#[ignore]`) until
//! its wiring PR deletes the entry and adds the op to `OPS` with a replay. Built only with `--features g4-gate`.
//!
//! Design sources: DESIGN-v5.1.txt s13 "CRASH AT EVERY STEP" (the rows each entry must replay), WIRING-LANES.md (the lane).

fn todo(lane: &str, op: &str, rows: &str) -> ! {
    panic!("G4 TODO [{lane}] {op}: not wired on this branch, so it cannot be crash-replayed. Rows to replay (DESIGN-v5.1 s13): {rows}");
}

#[test]
fn todo_w1_head_attach_seize() {
    todo("W1", "head register attach / seize (h/ via MetaStore, head_kernel)", "restart same token incl 0/0; second live same-token writer; SlotLost rebuild; handoff successor; seize CAS ambiguous");
}
#[test]
fn todo_w1_head_flush_commit() {
    todo("W1", "flush commit through head_kernel::step_owned", "flush CAS ambiguous; CAS landed before evict");
}
#[test]
fn todo_w1_resize() {
    todo("W1", "resize CAS on the head", "resize CAS ambiguous (old or new size)");
}
#[test]
fn todo_w2_packs_at_slots() {
    todo("W2", "pack PUTs at may_name slots, p/{vol}/{inc}/{tok}/{seq}.{cid}", "some pack PUTs landed; multipart completion in flight (C1-mp)");
}
#[test]
fn todo_w3_create_fork_creating_head() {
    todo("W3", "create / fork with a Creating head (create_kernel); see also w3_fork_of_base_replays_at_every_prefix, red with the observed 409", "before put_create; put_create landed reply lost; fork after put_create; recheck refused; source purged after recheck");
}
#[test]
fn todo_w4_cut_recheck() {
    todo("W4", "cut with cut_recheck and the owner marker", "cut after W-cut commit; after S PUT before recheck; S PUT after a slow purge; recheck failed");
}
#[test]
fn todo_w4_purge() {
    todo("W4", "purge_plan with the incarnation tomb", "fast DELETE-if ambiguous; after claim before inc-tomb PUT; inc-tomb PUT ambiguous; after head delete; redelivered with an old inc");
}
#[test]
fn todo_w5_gc_pass() {
    todo("W5", "gc_pass: global root scan, pass records, copy-hop rule", "after pass record PUT any phase; pass record PUT ambiguous; second process same id; memo lost; orphan tomb");
}
