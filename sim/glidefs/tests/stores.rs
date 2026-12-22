//! The two stores fail apart and a reply's body arrives damaged, seen where the rules see it: in the history of a hand-written plan.
use serde_json::{Value, json};
use std::process::Command;

const PAGES: u32 = 4;

/// The events of `steps` on two nodes with `heads`, twice the same, and no rule broken.
fn history(name: &str, heads: &str, seed: u64, steps: &[Value]) -> Vec<Value> {
    let steps: Vec<Value> = steps.iter().zip(1..).map(|(s, id)| json!({"id": id, "gap_ms": s[0], "act": s[1]})).collect();
    let dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"));
    let file = dir.join(format!("{name}-{heads}-{seed}.json"));
    let plan = json!({"seed": seed, "nodes": 2, "setup": {"heads": heads, "path": "Handler", "flush_blocks": null}, "steps": steps});
    std::fs::write(&file, plan.to_string()).expect("a plan file");
    let run = || {
        Command::new(env!("CARGO_BIN_EXE_glidefs-sim"))
            .args(["replay", file.to_str().expect("a name"), "--events"])
            .current_dir(dir)
            .output()
            .expect("the simulator runs")
    };
    let out = run();
    let said = format!("{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
    assert!(out.status.success(), "{name} {heads} seed {seed}: {said}");
    assert_eq!(out.stdout, run().stdout, "{name} {heads} seed {seed} does not repeat");
    let events: Vec<Value> = String::from_utf8_lossy(&out.stdout).lines().map(|l| serde_json::from_str(l).expect("an event")).collect();
    assert!(events.iter().any(|e| e["what"] == "Settled"), "{name}: the story did not end: {said}");
    events
}

fn control(gap: u32, vol: u8, op: Value) -> Value {
    json!([gap, {"Control": [vol, op]}])
}
fn guest(gap: u32, io: Value) -> Value {
    json!([gap, {"Guest": [0, io]}])
}
fn write(gap: u32) -> Value {
    guest(gap, json!({"Write": {"page": 0, "pages": PAGES, "fua": false, "fill": "Noise"}}))
}
fn link(gap: u32, node: u8, store: &str, what: Value, for_ms: u32) -> Value {
    json!([gap, {"Chaos": {"Link": {"node": node, "store": store, "what": what, "for_ms": for_ms}}}])
}

fn answer(events: &[Value], step: u64) -> Option<&Value> {
    events.iter().find(|e| e["what"]["Answer"]["step"] == step).map(|e| &e["what"]["Answer"]["answer"])
}

/// A volume flushed on one node and attached and read on another whose every reply from `store` arrives damaged, then again once the path is
/// good. The data rule judges what was read: the bytes written, or an error. Some story reads them back, but not each one: a node keeps a damaged
/// pack index, which has no checksum, and then answers its blocks with errors until it restarts.
fn read_over_a_damaged_path(heads: &str, store: &str) {
    let mut read_back = 0;
    for seed in 0..8 {
        let attach = |gap| control(gap, 0, json!({"Attach": {"on": 1}}));
        let read = |gap| guest(gap, json!({"Read": {"page": 0, "pages": PAGES}}));
        let h = history(
            &format!("damaged-{store}"),
            heads,
            seed,
            &[
                control(0, 0, json!({"Create": {"on": 0}})),
                write(10_000),
                guest(10, json!("Flush")),
                control(20_000, 0, json!("Drain")),
                control(1000, 0, json!("Detach")),
                attach(1000),
                read(20_000),
                link(21_000, 1, store, json!({"Damaged": {"one_in": 1}}), 30_000),
                attach(60_000),
                read(60_000),
            ],
        );
        assert!(answer(&h, 6).is_some(), "seed {seed}: the attach over the damaged path was not answered");
        read_back += usize::from(answer(&h, 10).is_some_and(|a| a["Pages"].is_array()));
    }
    assert!(read_back > 0, "{heads} {store}: nothing read once the path was good");
}

#[test]
fn damaged_objects_are_never_believed_with_dynamo_heads() {
    read_over_a_damaged_path("Dynamo", "Objects");
}

#[test]
fn damaged_objects_are_never_believed_with_s3_heads() {
    read_over_a_damaged_path("S3", "Objects");
}

/// A short fault on the objects, begun after a long one on the heads, neither ends it early nor keeps it from ending.
#[test]
fn each_side_of_a_link_heals_on_its_own() {
    for heads in ["Dynamo", "S3"] {
        let errors = || json!({"Errors": {"one_in": 1}});
        let h = history(
            "sides",
            heads,
            1,
            &[
                control(10_000, 0, json!({"Create": {"on": 0}})),
                control(100_000, 1, json!({"Create": {"on": 0}})),
                link(5000, 0, "Heads", errors(), 60_000),
                link(1000, 0, "Objects", errors(), 1000),
            ],
        );
        assert_ne!(answer(&h, 1).expect("an answer"), "Ok", "{heads}: the heads still fail after the objects' fault ended");
        assert_eq!(answer(&h, 2).expect("an answer"), "Ok", "{heads}: the heads healed");
    }
}

/// S3 heads have no endpoint of their own, so they are never down by themselves.
#[test]
fn s3_heads_are_not_down_by_themselves() {
    let h = history("down", "S3", 1, &[link(0, 0, "Heads", json!("Down"), 1000)]);
    assert!(h.iter().any(|e| e["what"]["Skipped"]["step"] == 1), "{h:?}");
}
