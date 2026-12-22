//! A holder that is replaced and not told: its guest and its instd go on, on a real node, beside the new owner's. A story ends with no promise
//! broken, and breaks one when GlideFS lets the old holder publish.
use serde_json::{Value, json};
use std::process::Command;

/// Run `steps`, each at its virtual millisecond in its own lane, on two nodes. Returns the events of a story that broke nothing and repeats.
fn story(name: &str, steps: &[(u32, Value)]) -> Vec<Value> {
    let mut last = std::collections::BTreeMap::new();
    let steps: Vec<Value> = steps
        .iter()
        .zip(1..)
        .map(|((at, act), id)| {
            let lane = act.as_object().expect("an act").keys().next().expect("its kind").clone();
            let gap = at - last.insert(lane, *at).unwrap_or(0);
            json!({"id": id, "gap_ms": gap, "act": act})
        })
        .collect();
    let dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"));
    let file = dir.join(format!("stale-{name}.json"));
    std::fs::write(&file, json!({"seed": 1, "nodes": 2, "steps": steps}).to_string()).expect("a plan file");
    let replay = |events: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_glidefs-sim")).arg("replay").arg(&file).args(events).current_dir(dir).output().expect("the simulator runs")
    };
    let out = replay(&["--events"]);
    assert!(out.status.success(), "{name}: {}", String::from_utf8_lossy(&replay(&[]).stdout));
    assert_eq!(out.stdout, replay(&["--events"]).stdout, "{name}: the same seed told two stories");
    String::from_utf8_lossy(&out.stdout).lines().map(|l| serde_json::from_str(l).expect("an event")).collect()
}

fn create() -> Value {
    json!({"Control": [0, {"Create": {"on": 0}}]})
}
fn takeover() -> Value {
    json!({"Control": [0, {"Takeover": {"to": 1, "accept_loss": true}}]})
}
fn write() -> Value {
    json!({"Write": {"page": 0, "pages": 1, "fua": false, "fill": "Own"}})
}
fn read() -> Value {
    json!({"Read": {"page": 0, "pages": 1}})
}
fn guest(io: Value) -> Value {
    json!({"Guest": [0, io]})
}
/// The replaced holder's guest or instd.
fn old(op: Value) -> Value {
    json!({"Stale": [0, op]})
}
fn old_io(io: Value) -> Value {
    old(json!({"Io": io}))
}

/// The answers to each call of step `step`, in order.
fn answers(events: &[Value], step: u64) -> Vec<Value> {
    events.iter().filter(|e| e["what"]["Answer"]["step"] == step).map(|e| e["what"]["Answer"]["answer"].clone()).collect()
}

fn pages(step: u64) -> Vec<Value> {
    vec![json!({"Pages": [{"Written": step}]})]
}

fn refused(a: &Value, code: &str) -> bool {
    a["Refused"]["code"] == code
}

#[test]
fn a_replaced_holder_that_still_owes_publishes_nothing() {
    let h = story(
        "owing",
        &[
            (0, create()),
            (10_000, guest(write())),
            (11_000, guest(json!("Flush"))),
            (20_000, takeover()),
            (30_000, old_io(write())),
            (31_000, old_io(json!("Flush"))),
            (32_000, old_io(read())),
            (40_000, guest(write())),
            (41_000, guest(json!("Flush"))),
            (50_000, old(json!("Drain"))),
            (51_000, old(json!("Snapshot"))),
            (52_000, old(json!("Detach"))),
            (60_000, old_io(write())),
            (70_000, guest(read())),
        ],
    );
    // It serves its own guest from its own cache.
    assert_eq!((answers(&h, 5), answers(&h, 6), answers(&h, 7)), (vec![json!("Ok")], vec![json!("Ok")], pages(5)));
    assert!(refused(&answers(&h, 10)[0], "superseded"), "{:?}", answers(&h, 10));
    assert!(answers(&h, 11).iter().all(|a| a["Refused"].is_object()), "{:?}", answers(&h, 11));
    // The detach: its drain is refused, the retaining delete lets go and says that blocks were dropped, and its guest is gone.
    let detach = answers(&h, 12);
    assert!(detach.iter().any(|a| refused(a, "superseded")) && detach.last().is_some_and(|a| a["Dropped"].as_u64() > Some(0)), "{detach:?}");
    assert!(h.iter().any(|e| e["what"]["Skipped"]["step"] == 13), "the guest wrote after its VM was stopped");
    assert_eq!(answers(&h, 14), pages(8));
}

#[test]
fn a_replaced_holder_that_owes_nothing_lets_go_and_says_nothing() {
    let h = story(
        "clean",
        &[(0, create()), (20_000, takeover()), (30_000, old(json!("Drain"))), (31_000, old(json!("Snapshot"))), (32_000, old(json!("Detach"))), (40_000, guest(write())), (50_000, guest(read()))],
    );
    assert_eq!(answers(&h, 3), vec![json!("Ok")], "a drain with nothing owed writes nothing");
    assert!(answers(&h, 4).iter().all(|a| a["Refused"].is_object()), "a cut writes the head: {:?}", answers(&h, 4));
    assert_eq!(answers(&h, 5).last(), Some(&json!("Ok")), "released");
    assert_eq!(answers(&h, 7), pages(6));
}

/// The old holder's calls run while the takeover's attach does, and beside the new owner's.
#[test]
fn a_replaced_holders_calls_overlap_the_takeover_and_the_new_owners() {
    let h = story(
        "overlap",
        &[
            (0, create()),
            (10_000, guest(write())),
            (20_000, takeover()),
            (20_005, old(json!("Drain"))),
            (20_006, old(json!("Detach"))),
            (30_000, guest(write())),
            (30_000, json!({"Control": [0, "Snapshot"]})),
            (30_001, old_io(write())),
            (40_000, guest(read())),
            (50_000, json!({"Control": [0, "Detach"]})),
            (60_000, json!({"Control": [0, {"Attach": {"on": 1}}]})),
            (70_000, guest(read())),
        ],
    );
    let at = |found: fn(&Value) -> bool| h.iter().position(|e| found(&e["what"])).expect("it happened");
    let drain = at(|w| w["Control"]["step"] == 4);
    let attached = h.iter().rposition(|e| e["what"]["Answer"]["step"] == 3).expect("answered");
    assert!(drain < attached, "the old holder's drain was sent after the takeover was over");
    assert_eq!((answers(&h, 9), answers(&h, 12)), (pages(6), pages(6)));
}

/// A machine that died took its guest and its instd with it.
#[test]
fn a_holder_whose_machine_died_sends_nothing() {
    let h = story(
        "dead",
        &[
            (0, create()),
            (10_000, json!({"Chaos": {"PowerLoss": {"node": 0, "down_ms": 1000}}})),
            (20_000, takeover()),
            (25_000, json!({"Chaos": {"PowerLoss": {"node": 0, "down_ms": 1000}}})),
            (30_000, old_io(write())),
            (31_000, old(json!("Drain"))),
        ],
    );
    let skipped = |step: u64| h.iter().any(|e| e["what"]["Skipped"]["step"] == step);
    assert!(skipped(5) && skipped(6), "{h:?}");
}
