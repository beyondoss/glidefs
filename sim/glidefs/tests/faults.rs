//! Each fault does what it says, seen where the rules see it: in the history of a hand-written plan.
//!
//! Lanes race, so a plan orders them by its gaps: virtual time, far longer than a healthy step takes.
use serde_json::{Value, json};
use std::process::Command;

const PAGES: u32 = 4;

/// The history of `steps` under `seed`: the events, and the bytes that said them.
fn history(name: &str, seed: u64, steps: &[Value]) -> (Vec<Value>, Vec<u8>) {
    history_of(1, name, seed, steps)
}

fn history_of(nodes: u8, name: &str, seed: u64, steps: &[Value]) -> (Vec<Value>, Vec<u8>) {
    let steps: Vec<Value> = steps.iter().zip(1..).map(|(s, id)| json!({"id": id, "gap_ms": s[0], "act": s[1]})).collect();
    let dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"));
    let file = dir.join(format!("{name}-{seed}.json"));
    std::fs::write(&file, json!({"seed": seed, "nodes": nodes, "steps": steps}).to_string()).expect("a plan file");
    let out = Command::new(env!("CARGO_BIN_EXE_glidefs-sim"))
        .args(["replay", file.to_str().expect("a name"), "--events"])
        .current_dir(dir)
        .output()
        .expect("the simulator runs");
    let events: Vec<Value> = String::from_utf8_lossy(&out.stdout).lines().map(|l| serde_json::from_str(l).expect("an event")).collect();
    let said = format!("{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
    assert!(events.iter().any(|e| e["what"] == "Settled"), "{name}: the story did not end: {said}");
    (events, out.stdout)
}

fn create() -> Value {
    json!([0, {"Control": [0, {"Create": {"on": 0}}]}])
}
fn write(gap: u32) -> Value {
    json!([gap, {"Guest": [0, {"Write": {"page": 0, "pages": PAGES, "fua": false, "fill": "Own"}}]}])
}
fn flush(gap: u32) -> Value {
    json!([gap, {"Guest": [0, "Flush"]}])
}
fn read(gap: u32) -> Value {
    json!([gap, {"Guest": [0, {"Read": {"page": 0, "pages": PAGES}}]}])
}
fn chaos(gap: u32, fault: Value) -> Value {
    json!([gap, {"Chaos": fault}])
}

/// The answer to step `step`'s call, and when it came.
fn answer(events: &[Value], step: u64) -> Option<(&Value, &Value)> {
    events.iter().find(|e| e["what"]["Answer"]["step"] == step).map(|e| (&e["what"]["Answer"]["answer"], &e["at"]))
}

fn sent(events: &[Value], step: u64) -> Option<&Value> {
    events.iter().find(|e| e["what"]["Io"]["step"] == step).map(|e| &e["at"])
}

fn seconds(at: &Value) -> f64 {
    at["secs"].as_f64().expect("seconds") + at["nanos"].as_f64().expect("nanoseconds") / 1e9
}

fn written(step: u64) -> Value {
    json!({"Pages": vec![json!({"Written": step}); PAGES as usize]})
}

fn downs(events: &[Value]) -> Vec<&str> {
    events.iter().filter(|e| e["what"]["Down"]["boot"]["node"] == 0).filter_map(|e| e["what"]["Down"]["disk"].as_str()).collect()
}

fn boots(events: &[Value]) -> Vec<u64> {
    events.iter().filter(|e| e["what"]["Up"]["node"] == 0).filter_map(|e| e["what"]["Up"]["boot"].as_u64()).collect()
}

/// A crash of `kind` after a flush, then a read.
fn crash_after_flush(kind: &str) -> Vec<Value> {
    let fault = json!({kind: {"node": 0, "down_ms": 1000}});
    history(kind, 1, &[create(), write(10_000), flush(10), read(40_000), chaos(20_000, fault)]).0
}

#[test]
fn a_killed_node_restarts_on_its_disk_and_serves_what_was_flushed() {
    let h = crash_after_flush("Kill");
    assert_eq!((downs(&h), boots(&h)), (vec!["Whole"], vec![1, 2]));
    assert_eq!(answer(&h, 4).expect("a read").0, &written(2));
}

#[test]
fn a_power_loss_keeps_what_was_flushed() {
    let h = crash_after_flush("PowerLoss");
    assert_eq!((downs(&h), boots(&h)), (vec!["SyncedAtLeast"], vec![1, 2]));
    assert_eq!(answer(&h, 4).expect("a read").0, &written(2));
}

/// The checkpoint emptied the log, and the power went before the shorter log was synced: the volume opens, with every flushed write.
#[test]
fn a_power_loss_after_a_checkpoint_keeps_what_was_flushed() {
    for seed in 0..12 {
        let write = |n: u32| json!([1, {"Guest": [0, {"Write": {"page": n * 32, "pages": 1, "fua": false, "fill": "Own"}}]}]);
        let mut steps = vec![create()];
        steps.push(json!([10_000, {"Guest": [0, {"Write": {"page": 0, "pages": 1, "fua": false, "fill": "Own"}}]}]));
        steps.extend((1..30).map(write));
        steps.push(flush(10));
        steps.extend((30..60).map(write));
        steps.push(flush(10));
        steps.push(json!([12_000, {"Control": [0, "Snapshot"]}]));
        steps.push(chaos(13_000 + seed as u32 * 250, json!({"PowerLoss": {"node": 0, "down_ms": 1000}})));
        steps.push(json!([40_000, {"Guest": [0, {"Read": {"page": 59 * 32, "pages": 1}}]}]));
        let (h, _) = history("cut-after-checkpoint", seed, &steps);
        assert_eq!(answer(&h, 66).expect("a read").0, &json!({"Pages": [{"Written": 62}]}), "seed {seed}");
    }
}

#[test]
fn a_lost_disk_takes_the_volume_with_it() {
    let h = crash_after_flush("LoseDisk");
    assert_eq!((downs(&h), boots(&h)), (vec!["Nothing"], vec![1, 2]));
    assert_eq!(answer(&h, 4), None, "the new machine knows no volume, so there is no device to read");
}

/// Only the cache's disk is gone: the node asks under the name the head still holds, over an empty cache, and is refused.
#[test]
fn a_node_that_kept_its_name_over_a_lost_cache_is_refused() {
    let lose = json!({"LoseDisk": {"node": 0, "down_ms": 500, "keeps_holder": true}});
    let (h, _) = history("kept-name", 1, &[create(), write(10_000), chaos(20_000, lose), read(30_000)]);
    assert!(format!("{h:?}").contains("cache_lost"), "{h:?}");
}

#[test]
fn a_stalled_node_answers_when_it_goes_on() {
    let stall = json!({"Stall": {"node": 0, "for_ms": 30_000}});
    let (h, _) = history("stall", 1, &[create(), write(10_000), read(11_000), chaos(20_000, stall)]);
    let (got, at) = answer(&h, 3).expect("an answer, late");
    assert_eq!(got, &written(2));
    assert!(seconds(at) - seconds(sent(&h, 3).expect("sent")) > 8.0);
}

#[test]
fn a_guest_call_into_a_node_that_dies_ends_without_an_answer() {
    // The read is sent into a stalled node, which dies before it goes on: a kill during a stall.
    let stall = json!({"Stall": {"node": 0, "for_ms": 30_000}});
    let kill = json!({"Kill": {"node": 0, "down_ms": 1000}});
    let (h, _) = history("died", 1, &[create(), write(10_000), read(11_000), chaos(20_000, stall), chaos(5000, kill)]);
    assert!(sent(&h, 3).is_some() && answer(&h, 3).is_none());
    assert_eq!(boots(&h), vec![1, 2]);
}

#[test]
fn a_full_disk_refuses_writes_until_it_is_freed() {
    let full = json!({"DiskFull": {"node": 0, "for_ms": 30_000}});
    let (h, _) = history("full", 1, &[create(), write(20_000), write(30_000), chaos(10_000, full)]);
    assert!(answer(&h, 2).expect("an answer").0["IoError"].is_string(), "{h:?}");
    assert_eq!(answer(&h, 3).expect("an answer").0, "Ok");
}

#[test]
fn a_failed_sync_fails_the_flush() {
    let fail = json!({"FailSyncs": {"node": 0, "n": 1}});
    let (h, _) = history("sync", 1, &[create(), write(10_000), flush(20_000), chaos(20_000, fail)]);
    assert!(answer(&h, 3).expect("an answer").0["IoError"].is_string(), "{h:?}");
}

#[test]
fn a_cut_link_fails_the_create_that_needs_it() {
    let cut = json!({"Link": {"node": 0, "what": "Down", "for_ms": 200_000}});
    let (h, _) = history("cut", 1, &[json!([10_000, {"Control": [0, {"Create": {"on": 0}}]}]), chaos(0, cut)]);
    assert_ne!(answer(&h, 1).expect("an answer").0, "Ok");
}

fn gc(gap: u32) -> Value {
    json!([gap, {"Gc": {"grace_ms": 0}}])
}

/// A fork in its source's pool writes, is cut, detached and purged: its pack is named by nothing and nothing can name it again. Seven steps.
fn garbage() -> Vec<Value> {
    let fork = |gap: u32, op: Value| json!([gap, {"Control": [1, op]}]);
    vec![
        create(),
        write(10_000),
        fork(12_000, json!({"Fork": {"on": 0, "from": {"Volume": 0}}})),
        json!([17_000, {"Guest": [1, {"Write": {"page": 64, "pages": PAGES, "fua": false, "fill": "Own"}}]}]),
        fork(8000, json!("Snapshot")),
        fork(4000, json!("Detach")),
        fork(3000, json!("Purge")),
    ]
}

fn deleted(events: &[Value], step: u64) -> Option<u64> {
    events.iter().find(|e| e["what"]["GcPass"]["step"] == step).and_then(|e| e["what"]["GcPass"]["deleted"].as_u64())
}

/// A story of the collector: nothing in it breaks a promise, and it repeats.
fn collects(name: &str, seed: u64, steps: &[Value]) -> Vec<Value> {
    let (events, bytes) = history(name, seed, steps);
    assert!(events.iter().all(|e| e["what"]["Stored"]["gc_error"].is_null()), "{name}: {events:?}");
    assert_eq!(bytes, history(name, seed, steps).1, "{name} does not repeat");
    // The exit status of a replay is its verdict.
    let dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"));
    let out = Command::new(env!("CARGO_BIN_EXE_glidefs-sim")).arg("replay").arg(dir.join(format!("{name}-{seed}.json"))).current_dir(dir).output();
    let out = out.expect("the simulator runs");
    assert!(out.status.success(), "{name} broke a promise: {}", String::from_utf8_lossy(&out.stdout));
    events
}

#[test]
fn a_collector_with_no_grace_takes_the_garbage_of_a_volume_in_use() {
    let mut steps = garbage();
    steps.extend([gc(40_000), write(30_000), flush(0), read(10)]);
    let h = collects("gc-garbage", 1, &steps);
    // Its pack, its snapshot and the snapshot's tomb.
    assert!(deleted(&h, 8).is_some_and(|n| n >= 3), "{h:?}");
    assert_eq!(answer(&h, 11).expect("a read").0, &written(9));
}

#[test]
fn a_killed_collector_answers_nobody_and_the_next_run_finishes_its_work() {
    let mut steps = garbage();
    // The collector's lane and the chaos lane both count from the story's start, so the kill lands 30 ms into the run.
    steps.extend([gc(40_000), chaos(40_030, json!({"Kill": {"node": 1, "down_ms": 0}})), gc(30_000)]);
    let h = collects("gc-kill", 1, &steps);
    assert_eq!((deleted(&h, 8), answer(&h, 8)), (None, None), "{h:?}");
    assert!(deleted(&h, 10).is_some_and(|n| n >= 3), "{h:?}");
}

#[test]
fn a_second_collector_runs_while_the_first_is_stalled() {
    let mut steps = garbage();
    let stall = json!({"Stall": {"node": 1, "for_ms": 120_000}});
    steps.extend([gc(40_000), gc(1000), chaos(40_030, stall)]);
    let h = collects("gc-two", 1, &steps);
    let at = |step| seconds(answer(&h, step).expect("a run that ends").1);
    assert!(at(9) + 60.0 < at(8), "the second run waited for the first: {h:?}");
}

/// What the plan's reads of volume `vol` got, those answered.
fn reads(events: &[Value], vol: u64) -> Vec<Value> {
    let asked = events.iter().take_while(|e| e["what"] != "Settled");
    let asked = asked.filter(|e| e["what"]["Io"]["vol"] == vol && e["what"]["Io"]["io"].get("Read").is_some());
    asked.filter_map(|e| answer(events, e["what"]["Io"]["step"].as_u64()?).map(|a| a.0.clone())).collect()
}

/// Damage may be answered with an error, and never with anything but what was written.
fn true_or_error(got: &Value, written: &Value) -> bool {
    got == written || got.get("IoError").is_some()
}

#[test]
fn a_disk_that_fails_reads_gives_errors_and_never_wrong_bytes() {
    let fail = json!({"FailReads": {"node": 0, "n": 3}});
    let mut steps = vec![create(), write(10_000), flush(10)];
    steps.extend((0..12).map(|_| read(1000)));
    steps.push(read(60_000));
    steps.push(chaos(10_500, fail));
    let mut errors = 0;
    for seed in 0..5 {
        let got = reads(&history("unreadable", seed, &steps).0, 0);
        assert!(got.iter().all(|g| true_or_error(g, &written(2))), "seed {seed}: {got:?}");
        errors += got.iter().filter(|g| g.get("IoError").is_some()).count();
        assert_eq!(got.last(), Some(&written(2)), "seed {seed}: the disk reads again");
    }
    assert!(errors > 0, "no read failed");
}

/// A restart under failing reads. Red with `glidefs/mut_wal_header_read_error_is_v1`: the WAL reads as a previous release's, and what it marked
/// is gone.
#[test]
fn a_restart_that_cannot_read_its_files_does_not_forget_a_write() {
    let kill = json!({"Kill": {"node": 0, "down_ms": 1000}});
    let attach = json!([60_000, {"Control": [0, {"Attach": {"on": 0}}]}]);
    let mut served = 0;
    for seed in 0..100 {
        let fail = json!({"FailReads": {"node": 0, "n": 1 + seed % 6}});
        let steps = [create(), write(10_000), flush(10), attach.clone(), read(100_000), chaos(10_100, kill.clone()), chaos(0, fail)];
        let got = reads(&history("boot-unreadable", seed, &steps).0, 0);
        assert!(got.iter().all(|g| true_or_error(g, &written(2))), "seed {seed}: {got:?}");
        served += got.iter().filter(|g| *g == &written(2)).count();
    }
    assert!(served > 50, "the volume comes back: {served}");
}

/// A dirty block that rots before it is uploaded is not published. Red when the flush does not compare a block with its CRC, and when an
/// unexplained mismatch is retried (292e7ac7): the retry has no CRC to compare with.
#[test]
fn a_rotten_dirty_block_is_never_published() {
    let flip = json!({"FlipBits": {"node": 0, "n": 64}});
    let snapshot = json!([20_000, {"Control": [0, "Snapshot"]}]);
    let fork = json!([60_000, {"Control": [1, {"Fork": {"on": 1, "from": {"Snapshot": [0, 0]}}}]}]);
    let forked = json!([90_000, {"Guest": [1, {"Read": {"page": 0, "pages": PAGES}}]}]);
    let steps = [create(), write(10_000), flush(10), chaos(12_000, flip), snapshot, fork, forked];
    let mut refused = 0;
    for seed in 0..10 {
        let (h, _) = history_of(2, "rotten", seed, &steps);
        let got = reads(&h, 1);
        assert!(got.iter().all(|g| true_or_error(g, &written(2))), "seed {seed}: {got:?}");
        refused += usize::from(answer(&h, 5).is_some_and(|a| a.0["Refused"]["status"] == 500));
    }
    assert!(refused > 0, "no snapshot met a rotten block: the story tests nothing");
}

/// A flipped bit in a WAL record that a later sync witnessed refuses the volume. Red when replay does not check a record's CRC.
/// The refusal is `cache_lost`: the head holds the writer's mark, so only a rollback gives the directory up.
#[test]
fn a_rotten_wal_record_that_a_sync_covered_is_refused() {
    let flip = json!({"FlipBits": {"node": 0, "n": 1}});
    let kill = json!({"Kill": {"node": 0, "down_ms": 1000}});
    let attach = json!([60_000, {"Control": [0, {"Attach": {"on": 0}}]}]);
    let far = json!([10, {"Guest": [0, {"Write": {"page": 64, "pages": PAGES, "fua": false, "fill": "Own"}}]}]);
    let steps = [create(), write(10_000), flush(10), far, flush(10), attach, chaos(10_200, flip), chaos(0, kill)];
    let refused = (0..100).filter(|&seed| answer(&history("wal-rot", seed, &steps).0, 6).is_some_and(|a| a.0["Refused"]["code"] == "cache_lost")).count();
    assert!(refused > 0, "no restart refused a rotten record");
}

fn handoff() -> Value {
    json!({"Handoff": {"node": 0}})
}

/// Writes, the daemon restarted under them by `restart` at 30 s, then at 70 s a read of them, a write, a flush and a read of that. `fua` for a
/// restart that promises only what the guest had made durable.
fn across_a_restart(name: &str, seed: u64, fua: bool, restart: &[Value]) -> Vec<Value> {
    let mut first = write(10_000);
    first[1]["Guest"][1]["Write"]["fua"] = json!(fua);
    let mut steps = vec![create(), first];
    steps.extend([read(60_000), write(10), flush(10), read(10)]);
    steps.extend(restart.iter().cloned());
    history(name, seed, &steps).0
}

/// Every acknowledged byte is there afterwards, and the daemon serves on: the guest was asked nothing and told of no failure.
fn serves_on(name: &str, h: &[Value]) {
    assert_eq!(answer(h, 3).map(|a| a.0), Some(&written(2)), "{name}: the write before the restart: {h:?}");
    assert_eq!(answer(h, 5).map(|a| a.0), Some(&json!("Ok")), "{name}: the flush: {h:?}");
    assert_eq!(answer(h, 6).map(|a| a.0), Some(&written(4)), "{name}: {h:?}");
}

#[test]
fn a_handoff_keeps_every_acknowledged_write() {
    for seed in 1..=8 {
        let h = across_a_restart("handoff", seed, false, &[chaos(30_000, handoff())]);
        assert_eq!((downs(&h), boots(&h)), (vec!["Whole"], vec![1, 2]), "seed {seed}: {h:?}");
        serves_on("handoff", &h);
    }
}

/// Each write is to a block of its own, so that one the successor missed reads as never written.
#[test]
fn writes_go_on_through_a_handoff() {
    const WRITES: u32 = 100;
    let block = |k: u32| json!({"page": 32 * k, "pages": PAGES});
    for seed in 1..=8 {
        let mut steps = vec![create()];
        for k in 0..WRITES {
            let mut io = block(k);
            (io["fua"], io["fill"]) = (json!(false), json!("Own"));
            steps.push(json!([if k == 0 { 10_000 } else { 30 }, {"Guest": [0, {"Write": io}]}]));
        }
        steps.extend((0..WRITES).map(|k| json!([if k == 0 { 60_000 } else { 10 }, {"Guest": [0, {"Read": block(k)}]}])));
        steps.push(chaos(10_010, handoff()));
        let h = history("handoff-busy", seed, &steps).0;
        assert_eq!(boots(&h), vec![1, 2], "seed {seed}: {h:?}");
        let mut acknowledged = 0;
        for k in 0..WRITES {
            let (write, read) = (u64::from(2 + k), u64::from(2 + WRITES + k));
            if answer(&h, write).is_some_and(|a| a.0 == "Ok") {
                acknowledged += 1;
                assert_eq!(answer(&h, read).map(|a| a.0), Some(&written(write)), "seed {seed}: write {write}: {h:?}");
            }
        }
        assert!(acknowledged > WRITES / 2, "seed {seed}: {acknowledged} writes acknowledged: {h:?}");
    }
}

/// The kernel holds what a guest asked and was not answered, and gives it to the successor (`UBLK_F_USER_RECOVERY_REISSUE`): a guest writing
/// through a handoff is told of no failure.
#[test]
fn a_request_in_flight_over_a_handoff_is_answered_by_the_successor() {
    for seed in 1..=8 {
        let mut steps = vec![create()];
        for k in 0..400u32 {
            steps.push(
                json!([if k == 0 { 10_000 } else { 5 }, {"Guest": [0, {"Write": {"page": 32 * k, "pages": PAGES, "fua": false, "fill": "Own"}}]}]),
            );
        }
        steps.push(chaos(11_000, handoff()));
        let h = history("handoff-reissue", seed, &steps).0;
        assert_eq!(boots(&h), vec![1, 2], "seed {seed}: {h:?}");
        let lost = (2..402u64).filter(|&w| answer(&h, w).is_none_or(|a| a.0 != "Ok")).count();
        assert_eq!(lost, 0, "seed {seed}: {h:?}");
    }
}

#[test]
fn a_successor_that_dies_leaves_the_daemon_serving() {
    let mut cut = 0;
    for seed in 1..=8 {
        let kill = chaos(20, json!({"KillSuccessor": {"node": 0}}));
        let h = across_a_restart("successor-dies", seed, false, &[chaos(30_000, handoff()), kill]);
        // Whether it died in time is the seed's: then the daemon never changed.
        if boots(&h) == vec![1] {
            cut += 1;
            serves_on("successor-dies", &h);
        }
    }
    assert!(cut > 0, "no seed killed the successor under way");
}

#[test]
fn a_daemon_killed_during_its_handoff_restarts_on_its_disk() {
    for seed in 1..=8 {
        let kill = chaos(20, json!({"Kill": {"node": 0, "down_ms": 500}}));
        let h = across_a_restart("killed-in-handoff", seed, true, &[chaos(30_000, handoff()), kill]);
        serves_on("killed-in-handoff", &h);
    }
}

#[test]
fn a_stop_drains_and_the_next_daemon_serves() {
    for seed in 1..=4 {
        let h = across_a_restart("stop", seed, false, &[chaos(30_000, json!({"Stop": {"node": 0}}))]);
        assert_eq!((downs(&h), boots(&h)), (vec!["Whole"], vec![1, 2]), "seed {seed}: {h:?}");
        serves_on("stop", &h);
    }
}

#[test]
fn a_stop_that_cannot_drain_keeps_the_durable_writes_on_disk() {
    for seed in 1..=4 {
        let cut = chaos(29_000, json!({"Link": {"node": 0, "what": "Down", "for_ms": 100_000}}));
        let stop = chaos(1000, json!({"Stop": {"node": 0}}));
        let mut first = write(10_000);
        first[1]["Guest"][1]["Write"]["fua"] = json!(true);
        let mut steps = vec![create(), first, read(200_000), write(10), flush(10), read(10)];
        steps.extend([cut, stop]);
        let h = history("stop-undrained", seed, &steps).0;
        assert_eq!(downs(&h), vec!["Whole"], "seed {seed}: {h:?}");
        assert_eq!(answer(&h, 3).map(|a| a.0), Some(&written(2)), "seed {seed}: a durable write: {h:?}");
        assert_eq!(answer(&h, 5).map(|a| a.0), Some(&json!("Ok")), "seed {seed}: the flush: {h:?}");
        assert_eq!(answer(&h, 6).map(|a| a.0), Some(&written(4)), "seed {seed}: {h:?}");
    }
}

/// A crashed daemon is sent nothing: what it recovered from its disk has to take a write and flush it.
#[test]
fn a_restarted_daemon_flushes_without_being_told_anything() {
    let h = across_a_restart("killed", 1, true, &[chaos(30_000, json!({"Kill": {"node": 0, "down_ms": 1000}}))]);
    assert_eq!(boots(&h), vec![1, 2]);
    serves_on("killed", &h);
}

/// The daemon dies between the tomb and the index delete of the cut it forked from. The collector takes the snapshot and the tomb, which leaves an
/// index entry naming nothing until its grace is over: the leftover `ARCHITECTURE.md` documents, not lost data. Red when `check/storage.rs` excuses no leftover.
#[test]
fn an_index_entry_left_by_a_delete_that_died_is_not_lost_data() {
    let fork = json!([12_000, {"Control": [1, {"Fork": {"on": 0, "from": {"Volume": 0}}}]}]);
    let kill = json!({"Kill": {"node": 0, "down_ms": 1000}});
    // A run of a long grace takes the snapshot and leaves the entry, which is younger; the settle's runs take that too.
    let long = json!([60_000, {"Gc": {"grace_ms": 86_400_000}}]);
    let h = collects("gc-leftover", 1, &[create(), write(10_000), fork, chaos(12_570, kill), long]);
    let dangling = |f: &Value| f["via"].as_str().is_some_and(|v| v.starts_with("snapshot-index:"));
    let left = |settled: bool| {
        let stored = h.iter().map(|e| &e["what"]["Stored"]).find(|s| s["settled"] == settled).expect("a run");
        stored["findings"].as_array().expect("findings").iter().any(dangling)
    };
    assert!(left(false), "the kill no longer lands between the two: {h:?}");
    assert!(!left(true), "the collector leaves the entry");
}

/// 48 MiB in parts that share a narrow link: the snapshot is late, and is taken. v0.12.0 waited for each part as if it were alone and answered 500.
#[test]
fn a_snapshot_over_a_narrow_link_is_late_and_taken() {
    let mut steps = vec![create(), chaos(10_000, json!({"Link": {"node": 0, "what": {"Narrow": {"kib_s": 1536}}, "for_ms": 300_000}}))];
    for n in 0..16 {
        let gap = if n == 0 { 11_000 } else { 0 };
        steps.push(json!([gap, {"Guest": [0, {"Write": {"page": n * 768, "pages": 768, "fua": false, "fill": "Noise"}}]}]));
    }
    steps.push(json!([12_000, {"Control": [0, "Snapshot"]}]));
    let step = steps.len() as u64;
    let (h, _) = history("narrow", 1, &steps);
    let (said, _) = answer(&h, step).expect("an answer");
    assert!(!said["Snapshot"].is_null(), "{said}");
}

/// Every fault at once on a busy volume, over 500 seeds, each run twice.
#[test]
fn every_fault_repeats() {
    let link = |what: Value| json!({"Link": {"node": 0, "what": what, "for_ms": 2000}});
    let faults = [
        json!({"Stall": {"node": 0, "for_ms": 3000}}),
        json!({"Kill": {"node": 0, "down_ms": 500}}),
        json!({"PowerLoss": {"node": 0, "down_ms": 500}}),
        json!({"DiskFull": {"node": 0, "for_ms": 1000}}),
        json!({"FailSyncs": {"node": 0, "n": 2}}),
        json!({"ClockSkew": {"node": 0, "ms": -60_000}}),
        json!({"Handoff": {"node": 0}}),
        json!({"KillSuccessor": {"node": 0}}),
        json!({"Stop": {"node": 0}}),
        json!({"FailReads": {"node": 0, "n": 4}}),
        json!({"FlipBits": {"node": 0, "n": 8}}),
        link(json!({"Errors": {"one_in": 2}})),
        link(json!({"LostReplies": {"one_in": 2}})),
        link(json!({"Slow": {"ms": 500}})),
        link(json!({"Narrow": {"kib_s": 2048}})),
        link(json!("Down")),
        json!({"LoseDisk": {"node": 0, "down_ms": 500}}),
    ];
    let mut steps = vec![create()];
    for _ in 0..faults.len() {
        steps.extend([write(400), flush(100), read(400)]);
    }
    steps.extend(faults.into_iter().map(|f| chaos(1500, f)));
    let next = std::sync::atomic::AtomicU64::new(0);
    std::thread::scope(|s| {
        for _ in 0..std::thread::available_parallelism().map_or(1, usize::from) {
            s.spawn(|| {
                loop {
                    let seed = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    if seed >= 500 {
                        break;
                    }
                    assert_eq!(history("every", seed, &steps).1, history("every", seed, &steps).1, "seed {seed}");
                }
            });
        }
    });
}

/// Each flip says what it hit: a page only in a volume's two data files.
#[test]
fn a_flipped_bit_names_the_file_it_hit() {
    let flip = json!({"FlipBits": {"node": 0, "n": 64}});
    let steps = [create(), write(10_000), flush(10), chaos(12_000, flip)];
    let mut pages = 0;
    let mut others = 0;
    for seed in 0..5 {
        let (h, _) = history("rotted", seed, &steps);
        for hit in h.iter().map(|e| &e["what"]["Rotted"]).filter(|r| !r.is_null()) {
            let file = hit["file"].as_str().expect("a file");
            let data = file == "vol-0.cache" || file == "vol-0.flushing";
            assert_eq!(!hit["page"].is_null(), data, "{hit}");
            assert_eq!(hit["vol"] == 0, file.starts_with("vol-0."), "{hit}");
            assert!(hit["page"].as_u64().is_none_or(|p| p < u64::from(PAGES)), "{hit}");
            pages += usize::from(data);
            others += usize::from(!data);
        }
    }
    assert!(pages > 0 && others > 0, "{pages} flips in data, {others} elsewhere");
}
