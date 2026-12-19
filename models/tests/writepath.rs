//! The write path's durability contract (`models/src/writepath.rs`): each test is a scenario in which one decision of the write path is
//! load-bearing. Green with the real kernels; red when that decision is mutated (`--features mut_x`, run by `model-run-aws.sh --expect-red`
//! and `scripts/gates/sweep-mutants.sh`). The model calls the kernels production calls, so a mutant of a kernel is a mutant of the model.
#![allow(clippy::expect_used, clippy::panic, clippy::never_loop, clippy::unwrap_used)]
use glidefs_kernels::durability::Transport;
use glidefs_models::writepath::{GOp, Wp};
use stateright::{Checker, Model};

const W0: GOp = GOp::W { blk: 0, fua: false };
const W1: GOp = GOp::W { blk: 1, fua: false };
const F0: GOp = GOp::W { blk: 0, fua: true };
const F1: GOp = GOp::W { blk: 1, fua: true };
const FLUSH: GOp = GOp::Flush;

/// No property is violated in any reachable state; the state count is printed.
fn holds(m: Wp) {
    let m2 = m.clone();
    // Breadth first: a counterexample is the shortest, and its path is rebuilt from the parents (a depth-first one is rebuilt from action
    // indices, which the checker's `eventually` bookkeeping does not tie to the path it judged).
    report(&m2, m.checker().threads(8).spawn_bfs().join());
}

fn report<C: Checker<Wp>>(m: &Wp, c: C) {
    println!("{} unique states, {} generated", c.unique_state_count(), c.state_count());
    for (name, p) in c.discoveries() {
        let acts: Vec<String> = p.clone().into_actions().iter().enumerate().map(|(i, a)| format!("{:>3}. {a:?}", i + 1)).collect();
        let mut v = vec![];
        m.actions(p.last_state(), &mut v);
        for (i, (s, a)) in p.clone().into_vec().iter().enumerate() {
            println!("{:>3}. {:<24} => {}", i, a.as_ref().map_or(String::new(), |a| format!("{a:?}")), m.brief(s));
        }
        panic!("{name}:\n{}\nsettled at end: {}; actions at end: {}\nfinal state: {:?}", acts.join("\n"), m.settled(p.last_state()), v.len(), p.last_state());
    }
}

/// A write acknowledged and then flushed, one crash anywhere.
#[test]
fn an_acknowledged_flush_survives_a_crash() {
    holds(Wp::new(vec![W0, FLUSH], Transport::UserCopy).crashes(1));
}

/// A FUA write on the zero-copy transport (`mut_d2_today`: its FUA bit is dropped).
#[test]
fn a_fua_write_on_the_zero_copy_path_survives_a_crash() {
    holds(Wp::new(vec![F0], Transport::ZeroCopy).crashes(1));
}

/// Two FUA writes share flushes (`mut_d_gc_running_covers`: the flush running when the second arrives answers it).
#[test]
fn two_fua_writes_survive_a_crash() {
    holds(Wp::new(vec![F0, F1], Transport::UserCopy).crashes(1));
}

/// A write, a FLUSH, a rotation and upload in between, a later write and FLUSH, one crash.
#[test]
fn a_write_survives_an_upload_and_a_crash() {
    holds(Wp::new(vec![W0, FLUSH, W0, FLUSH], Transport::UserCopy).crashes(1).cycles(1));
}

/// A sync that fails is never answered as a success (`mut_d_ack_ignores_sync`): the write is lost with the crash and the guest was not told.
#[test]
fn a_failed_sync_is_never_an_acknowledgement() {
    holds(Wp::new(vec![F0], Transport::UserCopy).crashes(1).fails(1));
}

/// A flush cycle fails once, anywhere in it (rotation, the pack PUT, the head CAS, the eviction, the checkpoint, the retiring of the flushing
/// file), is retried, and a crash lands anywhere: no acknowledged write is lost and no read goes backwards.
#[test]
fn a_failed_flush_cycle_loses_no_write() {
    holds(Wp::new(vec![W0, FLUSH], Transport::UserCopy).crashes(1).cycles(2).fails(1).unlink_sync_fails(false));
}

/// A store reply is lost (the PUT or the CAS may have landed) once, in a cycle, with a crash.
#[test]
fn a_lost_store_reply_loses_no_write() {
    holds(Wp::new(vec![W0, FLUSH], Transport::UserCopy).crashes(1).cycles(2).timeouts(1));
}

/// FINDING F1, kept as a test that passes while the bug stands (and goes red the day it is fixed, when it is deleted and the scenario above
/// takes `unlink_sync_fails(true)`).
///
/// The directory fsync after retiring the flushing file fails (`flush.rs`, `retire_flushing_file`): the code logs it, returns `Unlink`, and the
/// next flush cycle finds no flushing file and rotates, overwriting the rotation marker with the new boundary. A crash that loses both the
/// unlink and the new rename leaves the OLD flushing file (empty, from a rotation at sequence 0) beside the NEW marker (sequence 1): recovery
/// reads the WAL's record 1 as written before the rotation (`recopy_verdict`: 1 <= 1) and copies the old file's zeros over the active file's
/// acknowledged bytes. The acknowledged write is read back as zeros.
#[test]
fn bug_repro_a_flushing_files_unsynced_unlink_meets_the_next_rotations_boundary() {
    let m = Wp::new(vec![W0, FLUSH], Transport::UserCopy).crashes(1).cycles(2).fails(1);
    let c = m.clone().checker().threads(8).spawn_bfs().join();
    println!("{} unique states, {} generated", c.unique_state_count(), c.state_count());
    let p = c.discovery("D1 an acknowledged FLUSH's writes and an acknowledged FUA write are read back, after any crash and recovery").expect("the counterexample is gone: the bug is fixed; delete this test");
    for (i, (s, a)) in p.clone().into_vec().iter().enumerate() {
        println!("{:>3}. {:<24} => {}", i, a.as_ref().map_or(String::new(), |a| format!("{a:?}")), m.brief(s));
    }
}
