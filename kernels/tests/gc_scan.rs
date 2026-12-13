//! `gc_scan`: the `chunks/` collector reads the heads, then the snapshots, then the manifests (`scan_after`), and with no copy epoch a pass that
//! found a pack nowhere finds it named by no root. The Verus theorem `thm_no_named_pack_is_collected` proves it with no bound; this replays the
//! race the copy epoch fenced (and the fork that follows it) over every interleaving of a pass's LIST and read of each class with the copies,
//! against the real `scan_after`. Red under `mut_scan_heads_last` (the old order): a cut lands between the snapshot and the head reads.
use glidefs_kernels::gc_scan::{scan_after, Class};

/// One world of one pack: head `h0` names it; a cut lands snapshot `s0` (the head may drop the pack from then on); a fork lands head `h1`
/// from `s0`; a promote lands base `b0` from `s0`. Each copy happens at most once. No writer publishes while the pass runs.
#[derive(Clone, Copy, Default)]
struct World {
    h0: bool,
    h1: bool,
    s0: bool,
    b0: bool,
    cut: bool,
    fork: bool,
    promote: bool,
}

/// What the pass LISTed of each class (objects that existed then) and whether it found the pack.
#[derive(Clone, Copy, Default)]
struct Pass {
    listed: [[bool; 2]; 3],
    found: bool,
}

fn idx(c: Class) -> usize {
    match c {
        Class::Heads => 0,
        Class::Snapshots => 1,
        Class::Manifests => 2,
    }
}

/// The objects of a class: (exists-now flags, names-the-pack flags).
fn objs(w: &World, c: Class) -> [(bool, bool); 2] {
    match c {
        Class::Heads => [(true, w.h0), (w.fork, w.h1)],
        Class::Snapshots => [(w.cut, w.s0), (false, false)],
        Class::Manifests => [(w.promote, w.b0), (false, false)],
    }
}

/// Every interleaving of the pass's steps (in the kernel's order) and the copies; true if no schedule ends with the pack named and not found.
fn explore(w: World, p: Pass, steps: &[(Class, bool)], at: usize) -> bool {
    let mut ok = true;
    // A copy or a drop, now.
    if w.h0 || w.h1 || w.s0 {
        if !w.cut && w.h0 {
            // The cut lands its snapshot while the head still names the pack (atomic: the head's flush lock).
            ok &= explore(World { cut: true, s0: true, ..w }, p, steps, at);
        }
        if w.h0 {
            ok &= explore(World { h0: false, ..w }, p, steps, at);
        }
        if w.s0 && !w.fork {
            ok &= explore(World { fork: true, h1: true, ..w }, p, steps, at);
        }
        if w.s0 && !w.promote {
            ok &= explore(World { promote: true, b0: true, ..w }, p, steps, at);
        }
        if w.h1 {
            ok &= explore(World { h1: false, ..w }, p, steps, at);
        }
    }
    // The pass's next step.
    if at < steps.len() {
        let (c, read) = steps[at];
        let mut q = p;
        let i = idx(c);
        for (k, (exists, names)) in objs(&w, c).into_iter().enumerate() {
            if !read {
                q.listed[i][k] = exists;
            } else if q.listed[i][k] && names {
                q.found = true;
            }
        }
        ok &= explore(w, q, steps, at + 1);
    } else {
        let named = w.h0 || w.h1 || w.s0 || w.b0;
        ok &= p.found || !named;
    }
    ok
}

/// The kernel's order, as LIST and read steps.
fn steps() -> Vec<(Class, bool)> {
    let mut v = Vec::new();
    let mut prev = None;
    while let Some(c) = scan_after(prev) {
        v.push((c, false));
        v.push((c, true));
        prev = Some(c);
    }
    v
}

#[test]
fn a_cut_between_the_snapshot_and_the_head_reads_is_found() {
    let s = steps();
    assert_eq!(s.len(), 6, "three classes, each listed then read");
    let w = World { h0: true, ..World::default() };
    assert!(explore(w, Pass::default(), &s, 0), "some schedule of cuts, drops, forks and promotes ends with the pack named and not found");
}

#[test]
fn the_heads_are_read_first() {
    assert_eq!(scan_after(None), Some(Class::Heads));
    assert_eq!(scan_after(Some(Class::Heads)), Some(Class::Snapshots));
    assert_eq!(scan_after(Some(Class::Snapshots)), Some(Class::Manifests));
    assert_eq!(scan_after(Some(Class::Manifests)), None);
}

#[test]
fn a_pack_nothing_names_is_found_by_no_root() {
    let s = steps();
    assert!(explore(World::default(), Pass::default(), &s, 0), "nothing names the pack: no schedule has anything to miss");
}

/// The pass record's rules (`gc_pass::on_put_rec` / `on_amb_rec` / the phase-4 recheck): begin on an applied PUT, or an ambiguous one the read-back found.
#[test]
fn the_record_begins_and_stands_only_as_gc_pass_does() {
    use glidefs_kernels::gc_pass::PutEnd;
    use glidefs_kernels::gc_scan::{record_begins, record_stands, ReadBack};
    let backs = [ReadBack::Found, ReadBack::Gone, ReadBack::Unreadable];
    for b in backs {
        assert!(record_begins(PutEnd::Applied, b));
        for e in [PutEnd::Exists, PutEnd::Refused, PutEnd::Err] {
            assert!(!record_begins(e, b), "{e:?} began a pass");
        }
        assert_eq!(record_begins(PutEnd::Ambiguous, b), b == ReadBack::Found);
        assert_eq!(record_stands(b), b == ReadBack::Found);
    }
}
