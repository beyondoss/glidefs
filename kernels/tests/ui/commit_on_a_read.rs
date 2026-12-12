// A commit takes an `Owned` predecessor, never a read: `step_owned(&Fresh, ..)` does not typecheck.
use glidefs_kernels::head_kernel::{Fresh, OwnedEvent, step_owned};

fn commit_on_a_read(f: Fresh, ev: OwnedEvent) {
    let _ = step_owned(&f, &ev);
}

fn main() {}
