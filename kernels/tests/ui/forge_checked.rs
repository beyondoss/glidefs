// A `Checked` (the only thing a store accepts) is made only by a step: its fields are private.
use glidefs_kernels::head_kernel::{Checked, Head};

fn forge(h: Head) -> Checked {
    Checked { head: h, cond: 0 }
}

fn main() {}
