// A `Fresh` is made only by `decode`: its field is private.
use glidefs_kernels::head_kernel::{Fresh, Head};

fn forge(h: Head) -> Fresh {
    Fresh { head: h }
}

fn main() {}
