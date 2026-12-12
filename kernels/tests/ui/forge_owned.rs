// An `Owned` cannot be made from a head: its field is private (F2, CE-5).
use glidefs_kernels::head_kernel::{Head, Owned};

fn forge(h: Head) -> Owned {
    Owned { head: h }
}

fn main() {}
