// A `Checked` the store never applied is not a version this writer owns: there is no `Owned::applied`.
use glidefs_kernels::head_kernel::{Checked, Owned};

fn forge(c: &Checked) -> Owned {
    Owned::applied(c)
}

fn main() {}
