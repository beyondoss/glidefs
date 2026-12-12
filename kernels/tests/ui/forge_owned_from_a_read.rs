// There is no constructor from a read: `Owned` is made only inside the kernel (by `attach`, `write` and an adoption).
use glidefs_kernels::head_kernel::{Fresh, Owned};

fn forge(f: Fresh) -> Owned {
    Owned::from_attach(f)
}

fn main() {}
