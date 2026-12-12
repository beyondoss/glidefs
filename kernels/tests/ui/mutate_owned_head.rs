// An `Owned`'s head cannot be replaced from outside: there is no setter and no public field.
use glidefs_kernels::head_kernel::{Head, Owned};

fn rewrite(o: &mut Owned, h: Head) {
    o.head = h;
}

fn main() {}
