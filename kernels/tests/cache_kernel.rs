//! `glidefs_kernels::cache_kernel` as `BaseCache::fetch` calls it. Red under `mut_cache_serves_without_revalidation` and
//! `mut_cache_keeps_on_200` (`cargo test -p glidefs-kernels --features mut_x --test cache_kernel`).

use glidefs_kernels::cache_kernel::{Act, Reply, serve};

/// An entry is served only on a 304.
#[test]
fn an_entry_is_used_only_on_a_not_modified() {
    assert_eq!(serve(true, Reply::NotModified), Act::Use);
    assert_ne!(serve(true, Reply::Body { base: true }), Act::Use);
    assert_ne!(serve(true, Reply::Body { base: false }), Act::Use);
    assert_ne!(serve(true, Reply::Absent), Act::Use);
    assert_ne!(serve(false, Reply::NotModified), Act::Use);
}

/// A body replaces the entry it was sent against, if it is a Base; a non-Base body evicts it.
#[test]
fn a_body_replaces_or_evicts() {
    assert_eq!(serve(true, Reply::Body { base: true }), Act::Replace);
    assert_eq!(serve(false, Reply::Body { base: true }), Act::Replace);
    assert_eq!(serve(true, Reply::Body { base: false }), Act::Evict);
    assert_eq!(serve(false, Reply::Body { base: false }), Act::Evict);
    assert_eq!(serve(true, Reply::Absent), Act::Evict);
}
