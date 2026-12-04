#![allow(clippy::disallowed_methods)] // out of scope: test and benchmark code arranges stores and files; only product code goes through `effects`
//! Compile-fail evidence that a fork reads only what the store returned or acknowledged: node-local data cannot become a `StoreObject`,
//! and the fork's intakes (`fork_entry`, `fork_manifest`) take nothing else.

#[test]
fn node_local_data_is_not_a_store_object() {
    let t = trybuild::TestCases::new();
    t.compile_fail("tests/ui/*.rs");
}
