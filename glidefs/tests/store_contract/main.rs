//! The object-store contract: spec, fault store, checker, conformance suite, mutants. See `spec.rs` for the clauses and
//! `docs/STORE_CONTRACT.md` for who relies on each.
use glidefs::metastore::dynamo::DdbApi;
use glidefs::metastore::firestore::FsApi;
mod backend;
mod checker;
mod fault_store;
mod fs_tests;
mod live;
mod mem_ddb;
mod mem_fs;
mod ddb_tests;
mod meta_tests;
mod spec;
mod suite;
mod tests;
