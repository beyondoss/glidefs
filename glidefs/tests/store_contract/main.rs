//! The object-store contract: spec, fault store, checker, conformance suite, mutants. See `spec.rs` for the clauses and
//! `docs/STORE_CONTRACT.md` for who relies on each.
use glidefs::metastore::dynamo::DdbApi;
mod backend;
mod checker;
mod ddb_tests;
mod fault_store;
mod live;
mod mem_ddb;
mod meta_tests;
mod spec;
mod suite;
mod tests;
