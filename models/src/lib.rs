//! Stateright models of GlideFS storage protocols. The harness (`store`, `harness`, `recorder`) is protocol-free: a store with the
//! documented S3 Standard semantics, actors that reach it only through single-key calls and one LIST page at a time, and a recorder for
//! the properties. A protocol is a set of actors (`gc`) whose decisions are calls into `glidefs-kernels`, the code production runs.
//! `correspondence` ties each actor step to its production call site.
// Model code: small bounded integers cast freely, and an actor's constructor returns the `Role` it is,
// and a model that cannot continue panics (a test failure), it does not recover.
#![allow(clippy::new_ret_no_self, clippy::cast_possible_truncation, clippy::cast_lossless, clippy::expect_used, clippy::panic)]

pub mod correspondence;
pub mod gc;
pub mod handoff;
pub mod handoff_sites;
pub mod harness;
pub mod recorder;
pub mod store;
pub mod v51;
pub mod writepath;
