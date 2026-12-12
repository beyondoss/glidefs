//! Stateright models of GlideFS storage protocols. The harness (`store`, `harness`, `recorder`) is protocol-free: a store with the
//! documented S3 Standard semantics, actors that reach it only through single-key calls and one LIST page at a time, and a recorder for
//! the properties. A protocol is a set of actors (`gc`) whose decisions are calls into `glidefs-kernels`, the code production runs.
//! `correspondence` ties each actor step to its production call site.
pub mod correspondence;
pub mod gc;
pub mod harness;
pub mod recorder;
pub mod store;
