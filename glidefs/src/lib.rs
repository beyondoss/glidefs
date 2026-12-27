#![deny(clippy::disallowed_methods)] // a spawn or fork outside `spawn_gate` (clippy.toml)
#![deny(unsafe_code)]

pub mod circuit_breaker;
pub mod failloud;
pub mod spawn_gate;
#[allow(unsafe_code)] // Tests use env::set_var (unsafe in Rust 2024)
pub mod config;
pub mod block;
pub mod oci;
pub mod sd_notify;
pub mod task;

#[allow(unsafe_code)] // libc socket/bind/connect/sendmsg/recvmsg for SCM_RIGHTS
pub mod handoff;

#[cfg(feature = "test-utils")]
pub mod cli;
pub mod head;
pub mod metastore;
pub mod parse_object_store;
pub mod store_ops;
#[cfg(feature = "test-utils")]
mod storage_compatibility;
