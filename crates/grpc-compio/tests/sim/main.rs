//! The gRPC simulation layer, `grpc_compio::rt::sim`: clusters of gRPC
//! nodes and their faults. compio-sim only (`RUSTFLAGS="--cfg compio_sim"`);
//! without the cfg this binary is empty.
#![cfg(compio_sim)]

mod cluster;
#[path = "../common/mod.rs"]
mod common;
mod example_kv;
mod fault;
mod history;
mod timing;
