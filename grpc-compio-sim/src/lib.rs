//! Simulation scenarios that span several grpc-compio crates.
//!
//! The deterministic runtime itself lives in `grpc_compio::rt::sim` and is
//! compiled with `RUSTFLAGS="--cfg grpc_compio_sim"`.
//! This crate holds larger scenarios on top of it, such as a whole cluster of
//! servers and clients. Not published.
