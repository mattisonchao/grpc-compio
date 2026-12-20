//! Black-box end-to-end scenarios for grpc-compio on
//! [compio-sim](https://github.com/mattisonchao/compio-sim): gRPC clusters
//! built with the public API and the simulation layer
//! (`grpc_compio::rt::sim`), under network faults, crashes, partitions and
//! RPC fault rules, each checking an invariant across many seeds. Every seed
//! replays.
//!
//! The scenarios are in `tests/scenarios` and run only under
//! `RUSTFLAGS="--cfg compio_sim"`; without it the test binary is empty. This
//! library has no code: unit and integration tests run on real compio, in
//! their own crates.
//!
//! Not published.
