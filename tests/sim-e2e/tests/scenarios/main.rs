//! Black-box end-to-end scenarios on compio-sim: gRPC clusters built from
//! grpc-compio's public API and its simulation layer (`rt::sim`), under
//! network faults, crashes, partitions and RPC fault rules, each checking an
//! invariant across many seeds, every seed replayable.
//!
//! compio-sim only (`RUSTFLAGS="--cfg compio_sim"`); without the cfg this
//! binary is empty.
#![cfg(compio_sim)]

mod bridge;
mod by_message;
mod certs;
mod chaos;
mod cluster;
mod discovery;
mod endpoints;
mod example_kv;
mod fail_over;
mod fault;
mod forward;
mod handoff;
mod health;
mod held_port;
mod history;
mod http1;
mod http_server;
mod otel;
mod placements;
mod redirect;
mod shielded;
mod sites;
mod slot_lanes;
mod slots;
mod steering;
mod stress;
mod timing;
mod xds;
mod xds_nack;
