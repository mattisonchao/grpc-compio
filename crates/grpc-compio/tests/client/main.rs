//! Clients: channels, balancing, resolvers, keep-alive, and what a call reports when it ends.
//!
//! One test binary per area: fewer binaries build and link faster. Each
//! module was a test file of its own; they run on compio and under the
//! deterministic runtime unless they say otherwise.

mod balance;
mod client;
mod client_on_end;
#[path = "../common/mod.rs"]
mod common;
mod core_aware;
mod keepalive;
mod resolver;
