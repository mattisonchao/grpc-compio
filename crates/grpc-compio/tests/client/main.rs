//! Clients: channels, balancing, resolvers, keep-alive, and what a call reports when it ends.
//!
//! One test binary per area: fewer binaries build and link faster. Each
//! module was a test file of its own; they run on compio and on compio-sim
//! unless they say otherwise.

mod authority;
mod balance;
#[cfg(feature = "tls")]
#[path = "../certs/mod.rs"]
mod certs;
mod client;
mod client_call_type;
mod client_events;
mod client_on_end;
mod client_tap;
mod close;
#[path = "../common/mod.rs"]
mod common;
mod config_selector;
mod core_aware;
mod credentials;
mod decode_errors;
// On compio only until its simulated hosts are ported to compio-sim.
#[cfg(not(compio_sim))]
mod dualstack;
mod idle;
mod keepalive;
mod keepalive_pings;
mod layers;
mod lb_api;
mod lb_policies;
mod method_path;
mod observer;
mod pick_authority;
mod proxy;
mod resolver;
mod retry;
mod settings;
#[cfg(not(compio_sim))]
mod steering;
#[cfg(not(compio_sim))]
mod steering_idle;
// Sockets through a front, on the real clock: compio only.
#[cfg(not(compio_sim))]
mod steering_limit;
mod targets;
mod timeout;
mod wire_errors;
