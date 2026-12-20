//! Servers: unary and streaming handlers, trailers, connection scaling, serving per core, core-routing redirects and CONNECT steering, observers and interceptors.
//!
//! One test binary per area: fewer binaries build and link faster. Each
//! module was a test file of its own; they run on compio and on compio-sim
//! unless they say otherwise.

mod authz;
mod call_filter;
mod call_head;
mod catch_all;
#[cfg(feature = "tls")]
#[path = "../certs/mod.rs"]
mod certs;
#[path = "../common/mod.rs"]
mod common;
mod connection_scaling;
mod decode_errors;
mod gate;
mod handler_panic;
mod host_services;
mod interceptor;
mod layers;
mod observer;
mod observer_events;
mod one_server_per_core;
mod overload;
mod per_core;
mod ping_enforcement;
mod redirect;
mod restart;
mod route_by_config;
mod server_streaming;
mod server_unary;
mod shutdown_grace;
mod shutdown_handshaking;
mod slow_reader;
mod steering;
#[cfg(not(compio_sim))]
mod steering_edge;
mod stream_verbs;
mod trailers;
#[path = "../common/wire.rs"]
mod wire;
