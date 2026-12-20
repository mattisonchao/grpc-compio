//! Servers: unary and streaming handlers, trailers, connection scaling, serving per core, core-routing redirects, observers and interceptors.
//!
//! One test binary per area: fewer binaries build and link faster. Each
//! module was a test file of its own; they run on compio and under the
//! deterministic runtime unless they say otherwise.

mod authz;
mod call_head;
mod catch_all;
#[path = "../common/mod.rs"]
mod common;
mod connection_scaling;
mod decode_errors;
mod gate;
mod handler_panic;
mod interceptor;
mod layers;
mod observer;
mod observer_events;
mod overload;
mod per_core;
mod ping_enforcement;
mod redirect;
mod restart;
mod server_streaming;
mod server_unary;
mod stream_verbs;
mod tap;
mod trailers;
