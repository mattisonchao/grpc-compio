//! Servers: unary and streaming handlers, trailers, connection scaling, serving
//! per slot, slot-routing redirects and CONNECT steering, observers and
//! interceptors.
//!
//! One test binary per area: fewer binaries build and link faster. Each module
//! was a test file of its own.

mod accept_reset;
mod authenticate;
mod authz;
mod bridge;
mod bridge_by_message;
mod builder_debug;
mod call_extensions;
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
mod end_on_shutdown;
#[path = "../transport/events.rs"]
mod events;
mod fence;
mod forward;
mod gate;
mod handler_panic;
mod host_services;
#[cfg(feature = "http1")]
mod http1_backpressure;
#[cfg(feature = "http1")]
mod http1_dispatch;
#[cfg(feature = "http1")]
mod http1_exchange;
#[cfg(feature = "http1")]
mod http1_head_length;
#[cfg(feature = "http1")]
mod http1_limits;
#[cfg(feature = "http1")]
mod http1_serving;
#[cfg(feature = "http1")]
mod http1_shutdown;
mod http_adapter;
#[cfg(feature = "http1")]
mod http_server;
#[cfg(feature = "http1")]
mod http_server_auth;
#[cfg(feature = "http1")]
mod http_server_bodies;
#[cfg(feature = "http1")]
mod http_server_slots;
mod intercepted_service;
mod interceptors;
mod listen_settings;
mod observer;
mod observer_events;
mod one_slot;
mod overload;
mod ping_enforcement;
mod plumbing;
mod redirect;
mod request_authority;
mod restart;
mod route_by_config;
mod send_window;
mod server_streaming;
mod server_unary;
mod shielded;
#[cfg(feature = "http1")]
mod shielded_http1;
#[cfg(feature = "http3")]
mod shielded_http3;
mod shutdown_grace;
mod shutdown_handshaking;
mod slot_lanes;
mod slot_tasks;
mod slots;
mod slots_bridge;
mod slots_edges;
mod slots_mailbox;
mod slots_observer;
mod slots_on_shutdown;
mod slots_serving;
mod slots_start_order;
mod slow_reader;
mod steering;
mod steering_edge;
mod stream_verbs;
mod traced;
mod trailers;
#[path = "../common/wire.rs"]
mod wire;
