//! Clients: channels, balancing, resolvers, keep-alive, and what a call reports
//! when it ends.
//!
//! One test binary per area: fewer binaries build and link faster. Each module
//! was a test file of its own.

mod authority;
mod balance;
mod calm_while_idle;
#[cfg(feature = "tls")]
#[path = "../certs/mod.rs"]
mod certs;
mod channel_api;
mod channel_config;
mod channelz_tls;
mod client;
mod client_builders;
mod client_call_type;
mod client_channelz;
mod client_events;
mod client_on_end;
mod close;
mod close_while_waiting;
#[path = "../common/mod.rs"]
mod common;
// The fake DNS server, here rather than in `common`: other crates include
// `common`, and only this one has the `dns-records` feature. It names the
// runtime as `super::rt`.
#[cfg(feature = "dns-records")]
#[path = "../common/dns.rs"]
#[allow(dead_code)]
mod dns;
#[cfg(feature = "dns-records")]
use grpc_compio::rt;
mod config_selector;
mod credentials;
mod decode_errors;
#[cfg(feature = "dns-records")]
mod dns_srv;
mod drain_reconnect;
mod dualstack;
mod error_paths;
mod health_check;
mod health_no_service_log;
mod idle;
mod intercepted_service;
mod interceptors;
mod keepalive;
mod keepalive_pings;
mod lb_api;
mod lb_driven;
mod lb_policies;
mod limits;
mod local_address;
mod method_path;
mod observer;
mod per_call_credentials_filters;
mod pick_authority;
mod pick_wait;
mod propagation;
mod proxy;
mod proxy_env_invalid;
mod proxy_unresolvable;
mod remote_addr;
mod resolver;
mod resolver_config_dropped;
mod retry;
mod routed;
mod scheme;
mod settings;
mod slot_aware;
mod small_frames;
mod steering;
mod steering_idle;
mod steering_limit;
mod targets;
mod timeout;
mod tracked_channel;
mod user_agent;
mod wire_errors;
