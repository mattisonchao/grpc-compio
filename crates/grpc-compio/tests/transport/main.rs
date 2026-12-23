//! Transports and what rides on them: TCP, Unix sockets, in-process, TLS,
//! compression and HTTP/3.
//!
//! One test binary per area: fewer binaries build and link faster. Each module
//! was a test file of its own.

mod adaptive_window;
#[cfg(feature = "tls")]
#[path = "../certs/mod.rs"]
mod certs;
#[path = "../common/mod.rs"]
mod common;
mod compression_client;
mod compression_levels;
mod compression_server;
mod custom;
#[cfg(any(feature = "tls", feature = "http3"))]
mod events;
mod h2_conformance;
mod h2_limits;
mod handshaker;
mod handshaker_shutdown;
#[cfg(feature = "tls")]
mod handshaker_tls;
#[cfg(feature = "http3")]
mod http3;
#[cfg(feature = "http3")]
mod http3_addr;
#[cfg(feature = "http3")]
mod http3_authenticate;
#[cfg(feature = "http3")]
mod http3_both;
#[cfg(feature = "http3")]
mod http3_bridge;
#[cfg(feature = "http3")]
mod http3_discovery;
#[cfg(feature = "http3")]
mod http3_early;
#[cfg(feature = "http3")]
mod http3_edges;
#[cfg(feature = "http3")]
mod http3_hop;
#[cfg(feature = "http3")]
mod http3_hop_calls;
#[cfg(feature = "http3")]
mod http3_lanes;
#[cfg(feature = "http3")]
mod http3_load_shed;
#[cfg(feature = "http3")]
mod http3_options;
#[cfg(feature = "http3")]
mod http3_rebinding;
#[cfg(feature = "http3")]
mod http3_routing;
#[cfg(feature = "http3")]
mod http3_server;
mod tcp_options;
#[cfg(feature = "tls")]
mod tls;
#[cfg(feature = "tls")]
mod tls_crl_config;
#[cfg(feature = "tls")]
mod tls_edges;
#[cfg(feature = "tls")]
mod tls_security;
#[cfg(feature = "tls")]
mod tls_spiffe_tls12;
#[cfg(feature = "tls")]
mod tls_trust;
mod transports;
#[path = "../common/wire.rs"]
mod wire;
mod write_options;
mod zerocopy;
