//! gRPC over HTTP/3 (gRFC G2), on compio-quic and h3, behind the `http3`
//! feature.
//!
//! Calls run through the same router and call engine as HTTP/2: an HTTP/3
//! request stream implements the crate's server-stream boundary. TLS comes
//! from the `tls` feature's configurations, with ALPN `h3`.

#[cfg(feature = "server")]
mod server;
#[cfg(feature = "server")]
mod stream;

/// The ALPN protocol of HTTP/3.
pub(crate) const ALPN: &[u8] = b"h3";
