//! gRPC over HTTP/3 (gRFC G2), on compio-quic and h3, behind the `http3`
//! feature: what the client and the server share. The server's side is in
//! `crate::server::http3`, the client's in `crate::client::http3`.

/// The ALPN protocol of HTTP/3.
pub(crate) const ALPN: &[u8] = b"h3";
