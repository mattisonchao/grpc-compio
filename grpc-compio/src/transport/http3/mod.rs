//! gRPC over HTTP/3 (gRFC G2), on compio-quic and h3. Experimental, behind
//! the `http3` feature.
//!
//! Calls run through the same router and call engine as HTTP/2: an HTTP/3
//! request stream implements the crate's server-stream boundary.

mod server;
mod stream;

/// The ALPN protocol of HTTP/3.
pub(crate) const ALPN: &[u8] = b"h3";

/// Fills in the HTTP/3 ALPN protocol when `tls` names none.
pub(crate) fn with_alpn<T: AlpnProtocols>(mut tls: T) -> T {
    if tls.protocols().is_empty() {
        tls.protocols().push(ALPN.to_vec());
    }
    tls
}

/// A rustls configuration with ALPN protocols.
pub(crate) trait AlpnProtocols {
    fn protocols(&mut self) -> &mut Vec<Vec<u8>>;
}

impl AlpnProtocols for rustls::ServerConfig {
    fn protocols(&mut self) -> &mut Vec<Vec<u8>> {
        &mut self.alpn_protocols
    }
}

impl AlpnProtocols for rustls::ClientConfig {
    fn protocols(&mut self) -> &mut Vec<Vec<u8>> {
        &mut self.alpn_protocols
    }
}
