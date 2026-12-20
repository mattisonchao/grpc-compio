//! gRPC over HTTP/3 (gRFC G2), on compio-quic and h3, behind the `http3`
//! feature: what the client and the server share. The server's side is in
//! `crate::server::http3`, the client's in `crate::client::http3`.

/// The ALPN protocol of HTTP/3.
pub(crate) const ALPN: &[u8] = b"h3";

// The server issues the IDs and the client steers its Initial with them;
// a build with one side leaves the other side's half unused.
#[cfg_attr(not(all(feature = "client", feature = "server")), allow(dead_code))]
pub(crate) mod cid;
#[cfg(feature = "server")]
// The program is attached on Linux only; elsewhere only its tests use it.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(crate) mod reuseport;
