//! gRPC over HTTP/3 (gRFC G2), on compio-quic and h3, behind the `http3`
//! feature: what the client and the server share. The server's side is in
//! `crate::server::http3`, the client's in `crate::client::http3`.

// A server-only build leaves the client's GatedConnection unused.
#[cfg_attr(not(feature = "client"), allow(dead_code))]
pub(crate) mod accept_gate;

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

use std::sync::Arc;
use std::time::Duration;

use compio::quic::congestion::{BbrConfig, CubicConfig, NewRenoConfig};
use compio::quic::{IdleTimeout, TransportConfig};

/// How long a QUIC connection may stay quiet before it closes, by default:
/// 30 s, as quinn's default.
pub(crate) const DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

/// The congestion controller of an HTTP/3 (QUIC) connection, set with
/// `http3_congestion_control` on the
/// [`Server`](crate::server::Server::http3_congestion_control) and the
/// [`Endpoint`](crate::client::Endpoint::http3_congestion_control). Each
/// side controls what it sends.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[non_exhaustive]
pub enum CongestionControl {
    /// CUBIC (RFC 9438), the default, as in Linux TCP and most QUIC stacks.
    #[default]
    Cubic,
    /// NewReno (RFC 9002), QUIC's reference controller.
    NewReno,
    /// BBR, which paces on the measured bandwidth and round-trip time
    /// rather than backing off on each loss. Experimental in the QUIC
    /// stack.
    Bbr,
}

/// The QUIC settings the server and the client share.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct QuicTuning {
    /// `None`: never closes a quiet connection.
    pub(crate) idle_timeout: Option<Duration>,
    pub(crate) congestion: CongestionControl,
}

impl Default for QuicTuning {
    fn default() -> Self {
        Self {
            idle_timeout: Some(DEFAULT_IDLE_TIMEOUT),
            congestion: CongestionControl::default(),
        }
    }
}

impl QuicTuning {
    /// Sets these on a connection's transport config. An idle timeout
    /// longer than a timer takes (a year) means none: quinn arms a timer
    /// for it.
    pub(crate) fn apply(&self, transport: &mut TransportConfig) {
        let idle = self
            .idle_timeout
            .filter(|timeout| *timeout <= crate::util::LONGEST_TIMER)
            .and_then(|timeout| IdleTimeout::try_from(timeout).ok());
        transport.max_idle_timeout(idle);
        match self.congestion {
            CongestionControl::Cubic => {
                transport.congestion_controller_factory(Arc::new(CubicConfig::default()))
            }
            CongestionControl::NewReno => {
                transport.congestion_controller_factory(Arc::new(NewRenoConfig::default()))
            }
            CongestionControl::Bbr => {
                transport.congestion_controller_factory(Arc::new(BbrConfig::default()))
            }
        };
    }
}

#[cfg(all(test, feature = "client", feature = "server"))]
mod tests;
