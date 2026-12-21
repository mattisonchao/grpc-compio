use super::*;

impl Endpoint {
    /// Makes calls over HTTP/3 (QUIC) instead of HTTP/2.
    ///
    /// HTTP/3 runs over TLS only: set the client's TLS with
    /// [`tls_config`](Self::tls_config), as for HTTP/2 over TLS; the server
    /// must select `h3` with ALPN. Requests go with the `https` scheme, unless
    /// [`http2_scheme`](Self::http2_scheme) sets another. The
    /// windows apply to QUIC, and QUIC pings keep the connection alive:
    /// every keep-alive interval, or without one every 15 s (or half the
    /// [idle timeout](Self::http3_idle_timeout), if shorter), since QUIC
    /// closes a connection that is quiet for its idle timeout.
    ///
    /// Without this setting, an `https` endpoint starts on HTTP/2 and moves
    /// to HTTP/3 when the server advertises it (`alt-svc: h3=":port"`, as a
    /// grpc-compio server serving both does): new connections to that server
    /// go over HTTP/3, for as long as the advertisement lasts. Calls already
    /// running stay on their connection. If QUIC fails (UDP blocked, no
    /// handshake in half the connect timeout, at most 3 s), the client stays on
    /// HTTP/2 and tries HTTP/3 again after a backoff, from 1 s doubling up
    /// to 5 min. `http3(false)` keeps the endpoint on HTTP/2.
    #[cfg(feature = "http3")]
    pub fn http3(mut self, enabled: bool) -> Self {
        self.http3 = Some(enabled);
        self
    }

    /// Also looks up the target's grpclb balancers in DNS, for the built-in
    /// `dns:` resolver of a channel made with
    /// [`Channel::from_target_with`](super::super::Channel::from_target_with): the
    /// `_grpclb._tcp.<host>` SRV records, each target's addresses, handed to
    /// the policy as [`GrpclbBalancers`](super::super::lb::GrpclbBalancers) (gRFC
    /// A5). Default false, as gRPC C++'s `GRPC_ARG_DNS_ENABLE_SRV_QUERIES`.
    /// See [`DnsResolver::srv_queries`](super::super::resolver::DnsResolver::srv_queries).
    /// A resolver registered for `dns` in place of the built-in one doesn't
    /// see it.
    #[cfg(feature = "dns-records")]
    pub fn dns_srv_queries(mut self, enabled: bool) -> Self {
        self.dns_srv_queries = enabled;
        self
    }

    /// Whether the built-in `dns:` resolver looks up grpclb SRV records.
    #[cfg(feature = "dns-records")]
    pub(crate) fn has_dns_srv_queries(&self) -> bool {
        self.dns_srv_queries
    }

    /// How long an HTTP/3 (QUIC) connection may stay quiet before it
    /// closes: no packet either way, keep-alive PINGs included. Default
    /// 30 s; `None`, zero, or more than a year never closes a quiet
    /// connection. QUIC uses the lower of the client's and the server's
    /// timeouts. The client pings to keep its connections from going idle
    /// (see [`http3`](Self::http3)).
    #[cfg(feature = "http3")]
    pub fn http3_idle_timeout(mut self, timeout: impl Into<Option<Duration>>) -> Self {
        self.http3_quic.idle_timeout = timeout.into();
        self
    }

    /// The congestion controller of the HTTP/3 (QUIC) connections, for
    /// what the client sends. Default [`CongestionControl::Cubic`](crate::transport::CongestionControl::Cubic).
    #[cfg(feature = "http3")]
    pub fn http3_congestion_control(
        mut self,
        control: crate::transport::CongestionControl,
    ) -> Self {
        self.http3_quic.congestion = control;
        self
    }

    /// Sends calls safe to repeat in HTTP/3 0-RTT early data when the
    /// client resumes a TLS session with the server (from an earlier
    /// connection of this endpoint), saving the handshake's round trip.
    /// Off by default; the server must take early data too
    /// ([`Server::http3_early_data`](crate::server::Server::http3_early_data)).
    ///
    /// An attacker can replay early data, so only a call marked
    /// [idempotent](crate::Request::set_idempotent) goes out before the
    /// handshake completes: generated clients mark the methods whose proto
    /// `idempotency_level` is `NO_SIDE_EFFECTS` or `IDEMPOTENT`. Every
    /// other call waits for the handshake. If the server turns the early
    /// data down, the calls sent in it are retried once after the
    /// handshake, as a refused stream is. Only an endpoint with one address
    /// dials in 0-RTT: with several, the dials race (Happy Eyeballs), and an
    /// early one would win whether its address answers or not.
    #[cfg(feature = "http3")]
    pub fn http3_early_data(mut self, enabled: bool) -> Self {
        self.http3_early_data = enabled;
        self
    }

    /// Whether HTTP/3 sends safe calls in 0-RTT early data.
    #[cfg(feature = "http3")]
    pub(crate) fn early_data(&self) -> bool {
        self.http3_early_data
    }

    /// Whether this dial may send early data: not the one right after the
    /// server turned it down.
    #[cfg(feature = "http3")]
    pub(crate) fn dial_early(&self) -> bool {
        use std::sync::atomic::Ordering;
        self.http3_early_data && !self.early_turned_down.swap(false, Ordering::Relaxed)
    }

    /// Tells the next dial the server turned the early data down.
    #[cfg(feature = "http3")]
    pub(crate) fn early_turned_down(&self) -> std::sync::Arc<std::sync::atomic::AtomicBool> {
        self.early_turned_down.clone()
    }

    /// The QUIC settings of this endpoint's HTTP/3 connections.
    #[cfg(feature = "http3")]
    pub(crate) fn http3_quic(&self) -> crate::transport::http3::QuicTuning {
        self.http3_quic
    }

    /// Whether calls go over HTTP/3 only.
    #[cfg(feature = "http3")]
    pub(crate) fn is_http3(&self) -> bool {
        self.http3 == Some(true)
    }

    /// The server's authority (`host:port`), the key of what it advertised,
    /// when this endpoint may move to HTTP/3 on its advertisement.
    #[cfg(feature = "http3")]
    pub(crate) fn discovery_key(&self) -> Option<String> {
        if self.http3.is_some() || !self.is_tls() || !matches!(self.target, Target::Tcp) {
            return None;
        }
        Some(self.uri.authority()?.to_string())
    }
}
