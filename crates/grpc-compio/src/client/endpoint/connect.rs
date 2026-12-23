use super::*;

impl Endpoint {
    /// Connects now, returning a channel once the connection is up.
    pub async fn connect(&self) -> Result<Channel, Error> {
        let channel = self.connect_lazy();
        channel.ready().await.map_err(Error::Connect)?;
        Ok(channel)
    }

    /// A channel that connects when the first call needs it.
    pub fn connect_lazy(&self) -> Channel {
        Channel::new(self.clone())
    }

    /// Dials with `connector` instead of grpc-compio's own TCP, Unix socket
    /// or in-process dialing: see [`Connector`](super::super::Connector). TLS (with
    /// a [`tls_config`](Self::tls_config)) and HTTP/2 run over the streams
    /// it opens; the URI still names the server (its authority goes in
    /// every call, its host is the TLS server name). The endpoint's proxy
    /// and TCP options don't apply. HTTP/3 needs UDP and doesn't run over a
    /// connector: [`http3(true)`](Self::http3) fails every dial, and the
    /// endpoint never moves to HTTP/3 on a server's advertisement.
    ///
    /// The connector stays on this thread: channels made from the endpoint
    /// on another thread fail their calls with `UNAVAILABLE`. For channels
    /// on several slots, use [`connector_with`](Self::connector_with).
    pub fn connector<C: super::super::Connector>(mut self, connector: C) -> Self {
        self.target = Target::Custom(super::super::connector::ConnectorSource::local(connector));
        self
    }

    /// Dials with a connector that `make` makes on the slot that dials,
    /// once for each connection attempt: for channels on several slots,
    /// since only `make` needs to be `Send`. Otherwise as
    /// [`connector`](Self::connector).
    pub fn connector_with<C, F>(mut self, make: F) -> Self
    where
        C: super::super::Connector,
        F: Fn() -> C + Send + Sync + 'static,
    {
        self.target = Target::Custom(super::super::connector::ConnectorSource::make(make));
        self
    }

    /// Connects now with `connector`, as [`connector`](Self::connector) and
    /// [`connect`](Self::connect).
    pub async fn connect_with_connector<C: super::super::Connector>(
        &self,
        connector: C,
    ) -> Result<Channel, Error> {
        self.clone().connector(connector).connect().await
    }

    /// A channel that dials with `connector` when the first call needs it,
    /// as [`connector`](Self::connector) and
    /// [`connect_lazy`](Self::connect_lazy).
    pub fn connect_with_connector_lazy<C: super::super::Connector>(&self, connector: C) -> Channel {
        self.clone().connector(connector).connect_lazy()
    }

    pub(crate) async fn resolve(&self) -> io::Result<Vec<SocketAddr>> {
        let host = self.uri.host().unwrap_or_default();
        let host = host.trim_start_matches('[').trim_end_matches(']');
        let default_port = if self.is_tls() { 443 } else { 80 };
        let port = self.uri.port_u16().unwrap_or(default_port);
        if let Ok(ip) = host.parse::<IpAddr>() {
            return Ok(vec![SocketAddr::new(ip, port)]);
        }
        rt::lookup_host(host, port).await
    }

    /// Connects through the HTTP CONNECT proxy `proxy` (gRFC A1), whatever
    /// the environment says.
    ///
    /// Without this, a TCP endpoint follows the environment, as gRPC does:
    /// the proxy in `grpc_proxy`, else `https_proxy`, else `http_proxy`
    /// (each also in upper case), unless `no_grpc_proxy` (else `no_proxy`)
    /// lists the endpoint's host. That list takes `*`, domains (which also
    /// cover their subdomains), IP addresses and `ip/prefix` ranges, each
    /// with an optional `:port`.
    ///
    /// Through a proxy, the client sends `CONNECT host:port` for the
    /// endpoint (with `Proxy-Authorization: Basic` when the proxy has a
    /// user), lets the proxy resolve the name, and then runs TLS, when the
    /// endpoint has it, and HTTP/2 through the tunnel. A channel whose
    /// resolver found the address asks for that address instead. HTTP/3,
    /// Unix socket and in-process endpoints never use a proxy.
    ///
    /// `None` connects directly, never through a proxy, whatever the
    /// environment says.
    pub fn proxy(mut self, proxy: impl Into<Option<super::super::Proxy>>) -> Self {
        self.proxy = match proxy.into() {
            Some(proxy) => super::super::proxy::ProxySetting::Explicit(proxy),
            None => super::super::proxy::ProxySetting::Off,
        };
        self
    }

    pub(crate) fn proxy_setting(&self) -> &super::super::proxy::ProxySetting {
        &self.proxy
    }

    pub(crate) fn target(&self) -> &Target {
        &self.target
    }

    /// The connect timeout set, if any.
    pub(crate) fn connect_timeout_setting(&self) -> Option<Duration> {
        self.connect_timeout
    }

    /// The connect timeout set, else the shortest one gRPC gives a dial.
    #[cfg(feature = "http3")]
    pub(crate) fn connect_timeout_value(&self) -> Duration {
        self.connect_timeout
            .unwrap_or(super::super::owner::backoff::MIN_CONNECT_TIMEOUT)
    }

    pub(crate) fn timeout_value(&self) -> Option<Duration> {
        self.timeout
    }

    /// The limits on the calls of a channel made from this endpoint.
    pub(crate) fn call_limits(&self) -> super::super::limit::CallLimits {
        super::super::limit::CallLimits::new(self.concurrency_limit, self.rate_limit)
    }

    pub(crate) fn idle_timeout_value(&self) -> Option<Duration> {
        self.idle_timeout
    }

    pub(crate) fn service_config_value(
        &self,
    ) -> Option<&super::super::service_config::ServiceConfig> {
        self.service_config.as_ref()
    }

    /// The replay buffer limits: per call, and for all the channel's calls.
    pub(crate) fn buffer_limits(&self) -> (usize, usize) {
        (self.per_call_buffer, self.channel_buffer)
    }

    pub(crate) fn keep_alive(&self) -> Option<KeepAlive> {
        self.keep_alive_interval.map(|interval| KeepAlive {
            interval,
            timeout: self.keep_alive_timeout,
            while_idle: self.keep_alive_while_idle,
            max_pings_without_data: self.max_pings_without_data,
        })
    }

    /// Steers each connection to one server slot (`CONNECT slot-K`).
    pub(crate) fn steer(mut self, to: super::super::steering::SteerTo) -> Self {
        self.steer = Some(to);
        self
    }

    pub(crate) fn steering(&self) -> Option<&super::super::steering::SteerTo> {
        self.steer.as_ref()
    }

    /// These settings for the server at `addr` (`host:port`), with the same
    /// scheme: where a slot-aware channel sends calls a redirect named
    /// `addr` for. `None` unless the endpoint dials TCP itself.
    pub(crate) fn at(&self, addr: &Authority) -> Option<Endpoint> {
        if !matches!(self.target, Target::Tcp) {
            return None;
        }
        let mut parts = self.uri.clone().into_parts();
        parts.authority = Some(addr.clone());
        let uri = Uri::from_parts(parts).ok()?;
        Some(Endpoint {
            uri,
            ..self.clone()
        })
    }

    pub(crate) fn max_connections_value(&self) -> usize {
        self.max_connections
    }

    pub(crate) fn stream_window(&self) -> u32 {
        self.stream_window
    }

    pub(crate) fn connection_window(&self) -> u32 {
        self.connection_window
    }

    pub(crate) fn scheme_value(&self) -> Option<&Scheme> {
        self.scheme.as_ref()
    }

    /// The `:scheme` of the calls on this endpoint: the one it was given,
    /// else `https` with TLS and `http` without.
    pub(crate) fn call_scheme(&self) -> Scheme {
        match self.scheme_value() {
            Some(scheme) => scheme.clone(),
            None if self.is_tls() => Scheme::HTTPS,
            None => Scheme::HTTP,
        }
    }

    pub(crate) fn user_agent_value(&self) -> Option<HeaderValue> {
        self.user_agent.clone()
    }
}
