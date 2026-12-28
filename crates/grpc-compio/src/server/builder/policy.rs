use super::*;

impl Server {
    /// Where the server records its metrics outside calls ([gRFC A79]):
    /// gRFC A118's `grpc.server.tls.handshakes`, as a stats plugin such as
    /// `grpc-compio-otel`'s `OtelMetrics` records them (the same recorder an
    /// [`Endpoint::metrics_recorder`](crate::client::Endpoint::metrics_recorder)
    /// takes). Recorders [registered globally](crate::metrics::register_recorder)
    /// that take servers record too.
    ///
    /// [gRFC A79]: https://github.com/grpc/proposal/blob/master/A79-non-per-call-metrics-architecture.md
    pub fn metrics_recorder(
        mut self,
        recorder: std::sync::Arc<dyn crate::metrics::MetricsRecorder>,
    ) -> Self {
        self.config.metrics_recorder = Some(Recorder(recorder));
        self
    }

    /// The most connections each slot serves at once, as gRPC C++'s
    /// `GRPC_ARG_MAX_ALLOWED_INCOMING_CONNECTIONS`. Past it, a new
    /// connection is closed as soon as it is accepted, before TLS or HTTP/2,
    /// so its client fails fast and can try another server. Every
    /// connection counts until it has closed: handshaking, serving and
    /// draining. Default: no limit.
    ///
    /// The limit is per slot: a server on `n`
    /// [`Slots`](crate::server::Slots) serves up to `n` times as many. A connection is
    /// served whole by the slot that accepted it, so that slot is the one
    /// its cost lands on; calls [routed](Self::route_by) to other slots
    /// count on the connection where it was accepted, not as connections
    /// elsewhere. Applies to the HTTP/2 listeners (TCP, Unix, in-process),
    /// not to HTTP/3.
    pub fn max_connections(mut self, max: impl Into<Option<usize>>) -> Self {
        self.config.max_connections = max.into();
        self
    }

    /// The most calls each connection runs at once, as tonic's
    /// `concurrency_limit_per_connection`. A call that arrives while `limit`
    /// run on its connection waits, in the order calls came, until one
    /// ends; its deadline runs while it waits, and one that passes ends it
    /// `DeadlineExceeded` before its handler ever runs. At most
    /// [`queue_limit_per_connection`](Self::queue_limit_per_connection)
    /// calls wait; past that, a new call is shed with `RESOURCE_EXHAUSTED`
    /// (see [`load_shed`](Self::load_shed)). Default: no limit.
    ///
    /// Unlike [`max_concurrent_streams`](Self::max_concurrent_streams),
    /// which the client must respect (it opens no stream past it), this
    /// limit is the server's own: waiting calls are open streams the
    /// client counts as in flight. Calls [routed](Self::route_by) to
    /// another slot count on the connection they arrived on, until they
    /// end there. HTTP/2 only.
    pub fn concurrency_limit_per_connection(mut self, limit: impl Into<Option<usize>>) -> Self {
        self.config.concurrency_limit = limit.into();
        self
    }

    /// How many calls may wait on one connection behind
    /// [`concurrency_limit_per_connection`](Self::concurrency_limit_per_connection).
    /// Default: as many as the limit lets run. `0` sheds every call past the
    /// limit at once, as tonic's `load_shed` in front of its concurrency
    /// limit does. Without a limit, no call waits and this does nothing.
    pub fn queue_limit_per_connection(mut self, max: impl Into<Option<usize>>) -> Self {
        self.config.max_queued_per_connection = max.into();
        self
    }

    /// When each slot sheds load: turns new calls away at once, with
    /// `RESOURCE_EXHAUSTED`, past a number of running or waiting calls or a
    /// memory budget for request bytes. See
    /// [`LoadShed`]. Default: no limits.
    ///
    /// `RESOURCE_EXHAUSTED` is what gRPC C++ answers when its resource quota
    /// runs out, and what gRPC's status code list gives for a server out of
    /// resources. A shed call never reached its handler, but the server did
    /// see it, so clients don't retry it transparently: only a retry or
    /// hedging policy that lists `RESOURCE_EXHAUSTED` does, honouring the
    /// pushback, if set.
    pub fn load_shed(mut self, shed: LoadShed) -> Self {
        self.config.load_shed = shed;
        self
    }

    /// Compresses responses with the algorithm `level` picks (see
    /// [`CompressionLevel`](crate::codec::CompressionLevel)) among those a
    /// service sends with and the client accepts, in place of the
    /// service's `send_compressed` choice. As gRPC C++'s
    /// `ServerBuilder::SetDefaultCompressionLevel`. Default (and `None`):
    /// no level, so each service's `send_compressed` decides.
    ///
    /// A response's
    /// [`set_compression_level`](crate::Response::set_compression_level)
    /// overrides it. Only services built on
    /// [`Grpc`](super::super::Grpc), as generated ones are, follow it.
    pub fn default_compression_level(
        mut self,
        level: impl Into<Option<crate::codec::CompressionLevel>>,
    ) -> Self {
        self.config.default_compression_level = level.into();
        self
    }

    /// Has `observer` see every call start and end, for metrics, tracing
    /// and logging, after the observers added before it: each one sees
    /// every call. See [`CallObserver`].
    pub fn observer(mut self, observer: impl CallObserver) -> Self {
        self.observer.add(observer);
        self
    }

    /// Makes each call's `grpc.server` span a child of the trace context
    /// its request metadata carries, read with `propagator`, for
    /// distributed tracing (gRFC A72). It runs once per call, before the
    /// handler. `grpc-compio-otel`'s `OtelPropagator` reads OpenTelemetry's
    /// W3C `traceparent` and `grpc-trace-bin`.
    pub fn trace_propagator(mut self, propagator: impl crate::service::TracePropagator) -> Self {
        self.propagator = Some(crate::service::Propagator::new(propagator));
        self
    }

    /// Reports this server to `channelz`: the server on each slot it
    /// serves on, with its calls, its listening socket, and its connections
    /// with their streams and messages. Serve channelz itself with
    /// `grpc-compio-channelz`. Without this, the server counts nothing.
    ///
    /// Calls handed to another slot (see [`route_by`](Self::route_by)) count
    /// on the server of the slot that runs them, but not on the connection
    /// they came in on.
    pub fn channelz(mut self, channelz: &crate::channelz::Channelz) -> Self {
        self.observer.set_channelz(channelz);
        self
    }

    /// Serves over TLS with `config`, instead of plain HTTP/2 (h2c).
    ///
    /// Clients must select HTTP/2 with ALPN, as grpc-go requires. With a
    /// client CA, the client's certificates are available to handlers through
    /// [`Request::peer_certs`](crate::Request::peer_certs).
    ///
    /// # Errors
    ///
    /// [`Error::Tls`] if the identity or the CA doesn't parse;
    /// [`Error::Config`] if the server has a
    /// [`handshaker`](Self::handshaker_with).
    #[cfg(feature = "tls")]
    pub fn tls_config(
        mut self,
        config: crate::transport::tls::ServerTlsConfig,
    ) -> Result<Self, Error> {
        if self.config.handshaker.is_some() {
            return Err(both_secured());
        }
        self.config.tls = Some(config.build()?);
        Ok(self)
    }

    /// Secures each accepted connection with a handshaker that `make` makes
    /// on the slot that accepted it, once for each connection: the way to
    /// serve transport security other than TLS, such as ALTS. See
    /// [`ServerHandshaker`](crate::transport::ServerHandshaker).
    ///
    /// The handshake runs where TLS would: after the
    /// [`connection_gate`](Self::connection_gate), within the
    /// [`handshake_timeout`](Self::handshake_timeout) (which then bounds the
    /// HTTP/2 handshake after it again). Handlers see the handshaker's
    /// [`AUTH_INFO`](crate::transport::ServerHandshaker::AUTH_INFO) through
    /// [`Request::auth_info`](crate::Request::auth_info). A gate that picks
    /// TLS or plaintext for a connection overrides the handshaker for it.
    /// HTTP/3 needs TLS, so a server with a handshaker can't serve it.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] if the server has a
    /// [`tls_config`](Self::tls_config): a connection is secured once.
    pub fn handshaker_with<H, F>(mut self, make: F) -> Result<Self, Error>
    where
        H: crate::transport::ServerHandshaker,
        F: Fn() -> H + Send + Sync + 'static,
    {
        #[cfg(feature = "tls")]
        if self.config.tls.is_some() {
            return Err(both_secured());
        }
        self.config.handshaker = Some(crate::transport::handshake::ServerHandshakerSource::server(
            make,
        ));
        Ok(self)
    }

    /// Local credentials: serves only peers on this machine, over a Unix
    /// domain socket, an in-process transport or loopback TCP, and closes
    /// any other connection as soon as it is accepted.
    ///
    /// Handlers see [`AuthKind::Local`](crate::credentials::AuthKind::Local)
    /// through [`Request::auth_info`](crate::Request::auth_info), with
    /// privacy and integrity on Unix sockets and in-process transports, and
    /// no security on loopback TCP, as gRPC rates them. With
    /// [`tls_config`](Self::tls_config) as well, connections still use TLS
    /// and report it.
    ///
    /// Off by default.
    pub fn local_credentials(mut self, enabled: bool) -> Self {
        self.config.local_only = enabled;
        self
    }

    /// Has `gate` decide, for each accepted connection, whether to serve it,
    /// with which TLS, which [`CallFilter`](crate::server::__internal::CallFilter) checks its
    /// calls, and which [`Drain`](crate::server::__internal::Drain) ends it: per-connection
    /// configuration, as an xDS-enabled server (gRFC A36) picks a filter
    /// chain for each connection. HTTP/2 only.
    #[doc(hidden)] // Unstable: see `server::__internal`.
    pub fn connection_gate(mut self, gate: impl super::super::gate::ConnectionGate) -> Self {
        self.config.gate = Some(Gate(Rc::new(gate)));
        self
    }

    /// Accepts or refuses each new call from its head, before anything else
    /// is spent on it: see [`CallFilter`]. It runs on the slot that accepted
    /// the call, after the connection's own filter (from a
    /// [`connection_gate`](Self::connection_gate)) and before the call is
    /// handed to its owner slot, on every transport. Replaces any earlier
    /// filter.
    ///
    /// ```
    /// use grpc_compio::Status;
    /// use grpc_compio::server::{IncomingCall, Server};
    ///
    /// let server = Server::builder().call_filter(|call: &IncomingCall<'_>| {
    ///     if call.metadata().contains_key("x-tenant") {
    ///         Ok(())
    ///     } else {
    ///         Err(Status::permission_denied("no tenant"))
    ///     }
    /// });
    /// ```
    #[doc(hidden)] // Unstable: see `server::__internal`.
    pub fn call_filter(mut self, filter: impl CallFilter) -> Self {
        self.call_filter = Some(Filter(Rc::new(filter)));
        self
    }

    /// Has `check` say who sends each call, before the call goes anywhere:
    /// see [`Authenticate`], which says when to use it rather than a
    /// [`call_filter`](Self::call_filter) or an interceptor. It may wait, and
    /// what it adds to the call's extensions reaches the handler, also on
    /// another slot and across a [`ServerBridge`](crate::server::ServerBridge).
    /// It runs on every transport, on the slot that accepted the call, after
    /// the call filters and before the router; none of the call's body is
    /// read before it is done.
    ///
    /// A call that crossed a bridge isn't checked again, if the server it
    /// arrived at checked it; if that one has no check, this one checks it.
    ///
    /// A server has one check. A second is [`Error::Config`] when the server
    /// starts, so that none is dropped by accident.
    pub fn authenticate(mut self, check: impl Authenticate) -> Self {
        self.authenticate_twice = self.authenticate.is_some();
        self.authenticate = Some(Check::new(check));
        self
    }

    /// Checks every call against `policy` before its handler
    /// runs, and fails those it denies with `PermissionDenied`, without
    /// telling the client which rule denied it. The check comes before the
    /// method is looked up, so a denied client can't learn which services
    /// exist. Call again to add more policies: a call must pass every one,
    /// as a chain of xDS RBAC filters. See [`authz`](crate::authz).
    ///
    /// Principals match only over TLS, against the client's certificate:
    /// see [`ServerTlsConfig::client_ca_root`](crate::transport::ServerTlsConfig::client_ca_root).
    pub fn authorization_policy(mut self, policy: crate::authz::AuthorizationPolicy) -> Self {
        self.authz.push(policy);
        self
    }

    /// Checks every call against the policy `watcher` read last, as
    /// [`authorization_policy`](Self::authorization_policy) does with a
    /// fixed one: a policy file that can change while the server runs
    /// (gRFC A43's file watcher). The watcher's file is read again every
    /// refresh interval while the server serves; a new policy decides the
    /// calls that start after it is read. Clone the watcher into each
    /// slot's server: one of them reads the file for all.
    pub fn authorization_policy_watcher(
        mut self,
        watcher: crate::authz::PolicyFileWatcher,
    ) -> Self {
        self.authz.push_watcher(watcher);
        self
    }

    /// What happens when a handler panics. With the default,
    /// [`HandlerPanics::Answer`], the call ends `Unknown` (gRPC C++'s
    /// "Unexpected error in RPC handling"), the panic is logged with
    /// `tracing::error!` (method and message), and the server keeps serving.
    /// With [`HandlerPanics::Propagate`], the call ends the same way, then
    /// the panic resumes on the slot that served it, so that slot's `serve`
    /// future panics with it: fail fast, for state the handler may have left
    /// half-updated.
    ///
    /// Either way the client never sees success for a call whose handler
    /// panicked, and the panic hook (which prints it) still runs.
    pub fn handler_panics(mut self, mode: HandlerPanics) -> Self {
        self.handler_panics = mode;
        self
    }

    /// Has every call the server serves go through `interceptor`, after the
    /// interceptors added before it: the first added is the outermost.
    /// Interceptors of the router (see [`Router::interceptor`]) come after
    /// these. See [`Interceptor`](crate::service::Interceptor).
    ///
    /// ```
    /// use grpc_compio::server::Call;
    /// use grpc_compio::service::{Interceptor, Next};
    /// use grpc_compio::Status;
    ///
    /// struct RequireToken;
    ///
    /// impl Interceptor for RequireToken {
    ///     async fn call(&self, call: Call, next: Next<'_>) -> Status {
    ///         match call.headers().get("authorization") {
    ///             Some(_) => next.run(call).await,
    ///             None => Status::unauthenticated("no token"),
    ///         }
    ///     }
    /// }
    ///
    /// let server = grpc_compio::server::Server::builder().interceptor(RequireToken);
    /// ```
    pub fn interceptor(mut self, interceptor: impl Interceptor) -> Self {
        self.interceptors.push(interceptor);
        self
    }

    /// The old name of [`interceptor`](Self::interceptor).
    #[deprecated(since = "0.14.0", note = "renamed to `Server::interceptor`")]
    pub fn layer(self, layer: impl Interceptor) -> Self {
        self.interceptor(layer)
    }

    /// Has `adapter` look at every request before the server checks it as
    /// gRPC: it can turn a request in another HTTP shape (grpc-web, with
    /// `grpc-compio-web`) into a call, or answer it itself. Setting it again
    /// replaces it. See [`HttpAdapter`](super::super::HttpAdapter).
    pub fn http_adapter(mut self, adapter: impl super::super::HttpAdapter) -> Self {
        self.config.adapter = Some(super::super::adapter::Adapter(Rc::new(adapter)));
        self
    }

    /// Lets connections speak HTTP/1.1 as well as HTTP/2, as tonic's
    /// setting of the same name. Off by default. With TLS, ALPN offers
    /// `http/1.1` after `h2` and the client's choice decides; without TLS
    /// (or ALPN), the first bytes do.
    ///
    /// HTTP/1.1 carries only the requests the server's
    /// [`http_adapter`](Self::http_adapter) translates, such as grpc-web
    /// from browsers (`grpc-compio-web`); plain gRPC needs HTTP/2, so other
    /// requests are answered `505 HTTP Version Not Supported`. A connection
    /// serves one request at a time, in order, and keeps the connection
    /// between them unless the client asks to close it. Calls run on the
    /// slot that accepted the connection, even with
    /// [`route_by`](Self::route_by). An idle connection closes after the
    /// [`handshake_timeout`](Self::handshake_timeout); a server shutting
    /// down closes it once its call ends.
    #[cfg(feature = "http1")]
    #[cfg_attr(docsrs, doc(cfg(feature = "http1")))]
    pub fn accept_http1(mut self, accept: bool) -> Self {
        self.config.accept_http1 = accept;
        self
    }
}
