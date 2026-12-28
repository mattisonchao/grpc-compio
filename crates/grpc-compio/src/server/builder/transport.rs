use super::*;

impl Server {
    /// The HTTP/2 window of each stream. Default 1 MiB. Over HTTP/3, the
    /// QUIC stream receive window.
    pub fn initial_stream_window_size(mut self, size: impl Into<Option<u32>>) -> Self {
        if let Some(size) = size.into() {
            self.config.initial_stream_window_size = size;
        }
        self
    }

    /// The HTTP/2 window of each connection. Default 16 MiB. Over HTTP/3,
    /// the QUIC connection receive window.
    pub fn initial_connection_window_size(mut self, size: impl Into<Option<u32>>) -> Self {
        if let Some(size) = size.into() {
            self.config.initial_connection_window_size = size;
        }
        self
    }

    /// Sizes the HTTP/2 windows to each connection's bandwidth-delay
    /// product: stream windows start at the configured size (1 MiB by
    /// default) and grow, up to 16 MiB, while the client sends faster than
    /// they allow; the connection window likewise grows past its configured
    /// size if the estimate does. Windows never shrink below what is
    /// configured, so a fast local link loses nothing. Off by default.
    pub fn http2_adaptive_window(mut self, enabled: impl Into<Option<bool>>) -> Self {
        self.config.adaptive_window = enabled.into().unwrap_or(false);
        self
    }

    /// The address this server listens on: what
    /// [`serve`](crate::server::Router::serve) binds, or
    /// [`Slots`](crate::server::Slots) on every slot (with `SO_REUSEPORT`).
    /// Port 0 binds a port the system picks, the same one on every slot.
    /// A port another socket already listens on fails the start with
    /// [`Error::Bind`](crate::transport::Error::Bind) (`AddrInUse`), on
    /// slots even one that set `SO_REUSEPORT` and would let them in; so does
    /// a UDP port held for HTTP/3. The start first gives such a port a
    /// second to come free, as it does a moment after the process that held
    /// it was killed (with io_uring, the kernel closes a dead process's
    /// sockets a little late).
    ///
    /// A server on slots with a [`bridge`](Self::bridge) may do without: it
    /// then takes only the calls that cross to it.
    pub fn listen(mut self, addr: std::net::SocketAddr) -> Self {
        self.config.listen = Some(addr);
        self
    }

    /// How many connections the kernel queues on the
    /// [`listen`](Self::listen) address while the server hasn't accepted
    /// them yet (`listen`'s backlog), on each socket: on every slot's of
    /// [`Slots`](crate::server::Slots). A client that finds the queue full
    /// waits for its SYN to be sent again, or, on some systems, is refused.
    ///
    /// `None`, the default, is the system's largest
    /// (`net.core.somaxconn` on Linux, `kern.ipc.somaxconn` on macOS), as
    /// grpc-go and gRPC C++ take. The system caps a bigger value to its
    /// largest. A [`listener`](Self::listener) of the application's own
    /// keeps its own.
    pub fn listen_backlog(mut self, backlog: impl Into<Option<u32>>) -> Self {
        self.config.listen_settings.backlog = backlog.into();
        self
    }

    /// Whether an IPv6 [`listen`](Self::listen) address takes IPv6 clients
    /// alone (`IPV6_V6ONLY`), on TCP and on HTTP/3's UDP. Off by default:
    /// `[::]` takes IPv4 clients too, whatever the system's default
    /// (`net.ipv6.bindv6only` on Linux), as grpc-go and gRPC C++ do. An
    /// IPv4 address is unaffected. A [`listener`](Self::listener) or an
    /// `http3_socket` of the application's own keeps its own.
    pub fn listen_only_v6(mut self, enabled: bool) -> Self {
        self.config.listen_settings.only_v6 = enabled;
        self
    }

    /// Serves the connections `listener` takes, instead of listening on an
    /// address: a Unix socket's, an in-process one, or a stream of the
    /// application's own ([`Listener::from_incoming`]). A listener serves
    /// one server; on a slot, it waits for no other slot.
    pub fn listener(mut self, listener: Listener) -> Self {
        self.config.listener = Some(super::serve::Handover::new(listener));
        self
    }

    /// Serves HTTP/3 alone, on UDP on the [`listen`](Self::listen) port,
    /// and nothing on TCP. [`http3`](Self::http3) serves both.
    #[cfg(feature = "http3")]
    pub fn http3_only(mut self, enabled: bool) -> Self {
        self.config.http3_only = enabled;
        self
    }

    /// Serves HTTP/3 on `socket`, a UDP socket the application bound,
    /// beside the server's TCP address or listener if it has one.
    #[cfg(feature = "http3")]
    pub fn http3_socket(mut self, socket: std::net::UdpSocket) -> Self {
        self.config.http3_socket = Some(super::serve::Handover::new(socket));
        self
    }

    /// Whether to serve HTTP/3 too, on UDP, on this server's
    /// [`listen`](Self::listen) port, with the same services. Off by default.
    /// h2 responses then advertise it with `alt-svc`, so clients can move to
    /// it. Needs a [`tls_config`](Self::tls_config), or serving fails with
    /// [`Error::Tls`](crate::transport::Error::Tls) before anything is
    /// bound.
    ///
    /// On slots, each server's UDP sockets carry their own steering program
    /// (see [`http3_steering`](Self::http3_steering)), so datagrams stay with
    /// the server of their port.
    #[cfg(feature = "http3")]
    pub fn http3(mut self, enabled: bool) -> Self {
        self.config.http3 = enabled;
        self
    }

    /// Whether the HTTP/3 connection IDs this server issues name its slot,
    /// when it runs on [`Slots`](crate::server::Slots). On Linux, the slots'
    /// UDP sockets carry a program that sends each datagram to the slot its
    /// connection ID names, so a connection stays on its slot when the
    /// client's address changes (NAT rebinding), and a steering client can
    /// pick its slot. On by default; `false` issues random IDs, and those
    /// datagrams are spread by the kernel's hash.
    #[cfg(feature = "http3")]
    pub fn http3_steering(mut self, enabled: bool) -> Self {
        self.config.http3_steering = enabled;
        self
    }

    /// How long an HTTP/3 (QUIC) connection may stay quiet before it
    /// closes: no packet either way, keep-alive PINGs included. Default
    /// 30 s; `None`, zero, or more than a year never closes a quiet
    /// connection. QUIC uses the lower of the server's and the client's
    /// timeouts.
    /// [`http2_keepalive_interval`](Self::http2_keepalive_interval) also
    /// sends QUIC PINGs, which keep a connection from going idle.
    #[cfg(feature = "http3")]
    pub fn http3_idle_timeout(mut self, timeout: impl Into<Option<Duration>>) -> Self {
        self.config.http3_quic.idle_timeout = timeout.into();
        self
    }

    /// The congestion controller of the HTTP/3 (QUIC) connections, for
    /// what the server sends. Default [`CongestionControl::Cubic`](crate::transport::CongestionControl::Cubic).
    #[cfg(feature = "http3")]
    pub fn http3_congestion_control(
        mut self,
        control: crate::transport::CongestionControl,
    ) -> Self {
        self.config.http3_quic.congestion = control;
        self
    }

    /// Takes HTTP/3 calls in 0-RTT early data from clients resuming a
    /// session ([`Endpoint::http3_early_data`](crate::client::Endpoint::http3_early_data)),
    /// saving them a round trip. Off by default.
    ///
    /// Early data can be replayed by an attacker, so only a method the
    /// service says is safe to repeat
    /// ([`Service::is_idempotent`](super::super::Service::is_idempotent):
    /// generated services follow the proto's `idempotency_level`) runs
    /// before the handshake completes. A call to any other method waits for
    /// the handshake, which a replay never completes, so it never runs
    /// twice. An early call has no client certificates yet
    /// ([`Request::peer_certs`](crate::Request::peer_certs) is `None`):
    /// TLS sends them at the end of the handshake.
    #[cfg(feature = "http3")]
    pub fn http3_early_data(mut self, enabled: bool) -> Self {
        self.config.http3_early_data = enabled;
        self
    }

    /// The most calls a client may have open at once on one connection.
    /// Over HTTP/3, the QUIC limit on bidirectional streams.
    pub fn max_concurrent_streams(mut self, max: impl Into<Option<u32>>) -> Self {
        self.config.max_concurrent_streams = max.into();
        self
    }

    /// The largest HTTP/2 frame the server accepts, announced in
    /// `SETTINGS_MAX_FRAME_SIZE`: a client that sends a bigger one loses
    /// the connection (`FRAME_SIZE_ERROR`). Default 16 KiB, HTTP/2's; a
    /// size outside HTTP/2's range (16 KiB to 16 MiB - 1) is moved into it.
    pub fn max_frame_size(mut self, size: impl Into<Option<u32>>) -> Self {
        self.config.max_frame_size = size.into().map(crate::transport::legal_frame_size);
        self
    }

    /// The most streams the client may open and reset (`RST_STREAM`)
    /// before the server has taken them up, as tonic's setter: past it,
    /// the server sends `GOAWAY` with `ENHANCE_YOUR_CALM` and closes the
    /// connection. It bounds the HTTP/2 "rapid reset" attack
    /// (CVE-2023-44487), where a client opens and cancels streams faster
    /// than the server runs them. Default (`None`): h2's, 20.
    pub fn http2_max_pending_accept_reset_streams(mut self, max: impl Into<Option<usize>>) -> Self {
        self.config.max_pending_accept_reset_streams = max.into();
        self
    }

    /// The most streams the server may reset because the client broke the
    /// protocol on them (invalid frames, for one), as tonic's setter: past
    /// it, the server sends `GOAWAY` with `ENHANCE_YOUR_CALM` and closes the
    /// connection, so a client can't make it reset streams without end.
    /// Default (`None`): h2's, 1024. There is no setting for no limit.
    pub fn http2_max_local_error_reset_streams(mut self, max: impl Into<Option<usize>>) -> Self {
        self.config.max_local_error_reset_streams = max.into();
        self
    }

    /// The most request metadata the server takes: the size of a request's
    /// header block, counted as HTTP/2 counts a header list (each name and
    /// value plus 32 bytes). Announced in `SETTINGS_MAX_HEADER_LIST_SIZE`
    /// (on HTTP/3, `SETTINGS_MAX_FIELD_SECTION_SIZE`); a call with more fails
    /// with `RESOURCE_EXHAUSTED` before any handler sees it (over HTTP/3, and
    /// past four times the limit over HTTP/2, the server answers HTTP 431
    /// instead, and past 16 times HTTP/2 closes the connection). This is
    /// gRPC C++'s hard limit (`GRPC_ARG_ABSOLUTE_MAX_METADATA_SIZE`). Default 16 KiB,
    /// or 1.25 times a larger
    /// [`http2_soft_max_header_list_size`](Self::http2_soft_max_header_list_size).
    ///
    /// Response metadata too big for what a client announced fails the call
    /// with `RESOURCE_EXHAUSTED` instead of going out.
    pub fn http2_max_header_list_size(mut self, size: impl Into<Option<u32>>) -> Self {
        self.config.header_limits.set_hard(size.into());
        self
    }

    /// Request metadata above this size is refused at random with
    /// `RESOURCE_EXHAUSTED`, more often the closer it comes to
    /// [`http2_max_header_list_size`](Self::http2_max_header_list_size):
    /// clients near the limit find out before all their calls fail. This is
    /// gRPC C++'s soft limit (`GRPC_ARG_MAX_METADATA_SIZE`). Default 8 KiB,
    /// or 0.8 times a larger hard limit; never above the hard limit.
    pub fn http2_soft_max_header_list_size(mut self, size: impl Into<Option<u32>>) -> Self {
        self.config.header_limits.set_soft(size.into());
        self
    }

    /// The HPACK table clients may use to compress the headers they send
    /// the server, announced in `SETTINGS_HEADER_TABLE_SIZE`: a bigger
    /// table costs memory per connection, a smaller one bytes on the wire.
    /// Default 4096 bytes, HTTP/2's. HTTP/2 only.
    pub fn http2_header_table_size(mut self, size: impl Into<Option<u32>>) -> Self {
        self.config.header_table_size = size.into();
        self
    }

    /// The largest HPACK table the server uses to compress the headers it
    /// sends, whatever a client offers (gRPC C++'s
    /// `GRPC_ARG_HTTP2_HPACK_TABLE_SIZE_ENCODER`); 0 sends every header in
    /// full. Default: the table each client offers (4096 bytes unless it
    /// says). HTTP/2 only.
    pub fn http2_encoder_header_table_size(mut self, size: impl Into<Option<u32>>) -> Self {
        self.config.encoder_header_table_size = size.into();
        self
    }

    /// A cap on every call's deadline, applied whether or not the client
    /// sent one. Default (and `None`): no cap.
    pub fn timeout(mut self, timeout: impl Into<Option<Duration>>) -> Self {
        self.config.timeout = timeout.into();
        self
    }

    /// Pings a client after `interval` without reading anything from it,
    /// and closes the connection if the client doesn't answer within
    /// `http2_keepalive_timeout`. Default 2 hours, as gRPC C++ and grpc-go;
    /// `None` turns the pings off. The client's setting is
    /// [`Endpoint::http2_keep_alive_interval`](crate::client::Endpoint::http2_keep_alive_interval).
    #[doc(alias = "http2_keep_alive_interval")]
    pub fn http2_keepalive_interval(mut self, interval: impl Into<Option<Duration>>) -> Self {
        self.config.keepalive_interval = interval.into();
        self
    }

    /// How long to wait for a keep-alive PING's answer. Default (and
    /// `None`) 20 s. The client's setting is
    /// [`Endpoint::keep_alive_timeout`](crate::client::Endpoint::keep_alive_timeout).
    #[doc(alias = "keep_alive_timeout")]
    pub fn http2_keepalive_timeout(mut self, timeout: impl Into<Option<Duration>>) -> Self {
        self.config.keepalive_timeout = timeout.into().unwrap_or(DEFAULT_KEEPALIVE_TIMEOUT);
        self
    }

    /// Sets `TCP_NODELAY` on each connection (on by default), when the server
    /// binds its listener itself ([`listen`](Self::listen)). A
    /// [`listener`](Self::listener) of the application's own keeps its own [`ListenerOptions`].
    pub fn tcp_nodelay(mut self, enabled: bool) -> Self {
        self.config.tcp.nodelay = enabled;
        self
    }

    /// Sends writes of at least `threshold` bytes zero-copy (io_uring
    /// `SEND_ZC`), as gRPC C++'s `GRPC_ARG_TCP_TX_ZEROCOPY_ENABLED` with
    /// its send-bytes threshold (C++ uses 16 KiB). `None`, the default,
    /// sends every write the ordinary way.
    ///
    /// Each such write is copied once into a buffer the kernel then sends
    /// from without copying it again; the buffer lives until the client
    /// acknowledges the data. That saves CPU on large messages over a real
    /// network, and gains nothing over loopback, where the kernel copies
    /// anyway. A few such buffers per connection may wait for
    /// acknowledgement at once; past that, the next large write waits.
    ///
    /// Applies on io_uring (Linux 6.0 or later for `SEND_ZC`; earlier
    /// kernels send the ordinary way) to the TCP connections the server
    /// accepts when it binds its listener itself, as for
    /// [`tcp_nodelay`](Self::tcp_nodelay). Not to HTTP/3 or Unix sockets.
    pub fn tcp_tx_zerocopy(mut self, threshold: impl Into<Option<usize>>) -> Self {
        self.config.tcp.tx_zerocopy = threshold.into();
        self
    }

    /// Sets TCP keep-alive on each connection (off by default), when the
    /// server binds its listener itself, as for
    /// [`tcp_nodelay`](Self::tcp_nodelay). It finds clients that vanished
    /// without a word, a killed node or a network partition, even on idle
    /// connections and without HTTP/2 PINGs.
    ///
    /// `idle` is the time without traffic before the first probe
    /// (`TCP_KEEPIDLE`; whole seconds on most systems); `None` turns
    /// keep-alive off. The interval and retry count, set with
    /// [`tcp_keepalive_interval`](Self::tcp_keepalive_interval) and
    /// [`tcp_keepalive_retries`](Self::tcp_keepalive_retries), keep the
    /// operating system's values when unset.
    pub fn tcp_keepalive(mut self, idle: impl Into<Option<Duration>>) -> Self {
        self.config.tcp.set_keepalive_time(idle.into());
        self
    }

    /// The time between TCP keep-alive probes (`TCP_KEEPINTVL`), once
    /// [`tcp_keepalive`](Self::tcp_keepalive) turns it on. `None` keeps the
    /// operating system's value.
    pub fn tcp_keepalive_interval(mut self, interval: impl Into<Option<Duration>>) -> Self {
        self.config.tcp.set_keepalive_interval(interval.into());
        self
    }

    /// How many unanswered TCP keep-alive probes drop the connection
    /// (`TCP_KEEPCNT`), once [`tcp_keepalive`](Self::tcp_keepalive) turns it
    /// on. `None` keeps the operating system's value.
    pub fn tcp_keepalive_retries(mut self, retries: impl Into<Option<u32>>) -> Self {
        self.config.tcp.set_keepalive_retries(retries.into());
        self
    }

    /// Sets `TCP_USER_TIMEOUT` on each connection (gRFC A18), when the
    /// server binds its listener itself, as for
    /// [`tcp_nodelay`](Self::tcp_nodelay): how long data the server sent
    /// may go unacknowledged before the kernel drops the connection, so a
    /// client that stopped acknowledging (a killed node, a network that
    /// drops packets) is found without waiting for keep-alive. Whole
    /// milliseconds.
    ///
    /// Unset, it is the [`http2_keepalive_timeout`](Self::http2_keepalive_timeout)
    /// (20 s by default) while keep-alive PINGs are on
    /// ([`http2_keepalive_interval`](Self::http2_keepalive_interval), on by
    /// default), as in gRPC C++. That also holds for a
    /// [`listener`](Self::listener) whose
    /// [`ListenerOptions::tcp_user_timeout`] is unset. `None` leaves the
    /// option unset.
    ///
    /// Linux only: elsewhere the setting does nothing.
    pub fn tcp_user_timeout(mut self, timeout: impl Into<Option<Duration>>) -> Self {
        self.config.tcp.set_user_timeout(timeout.into());
        self
    }

    /// The least time a client must leave between its keep-alive pings
    /// (gRFC A8; grpc-go `EnforcementPolicy.MinTime`, gRPC C++
    /// `GRPC_ARG_HTTP2_MIN_RECV_PING_INTERVAL_WITHOUT_DATA_MS`). A client
    /// that pings sooner three times in a row, with the server sending
    /// nothing in between, gets GOAWAY ENHANCE_YOUR_CALM ("too_many_pings")
    /// and the connection closes; gRPC clients then ping half as often.
    /// Default 5 minutes, as grpc-go and gRPC C++; `None` lets clients ping
    /// at will.
    ///
    /// New in 0.7: 0.6 and earlier didn't enforce. A client that pings more
    /// often than every 5 minutes, or while idle without
    /// [`http2_keepalive_permit_while_idle`](Self::http2_keepalive_permit_while_idle),
    /// is now disconnected; set `None` to keep the old behavior.
    pub fn http2_keepalive_min_interval(mut self, interval: impl Into<Option<Duration>>) -> Self {
        self.config.keepalive_min_time = interval.into();
        self
    }

    /// The old name of
    /// [`http2_keepalive_min_interval`](Self::http2_keepalive_min_interval).
    #[deprecated(since = "0.13.0", note = "renamed to `http2_keepalive_min_interval`")]
    pub fn http2_keepalive_min_time(self, min_time: impl Into<Option<Duration>>) -> Self {
        self.http2_keepalive_min_interval(min_time)
    }

    /// Whether clients may ping (every `http2_keepalive_min_interval`) with
    /// no call open (grpc-go `EnforcementPolicy.PermitWithoutStream`, gRPC
    /// C++ `GRPC_ARG_KEEPALIVE_PERMIT_WITHOUT_CALLS`). When not, a client
    /// with no call open may ping once every two hours. Default false, as
    /// grpc-go and gRPC C++.
    pub fn http2_keepalive_permit_while_idle(mut self, permit: bool) -> Self {
        self.config.keepalive_permit_without_stream = permit;
        self
    }

    /// The old name of
    /// [`http2_keepalive_permit_while_idle`](Self::http2_keepalive_permit_while_idle).
    #[deprecated(
        since = "0.13.0",
        note = "renamed to `http2_keepalive_permit_while_idle`"
    )]
    pub fn http2_keepalive_permit_without_stream(self, permit: bool) -> Self {
        self.http2_keepalive_permit_while_idle(permit)
    }

    /// Closes a connection gracefully (GOAWAY) after it has had no open
    /// calls for this long, as grpc-go's `MaxConnectionIdle`. Default off.
    pub fn max_connection_idle(mut self, idle: impl Into<Option<Duration>>) -> Self {
        self.config.max_connection_idle = idle.into();
        self
    }

    /// Closes a connection gracefully (GOAWAY) once it is this old, ±10%
    /// jitter, as grpc-go's `MaxConnectionAge`: clients reconnect, which
    /// lets load balancers spread them again. Default off.
    pub fn max_connection_age(mut self, age: impl Into<Option<Duration>>) -> Self {
        self.config.max_connection_age = age.into();
        self
    }

    /// After `max_connection_age`, how long calls in flight get to finish
    /// before the connection is closed. Default: as long as they need.
    pub fn max_connection_age_grace(mut self, grace: impl Into<Option<Duration>>) -> Self {
        self.config.max_connection_age_grace = grace.into();
        self
    }

    /// How long calls in flight get to finish once a graceful shutdown
    /// starts, as the deadline of gRPC C++'s `Server::Shutdown(deadline)`.
    /// Default (and `None`): as long as they need.
    ///
    /// The shutdown starts when
    /// [`serve_with_shutdown`](crate::server::Router::serve_with_shutdown)'s
    /// signal completes, or on slots, in the server's turn of
    /// [`SlotsHandle::shutdown`](crate::server::SlotsHandle::shutdown)
    /// ([`shutdown_with_grace`](crate::server::SlotsHandle::shutdown_with_grace)
    /// overrides it): the server stops accepting and sends GOAWAY. Calls
    /// that finish within the grace end normally. Once it has passed, the
    /// calls still running are cancelled: their handlers are dropped,
    /// observers see them end `Cancelled`, and their streams are reset
    /// (HTTP/2 `RST_STREAM` CANCEL, HTTP/3 `H3_REQUEST_CANCELLED`), so
    /// clients see `Cancelled`. Then the connections close; one still open
    /// a moment later (its client stopped reading) is closed outright.
    /// Applies to HTTP/2 and HTTP/3 alike.
    pub fn shutdown_grace(mut self, grace: impl Into<Option<Duration>>) -> Self {
        self.config.shutdown_grace = grace.into();
        self
    }

    /// How long a new connection has to complete the HTTP/2 handshake,
    /// after TLS (which [`ServerTlsConfig::handshake_timeout`](crate::transport::ServerTlsConfig::handshake_timeout)
    /// bounds).
    /// Default (and `None`) 120 s, as grpc-go.
    pub fn handshake_timeout(mut self, timeout: impl Into<Option<Duration>>) -> Self {
        self.config.handshake_timeout = timeout.into().unwrap_or(DEFAULT_HANDSHAKE_TIMEOUT);
        self
    }
}
