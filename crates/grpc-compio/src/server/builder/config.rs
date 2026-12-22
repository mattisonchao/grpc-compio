use super::*;

impl Config {
    /// Builds the scope connections record into: the server's recorder
    /// and the globally registered ones that take servers.
    pub(in crate::server) fn start_metrics(&mut self) {
        let own = self.metrics_recorder.as_ref().map(|r| r.0.clone());
        self.metrics = crate::metrics::MetricsScope::for_server(own);
    }

    /// The `TCP_USER_TIMEOUT` of a connection that sets none (gRFC A18):
    /// the keep-alive timeout, while keep-alive PINGs are on.
    pub(in crate::server) fn keepalive_user_timeout(&self) -> Option<Duration> {
        self.keepalive_interval.map(|_| self.keepalive_timeout)
    }

    /// Each connection's concurrency limit, if it has one.
    pub(in crate::server) fn concurrency_limit(&self) -> Option<ConcurrencyLimit> {
        let running = self.concurrency_limit?;
        Some(ConcurrencyLimit {
            running,
            queued: self.max_queued_per_connection.unwrap_or(running),
        })
    }
}

impl Default for Config {
    fn default() -> Self {
        Config {
            // A held stream holds at most one stream
            // window, and the connection window covers about 15 of them.
            initial_stream_window_size: 1024 * 1024,
            initial_connection_window_size: 16 * 1024 * 1024,
            adaptive_window: false,
            max_concurrent_streams: None,
            max_frame_size: None,
            max_pending_accept_reset_streams: None,
            max_local_error_reset_streams: None,
            header_limits: HeaderLimits::default(),
            header_table_size: None,
            encoder_header_table_size: None,
            timeout: None,
            handshake_timeout: DEFAULT_HANDSHAKE_TIMEOUT,
            // As gRPC C++ and grpc-go: a ping after 2 h without reading, so a
            // client that vanished doesn't hold its connection forever.
            keepalive_interval: Some(DEFAULT_KEEPALIVE_INTERVAL),
            keepalive_timeout: DEFAULT_KEEPALIVE_TIMEOUT,
            tcp: TcpOptions::default(),
            keepalive_min_time: Some(DEFAULT_KEEPALIVE_MIN_TIME),
            keepalive_permit_without_stream: false,
            max_connection_idle: None,
            max_connection_age: None,
            max_connection_age_grace: None,
            shutdown_grace: None,
            max_connections: None,
            concurrency_limit: None,
            max_queued_per_connection: None,
            load_shed: LoadShed::new(),
            default_compression_level: None,
            alt_svc: None,
            #[cfg(feature = "tls")]
            tls: None,
            local_only: false,
            handshaker: None,
            gate: None,
            #[cfg(feature = "http3")]
            http3_steering: true,
            #[cfg(feature = "http3")]
            http3_slot: None,
            listen: None,
            listener: None,
            #[cfg(feature = "http3")]
            http3: false,
            #[cfg(feature = "http3")]
            http3_only: false,
            #[cfg(feature = "http3")]
            http3_socket: None,
            adapter: None,
            #[cfg(feature = "http1")]
            accept_http1: false,
            #[cfg(feature = "http3")]
            http3_quic: Default::default(),
            #[cfg(feature = "http3")]
            http3_early_data: false,
            routing: RoutingSettings::default(),
            metrics_recorder: None,
            metrics: crate::metrics::MetricsScope::disabled(),
        }
    }
}
