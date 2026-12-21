use super::*;

impl Endpoint {
    /// Sends an HTTP/2 PING after `interval` without reading anything.
    /// Default (and `None`): off. The server's setting is
    /// [`Server::http2_keepalive_interval`](crate::server::Server::http2_keepalive_interval).
    #[doc(alias = "http2_keepalive_interval")]
    pub fn http2_keep_alive_interval(mut self, interval: impl Into<Option<Duration>>) -> Self {
        self.keep_alive_interval = interval.into();
        self
    }

    /// How long to wait for a PING's answer before closing the connection.
    /// Default (and `None`) 20 s. The server's setting is
    /// [`Server::http2_keepalive_timeout`](crate::server::Server::http2_keepalive_timeout).
    #[doc(alias = "http2_keepalive_timeout")]
    pub fn keep_alive_timeout(mut self, timeout: impl Into<Option<Duration>>) -> Self {
        self.keep_alive_timeout = timeout.into().unwrap_or(DEFAULT_KEEP_ALIVE_TIMEOUT);
        self
    }

    /// Also send keep-alive PINGs while no call is open. Default off.
    pub fn keep_alive_while_idle(mut self, enabled: bool) -> Self {
        self.keep_alive_while_idle = enabled;
        self
    }

    /// How many keep-alive PINGs a connection sends with no request
    /// headers or data sent in between. After that it sends none until a
    /// call sends something, as gRPC C++'s
    /// `GRPC_ARG_HTTP2_MAX_PINGS_WITHOUT_DATA`. Default 2; `None` and 0 mean
    /// no limit.
    ///
    /// With [`keep_alive_while_idle`](Self::keep_alive_while_idle), the
    /// default stops an idle connection's PINGs after two (servers that
    /// enforce gRFC A8 count more as abuse); pass `None` to keep pinging.
    pub fn http2_max_pings_without_data(mut self, max: impl Into<Option<u32>>) -> Self {
        self.max_pings_without_data = max.into().unwrap_or(0);
        self
    }

    /// The `:scheme` calls send, as gRPC C++'s `GRPC_ARG_HTTP2_SCHEME`, for a
    /// server or proxy that expects another than the connection's. `None`
    /// (the default) sends `https` over TLS and `http` without it. HTTP/3
    /// calls send it too (`https` by default). It changes only the
    /// pseudo-header: whether the connection uses TLS is unchanged.
    pub fn http2_scheme(mut self, scheme: impl Into<Option<Scheme>>) -> Self {
        self.scheme = scheme.into();
        self
    }

    /// The HTTP/2 window of each stream. Default 1 MiB.
    pub fn initial_stream_window_size(mut self, size: impl Into<Option<u32>>) -> Self {
        if let Some(size) = size.into() {
            self.stream_window = size;
        }
        self
    }

    /// Sizes the HTTP/2 windows to the connection's bandwidth-delay
    /// product: stream windows start at the configured size (1 MiB by
    /// default) and grow, up to 16 MiB, while the server sends faster than
    /// they allow; the connection window likewise grows past its configured
    /// size if the estimate does. Windows never shrink below what is
    /// configured, so a fast local link loses nothing. Off by default.
    pub fn http2_adaptive_window(mut self, enabled: impl Into<Option<bool>>) -> Self {
        self.adaptive_window = enabled.into().unwrap_or(false);
        self
    }

    pub(crate) fn adaptive_window(&self) -> bool {
        self.adaptive_window
    }

    /// The HTTP/2 window of the connection. Default 16 MiB.
    pub fn initial_connection_window_size(mut self, size: impl Into<Option<u32>>) -> Self {
        if let Some(size) = size.into() {
            self.connection_window = size;
        }
        self
    }

    /// The largest HTTP/2 frame the channel accepts, announced in
    /// `SETTINGS_MAX_FRAME_SIZE`: a server that sends a bigger one loses
    /// the connection (`FRAME_SIZE_ERROR`). Default 16 KiB, HTTP/2's; a
    /// size outside HTTP/2's range (16 KiB to 16 MiB - 1) is moved into it.
    pub fn max_frame_size(mut self, size: impl Into<Option<u32>>) -> Self {
        self.max_frame_size = size.into().map(crate::transport::legal_frame_size);
        self
    }

    /// The most streams the channel may reset because the server broke the
    /// protocol on them (invalid frames, for one): past it, the channel
    /// sends `GOAWAY` with `ENHANCE_YOUR_CALM` and closes the connection,
    /// as the server's `http2_max_local_error_reset_streams` does for clients.
    /// Default (`None`): h2's, 1024. There is no setting for no limit.
    pub fn http2_max_local_error_reset_streams(mut self, max: impl Into<Option<usize>>) -> Self {
        self.max_local_error_reset_streams = max.into();
        self
    }

    /// The most response metadata the channel takes: the size of a header
    /// block (the response headers, or the trailers), counted as HTTP/2
    /// counts a header list (each name and value plus 32 bytes). Announced
    /// in `SETTINGS_MAX_HEADER_LIST_SIZE` (on HTTP/3,
    /// `SETTINGS_MAX_FIELD_SECTION_SIZE`); a call that receives more fails
    /// with `RESOURCE_EXHAUSTED`. Past four times the limit over HTTP/2, h2
    /// resets the stream itself, and past 16 times it closes the connection. This is gRPC C++'s hard limit
    /// (`GRPC_ARG_ABSOLUTE_MAX_METADATA_SIZE`). Default 16 KiB, or 1.25
    /// times a larger
    /// [`http2_soft_max_header_list_size`](Self::http2_soft_max_header_list_size).
    ///
    /// Request metadata too big for what the server announced fails the
    /// call with `RESOURCE_EXHAUSTED` before it goes out.
    pub fn http2_max_header_list_size(mut self, size: impl Into<Option<u32>>) -> Self {
        self.header_limits.set_hard(size.into());
        self
    }

    /// Response metadata above this size fails the call at random with
    /// `RESOURCE_EXHAUSTED`, more often the closer it comes to
    /// [`http2_max_header_list_size`](Self::http2_max_header_list_size).
    /// This is gRPC C++'s soft limit (`GRPC_ARG_MAX_METADATA_SIZE`).
    /// Default 8 KiB, or 0.8 times a larger hard limit; never above the
    /// hard limit.
    pub fn http2_soft_max_header_list_size(mut self, size: impl Into<Option<u32>>) -> Self {
        self.header_limits.set_soft(size.into());
        self
    }

    /// The HPACK table the server may use to compress the headers it sends
    /// the channel, announced in `SETTINGS_HEADER_TABLE_SIZE`. Default 4096
    /// bytes, HTTP/2's. HTTP/2 only.
    pub fn http2_header_table_size(mut self, size: impl Into<Option<u32>>) -> Self {
        self.header_table_size = size.into();
        self
    }

    /// The largest HPACK table the channel uses to compress the headers it
    /// sends, whatever the server offers (gRPC C++'s
    /// `GRPC_ARG_HTTP2_HPACK_TABLE_SIZE_ENCODER`); 0 sends every header in
    /// full. Default: the table the server offers (4096 bytes unless it
    /// says). HTTP/2 only.
    pub fn http2_encoder_header_table_size(mut self, size: impl Into<Option<u32>>) -> Self {
        self.encoder_header_table_size = size.into();
        self
    }

    pub(crate) fn max_frame_size_value(&self) -> Option<u32> {
        self.max_frame_size
    }

    pub(crate) fn max_local_error_reset_streams_value(&self) -> Option<usize> {
        self.max_local_error_reset_streams
    }

    pub(crate) fn header_limits(&self) -> HeaderLimits {
        self.header_limits
    }

    pub(crate) fn header_table_size_value(&self) -> Option<u32> {
        self.header_table_size
    }

    pub(crate) fn encoder_header_table_size(&self) -> Option<u32> {
        self.encoder_header_table_size
    }

    /// A user agent, sent before grpc-compio's own, as gRPC C++'s
    /// `grpc.primary_user_agent`.
    pub fn user_agent(mut self, user_agent: impl AsRef<str>) -> Result<Self, Error> {
        self.user_agent_prefix = user_agent_part(user_agent.as_ref())?;
        self.build_user_agent();
        Ok(self)
    }

    /// A user agent, sent after grpc-compio's own, as gRPC C++'s
    /// `grpc.secondary_user_agent`. Calls carry
    /// `<user_agent> grpc-compio/<version> <suffix>`, leaving out the empty
    /// parts.
    pub fn user_agent_suffix(mut self, suffix: impl AsRef<str>) -> Result<Self, Error> {
        self.user_agent_suffix = user_agent_part(suffix.as_ref())?;
        self.build_user_agent();
        Ok(self)
    }

    /// Whether the user agent names grpc-compio (`grpc-compio/<version>`), as
    /// gRPC C++'s `grpc.surface_user_agent`. Default true. With `false` and
    /// no [`user_agent`](Self::user_agent) or
    /// [`user_agent_suffix`](Self::user_agent_suffix), calls carry only the
    /// `user-agent` their own metadata has, if any.
    pub fn surface_user_agent(mut self, send: bool) -> Self {
        self.surface_user_agent = send;
        self.build_user_agent();
        self
    }

    /// Joins the user agent's non-empty parts.
    pub(super) fn build_user_agent(&mut self) {
        let surface = if self.surface_user_agent {
            SURFACE_USER_AGENT
        } else {
            ""
        };
        let parts = [
            self.user_agent_prefix.as_str(),
            surface,
            self.user_agent_suffix.as_str(),
        ];
        let joined = parts
            .into_iter()
            .filter(|part| !part.is_empty())
            .collect::<Vec<_>>()
            .join(" ");
        // Each part is a valid header value, so their join is too.
        self.user_agent = HeaderValue::try_from(joined)
            .ok()
            .filter(|value| !value.is_empty());
    }
}
