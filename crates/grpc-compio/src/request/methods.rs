//! The methods of a request: its message, metadata, extensions, timeout, compression, cancellation and propagation.

#[allow(clippy::wildcard_imports)]
use super::*;

impl<T> Request<T> {
    /// Wraps `message` with no metadata and no extensions.
    ///
    /// ```rust
    /// # use grpc_compio::Request;
    /// struct Lookup {
    ///     key: String,
    /// }
    ///
    /// let request = Request::new(Lookup { key: "k1".into() });
    /// assert_eq!(request.get_ref().key, "k1");
    /// ```
    pub fn new(message: T) -> Self {
        Self::from_parts(MetadataMap::new(), Extensions::new(), message)
    }

    /// Borrows the message.
    pub fn get_ref(&self) -> &T {
        &self.message
    }

    /// Borrows the message mutably.
    pub fn get_mut(&mut self) -> &mut T {
        &mut self.message
    }

    /// The metadata carried in the request headers.
    pub fn metadata(&self) -> &MetadataMap {
        &self.metadata
    }

    /// Mutable access to the request metadata.
    pub fn metadata_mut(&mut self) -> &mut MetadataMap {
        &mut self.metadata
    }

    /// Drops metadata and extensions and returns the message.
    pub fn into_inner(self) -> T {
        self.message
    }

    /// Splits the request into metadata, extensions and message.
    pub fn into_parts(self) -> (MetadataMap, Extensions, T) {
        let Request {
            metadata,
            message,
            extensions,
        } = self;
        (metadata, extensions, message)
    }

    /// Reassembles a request from the pieces [`into_parts`] returns.
    ///
    /// [`into_parts`]: Request::into_parts
    pub fn from_parts(metadata: MetadataMap, extensions: Extensions, message: T) -> Self {
        Request {
            metadata,
            message,
            extensions,
        }
    }

    /// Builds a request from an HTTP request head and its body.
    pub(crate) fn from_http_parts(head: http::request::Parts, message: T) -> Self {
        Self::from_parts(
            MetadataMap::from_headers(head.headers),
            head.extensions,
            message,
        )
    }

    /// Turns an HTTP request into a gRPC request: its headers become the
    /// metadata, its extensions carry over, and its body is the message.
    pub fn from_http(http: http::Request<T>) -> Self {
        let (head, body) = http.into_parts();
        Self::from_http_parts(head, body)
    }

    /// Replaces the message with `f(message)`, keeping metadata and
    /// extensions.
    #[doc(hidden)]
    pub fn map<F, U>(self, f: F) -> Request<U>
    where
        F: FnOnce(T) -> U,
    {
        let (metadata, extensions, message) = self.into_parts();
        Request::from_parts(metadata, extensions, f(message))
    }

    /// The server's own address on the connection this call arrived on.
    ///
    /// `None` on the client side, and on connections that have no socket
    /// address, such as Unix sockets and in-process transports.
    pub fn local_addr(&self) -> Option<SocketAddr> {
        Connection(&self.extensions).local_addr()
    }

    /// The peer's address on the connection this call arrived on.
    ///
    /// `None` on the client side, and on connections that have no socket
    /// address, such as Unix sockets and in-process transports.
    pub fn remote_addr(&self) -> Option<SocketAddr> {
        Connection(&self.extensions).remote_addr()
    }

    /// On the server, the credentials of the client process (its user,
    /// group and process IDs) for a call that came in on a Unix domain
    /// socket, as tonic's `UdsConnectInfo::peer_cred`. The kernel reports
    /// them when the server accepts the connection.
    ///
    /// `None` on the client side, on other transports, where the system
    /// doesn't report them, and under compio-sim.
    #[cfg(unix)]
    pub fn peer_cred(&self) -> Option<crate::transport::UCred> {
        Connection(&self.extensions).peer_cred()
    }

    /// On the server, how the connection this call arrived on is secured:
    /// plaintext, TLS or local credentials, and the
    /// [`Protection`](crate::credentials::Protection) that gives.
    ///
    /// `None` on the client side.
    pub fn auth_info(&self) -> Option<crate::credentials::AuthInfo> {
        Connection(&self.extensions).auth_info()
    }

    /// On a TLS server, the certificate chain the client presented, leaf
    /// certificate first.
    ///
    /// `None` on the client side, on plaintext connections, and when the
    /// client did not authenticate. Servers only request a client
    /// certificate once a client CA is configured with
    /// [`ServerTlsConfig::client_ca_root`](crate::transport::ServerTlsConfig::client_ca_root).
    #[cfg(feature = "tls")]
    pub fn peer_certs(&self) -> Option<Arc<Vec<crate::transport::CertificateDer<'static>>>> {
        Connection(&self.extensions).peer_certs()
    }

    /// When a server-side call must finish.
    ///
    /// The server derives it from the client's `grpc-timeout` header, or its
    /// own configured timeout if that is sooner. `None` means the call may
    /// run indefinitely.
    pub fn deadline(&self) -> Option<Instant> {
        #[cfg(any(feature = "server", test))]
        if let Some(arrived) = self.extensions.get::<CallArrived>() {
            return arrived.deadline;
        }
        None
    }

    /// On the server, for a handler of a shielded service: what tells it
    /// that its caller is gone (the client reset the call, its connection
    /// broke, or the deadline passed) while it runs on.
    ///
    /// `None` for any other request.
    #[cfg(feature = "server")]
    pub fn caller_gone(&self) -> Option<crate::server::CallerGone> {
        self.extensions.get::<crate::server::CallerGone>().cloned()
    }

    /// Client side: when `true`, the call waits (until its deadline) for the
    /// channel to connect instead of failing straight away with
    /// `Unavailable` while no connection can be made.
    pub fn set_wait_for_ready(&mut self, wait: bool) {
        self.extensions.insert(WaitForReady(wait));
    }

    /// Whether [`set_wait_for_ready`](Request::set_wait_for_ready) turned
    /// waiting on. `false` unless set.
    pub fn wait_for_ready(&self) -> bool {
        matches!(self.extensions.get(), Some(WaitForReady(true)))
    }

    /// Client side: compresses this call's request messages with
    /// `encoding`, in place of the client's
    /// [`send_compressed`](crate::client::Grpc::send_compressed); `None`
    /// sends them uncompressed. As gRPC C++'s
    /// `ClientContext::set_compression_algorithm`. Replaces a
    /// [`set_compression_level`](Request::set_compression_level).
    ///
    /// The server must accept the encoding, or it fails the call with
    /// `Unimplemented`.
    pub fn set_send_compressed(&mut self, encoding: impl Into<Option<CompressionEncoding>>) {
        self.extensions
            .insert(CallCompression::Encoding(encoding.into()));
    }

    /// Client side: compresses this call's request messages with the
    /// algorithm `level` picks (see [`CompressionLevel`]), in place of the
    /// client's [`send_compressed`](crate::client::Grpc::send_compressed).
    /// Replaces a [`set_send_compressed`](Request::set_send_compressed).
    ///
    /// The client hasn't seen the server's `grpc-accept-encoding` before
    /// the call, so the level picks among the client's own encodings: those
    /// it accepts for responses, and the one it sends with.
    pub fn set_compression_level(&mut self, level: CompressionLevel) {
        self.extensions.insert(CallCompression::Level(level));
    }

    /// Client side: marks the call safe to repeat, as gRPC C++'s
    /// `ClientContext::set_idempotent`. Over HTTP/3 with
    /// [`http3_early_data`](crate::client::Endpoint::http3_early_data), only
    /// such a call may go out in 0-RTT early data, which an attacker can
    /// replay; any other waits for the handshake. Generated clients mark
    /// the methods whose proto `idempotency_level` is `NO_SIDE_EFFECTS` or
    /// `IDEMPOTENT`, unless this was set.
    pub fn set_idempotent(&mut self, idempotent: bool) {
        self.extensions.insert(Idempotent(idempotent));
    }

    /// Whether the call is marked safe to repeat
    /// ([`set_idempotent`](Request::set_idempotent)). `false` unless set.
    pub fn idempotent(&self) -> bool {
        matches!(self.extensions.get(), Some(Idempotent(true)))
    }

    /// Marks the call idempotent unless the caller already decided: for
    /// generated clients.
    pub(crate) fn mark_idempotent_unless_set(&mut self) {
        if self.extensions.get::<Idempotent>().is_none() {
            self.set_idempotent(true);
        }
    }

    /// Client side: sets this call's `:authority`, in place of the
    /// channel's (`Endpoint::origin`, else its target's `host:port`).
    /// As gRPC C++'s `ClientContext::set_authority` and tonic's
    /// `with_origin`.
    ///
    /// The call still goes over the connection the channel picks. Over
    /// TLS, an authority whose host differs from the server name the
    /// connection checked must be one the server's certificate is valid
    /// for, or the call fails with `Unauthenticated` before it is sent, as
    /// in gRPC C++.
    ///
    /// ```rust
    /// use grpc_compio::Request;
    ///
    /// let mut request = Request::new(());
    /// request.set_authority("tenant-a.example.com".parse().expect("a valid authority"));
    /// assert_eq!(request.authority().map(|a| a.as_str()), Some("tenant-a.example.com"));
    /// ```
    #[doc(alias = "with_origin")]
    pub fn set_authority(&mut self, authority: http::uri::Authority) {
        self.extensions.insert(CallAuthority(authority));
    }

    /// The call's authority.
    ///
    /// Client side: the one set by
    /// [`set_authority`](Request::set_authority), if any. Server side: the
    /// authority the client named, as `server::Call::authority` reads it
    /// (`:authority`, or the `Host` header over HTTP/1.1), unless
    /// `set_authority` replaced it; `None` for a `Host` that is no valid
    /// authority, which `Call::authority` returns as sent.
    ///
    /// A request a server received and passes on to a client still goes
    /// out with the channel's authority, unless `set_authority` is called
    /// on it.
    pub fn authority(&self) -> Option<&http::uri::Authority> {
        if let Some(set) = self.extensions.get::<CallAuthority>() {
            return Some(&set.0);
        }
        #[cfg(any(feature = "server", test))]
        if let Some(arrived) = self.extensions.get::<CallArrived>() {
            return arrived.authority.as_ref();
        }
        None
    }

    /// Asks the server to give up on the call after `timeout`, by sending
    /// a `grpc-timeout` header.
    ///
    /// gRPC allows at most eight digits in the header, so the finest unit
    /// that fits is used:
    ///
    /// ```rust
    /// use std::time::Duration;
    /// use grpc_compio::Request;
    ///
    /// let mut request = Request::new(());
    /// request.set_timeout(Duration::from_millis(250));
    /// assert_eq!(request.metadata().get("grpc-timeout").unwrap(), "250000u");
    ///
    /// request.set_timeout(Duration::from_secs(5 * 60));
    /// assert_eq!(request.metadata().get("grpc-timeout").unwrap(), "300000m");
    /// ```
    pub fn set_timeout(&mut self, timeout: Duration) {
        let header: MetadataValue<_> = encode_timeout(timeout)
            .parse()
            .expect("a timeout is digits and a unit letter");
        self.metadata.insert(GRPC_TIMEOUT_HEADER, header);
    }

    /// Typed values attached to this request.
    ///
    /// Servers record connection details here, and what runs before a handler
    /// (an [`Authenticate`](crate::server::Authenticate) check, an
    /// [`Interceptor`](crate::service::Interceptor)) attaches its own values
    /// for the handler to read:
    ///
    /// ```rust
    /// use grpc_compio::server::Call;
    /// use grpc_compio::{Request, Response, Status};
    ///
    /// #[derive(Clone)]
    /// struct Caller(String);
    ///
    /// /// Runs before the handler.
    /// async fn authenticate(call: &mut Call) -> Result<(), Status> {
    ///     let user = call
    ///         .headers()
    ///         .get("x-user")
    ///         .and_then(|v| v.to_str().ok())
    ///         .ok_or_else(|| Status::unauthenticated("missing x-user"))?
    ///         .to_owned();
    ///     call.extensions_mut().insert(Caller(user));
    ///     Ok(())
    /// }
    ///
    /// /// The handler.
    /// async fn whoami(request: Request<()>) -> Result<Response<String>, Status> {
    ///     let caller = request.extensions().get::<Caller>();
    ///     let caller = caller.ok_or_else(|| Status::internal("no check ran"))?;
    ///     Ok(Response::new(caller.0.clone()))
    /// }
    /// ```
    pub fn extensions(&self) -> &Extensions {
        &self.extensions
    }

    /// Mutable access to the attached typed values. Values must be
    /// `Clone + Send + Sync + 'static`.
    pub fn extensions_mut(&mut self) -> &mut Extensions {
        &mut self.extensions
    }

    /// Call credentials for this call only, asked after the channel's
    /// (gRPC C++ `ClientContext::set_credentials`). Replaces the ones set
    /// before; to send several, compose them with
    /// [`PerCallCredentials::push`](crate::credentials::PerCallCredentials::push)
    /// and insert that in the [extensions](Self::extensions_mut).
    ///
    /// The channel's rules apply: credentials that require transport
    /// security fail the call `Unauthenticated` on an insecure channel
    /// without being asked; a failure keeps its code, except the ones gRFC
    /// A54 reserves, which become `Internal`. They are asked once per call,
    /// within its deadline.
    ///
    /// ```
    /// use grpc_compio::Request;
    /// use grpc_compio::credentials::BearerToken;
    ///
    /// let mut request = Request::new(());
    /// request.set_call_credentials(BearerToken::new("for-this-call").unwrap());
    /// ```
    #[cfg(feature = "client")]
    pub fn set_call_credentials<C>(&mut self, credentials: C)
    where
        C: crate::credentials::CallCredentials + Send + Sync,
    {
        self.extensions
            .insert(crate::credentials::PerCallCredentials::new(credentials));
    }

    /// A handle for aborting this call from elsewhere. Client side only.
    ///
    /// Every call on the same request returns a handle to the same call;
    /// cancelling any of them resets the HTTP/2 stream.
    pub fn cancellation_handle(&mut self) -> CancellationHandle {
        if let Some(existing) = self.extensions.get::<CancellationHandle>() {
            return existing.clone();
        }
        let handle = CancellationHandle::default();
        self.extensions.insert(handle.clone());
        handle
    }

    /// Makes this client call a child of the server call `parent`, the
    /// request a handler received, with the default
    /// [`PropagationOptions`]: the child ends by the parent's deadline, and
    /// is cancelled when the parent is. As gRPC C++
    /// `ClientContext::FromServerContext`.
    ///
    /// ```rust
    /// use std::time::Duration;
    /// use grpc_compio::Request;
    ///
    /// // In a handler, `incoming` is the request it was called with.
    /// # let incoming = Request::new(());
    /// let mut outgoing = Request::new("ask the backend");
    /// outgoing.set_timeout(Duration::from_secs(1));
    /// outgoing.propagate_from(&incoming);
    /// ```
    pub fn propagate_from<U>(&mut self, parent: &Request<U>) {
        self.propagate_from_with(parent, PropagationOptions::default());
    }

    /// Makes this client call a child of the server call `parent`, taking
    /// what `options` say from it. Replaces what an earlier call set.
    ///
    /// - Deadline: the child's deadline is the earlier of its own (its
    ///   [`set_timeout`](Self::set_timeout) or the endpoint's default, from
    ///   when it starts) and the parent's. One already past fails the child
    ///   `DeadlineExceeded` without sending it.
    /// - Cancellation: when the parent call is cancelled (the client reset
    ///   it, its connection was lost, or its deadline passed), every child
    ///   propagated from it is cancelled, on whatever task or slot it runs.
    ///   A child started after that fails `Cancelled` at once. A parent
    ///   that ends normally cancels nothing.
    ///
    /// A `parent` that is not a server call's request has nothing to give:
    /// the call goes on as if this was never called.
    pub fn propagate_from_with<U>(&mut self, parent: &Request<U>, options: PropagationOptions) {
        let deadline = options.deadline.then(|| parent.deadline()).flatten();
        let call = options
            .cancellation
            .then(|| parent.extensions.get::<ParentCall>().cloned())
            .flatten();
        self.extensions.insert(Propagated { deadline, call });
    }

    /// What [`propagate_from_with`](Self::propagate_from_with) took from the
    /// parent call, if it was called.
    #[cfg(any(feature = "client", test))]
    pub(crate) fn propagated(&self) -> Option<&Propagated> {
        self.extensions.get::<Propagated>()
    }

    /// Takes the handle out of the extensions, if one was ever requested.
    #[cfg(any(feature = "client", test))]
    pub(crate) fn remove_cancellation_handle(&mut self) -> Option<CancellationHandle> {
        self.extensions.remove::<CancellationHandle>()
    }
}

/// Formats `timeout` as a `grpc-timeout` value: up to eight decimal digits
/// followed by a unit letter (`n`, `u`, `m`, `S`, `M` or `H`), using the
/// smallest unit whose count still fits.
pub(super) fn encode_timeout(timeout: Duration) -> String {
    const MAX_COUNT: u128 = 99_999_999;
    let nanos = timeout.as_nanos();
    let units: [(char, u128); 6] = [
        ('n', 1),
        ('u', 1_000),
        ('m', 1_000_000),
        ('S', 1_000_000_000),
        ('M', 60 * 1_000_000_000),
        ('H', 60 * 60 * 1_000_000_000),
    ];
    for (letter, nanos_per_unit) in units {
        let count = nanos / nanos_per_unit;
        if count <= MAX_COUNT {
            return format!("{count}{letter}");
        }
    }
    // A `Duration` tops out near 2^64 seconds, about 5.1e15 hours: more
    // than eight digits. Such a timeout means "never", so send the largest
    // one the header can express.
    format!("{MAX_COUNT}H")
}
