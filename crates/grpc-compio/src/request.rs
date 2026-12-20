#[cfg(any(feature = "client", test))]
use std::future::Future;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
#[cfg(any(feature = "client", test))]
use std::task::Poll;
use std::task::Waker;
use std::time::{Duration, Instant};

use futures_core::Stream;
use http::Extensions;

use crate::codec::compression::CallCompression;
use crate::codec::{CompressionEncoding, CompressionLevel};
use crate::metadata::{GRPC_TIMEOUT_HEADER, MetadataMap, MetadataValue};

/// An RPC call's input: the message (or message stream) together with the
/// metadata sent in the request headers.
///
/// Clients build one to start a call; handlers receive one.
#[derive(Debug)]
pub struct Request<T> {
    metadata: MetadataMap,
    message: T,
    extensions: Extensions,
}

/// Lets a client method take either a bare message or a [`Request`].
///
/// Generated clients accept `impl IntoRequest<M>`, so callers only build a
/// `Request` when they need to attach metadata or options. The trait is
/// sealed and already implemented for every type.
///
/// ```rust
/// use grpc_compio::{IntoRequest, Request};
///
/// struct Ping;
///
/// fn send(request: impl IntoRequest<Ping>) -> Request<Ping> {
///     request.into_request()
/// }
///
/// let plain = send(Ping);
/// let mut wrapped = Request::new(Ping);
/// wrapped.metadata_mut().insert("x-trace", "on".parse().unwrap());
/// let wrapped = send(wrapped);
/// assert!(plain.metadata().is_empty());
/// assert!(wrapped.metadata().get("x-trace").is_some());
/// ```
pub trait IntoRequest<T>: sealed::Sealed {
    /// Returns `self` as a request, wrapping a bare message if needed.
    fn into_request(self) -> Request<T>;
}

/// Lets a client-streaming or bidi method take either a stream or a
/// [`Request`] wrapping one.
///
/// Sealed; implemented for every `'static` [`Stream`] and for `Request`s of
/// such streams.
///
/// ```rust
/// use futures_util::stream;
/// use grpc_compio::{IntoStreamingRequest, Request};
///
/// fn upload<S: IntoStreamingRequest<Message = u32>>(input: S) -> Request<S::Stream> {
///     input.into_streaming_request()
/// }
///
/// let _ = upload(stream::iter(vec![1, 2, 3]));
/// let _ = upload(Request::new(stream::iter(vec![4, 5])));
/// ```
pub trait IntoStreamingRequest: sealed::Sealed {
    /// The stream sent to the server.
    type Stream: Stream<Item = Self::Message> + 'static;

    /// The type of each message in the stream.
    type Message;

    /// Returns `self` as a request carrying the stream.
    fn into_streaming_request(self) -> Request<Self::Stream>;
}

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
        self.connect_info().and_then(|info| info.local)
    }

    /// The peer's address on the connection this call arrived on.
    ///
    /// `None` on the client side, and on connections that have no socket
    /// address, such as Unix sockets and in-process transports.
    pub fn remote_addr(&self) -> Option<SocketAddr> {
        self.connect_info().and_then(|info| info.remote)
    }

    fn connect_info(&self) -> Option<&ConnectInfo> {
        self.extensions.get()
    }

    /// On the server, how the connection this call arrived on is secured:
    /// plaintext, TLS or local credentials, and the
    /// [`SecurityLevel`](crate::credentials::SecurityLevel) that gives.
    ///
    /// `None` on the client side.
    pub fn auth_info(&self) -> Option<crate::credentials::AuthInfo> {
        self.connect_info().map(|info| info.auth)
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
        let PeerCertificates(chain) = self.extensions.get()?;
        Some(Arc::clone(chain))
    }

    /// When a server-side call must finish.
    ///
    /// The server derives it from the client's `grpc-timeout` header, or its
    /// own configured timeout if that is sooner. `None` means the call may
    /// run indefinitely.
    pub fn deadline(&self) -> Option<Instant> {
        self.extensions.get::<Deadline>().map(|d| d.0)
    }

    #[cfg(any(feature = "server", test))]
    pub(crate) fn set_deadline(&mut self, deadline: Instant) {
        self.extensions.insert(Deadline(deadline));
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

    /// Client side: sets this call's `:authority`, in place of the
    /// channel's (`Endpoint::authority`, else its target's `host:port`).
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

    /// The authority set by [`set_authority`](Request::set_authority), if
    /// any.
    pub fn authority(&self) -> Option<&http::uri::Authority> {
        self.extensions.get::<CallAuthority>().map(|a| &a.0)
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
    /// Servers record connection details here, and interceptors can attach
    /// their own values for handlers to read:
    ///
    /// ```rust
    /// use grpc_compio::{Request, Status};
    ///
    /// #[derive(Clone)]
    /// struct Caller(String);
    ///
    /// fn authenticate(mut request: Request<()>) -> Result<Request<()>, Status> {
    ///     let user = request
    ///         .metadata()
    ///         .get("x-user")
    ///         .and_then(|v| v.to_str().ok())
    ///         .ok_or_else(|| Status::unauthenticated("missing x-user"))?
    ///         .to_owned();
    ///     request.extensions_mut().insert(Caller(user));
    ///     Ok(request)
    /// }
    ///
    /// let mut request = Request::new(());
    /// request.metadata_mut().insert("x-user", "ana".parse().unwrap());
    /// let request = authenticate(request).unwrap();
    /// assert_eq!(request.extensions().get::<Caller>().unwrap().0, "ana");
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
    ///   propagated from it is cancelled, on whatever task or core it runs.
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

impl<T> IntoRequest<T> for T {
    fn into_request(self) -> Request<T> {
        Request::new(self)
    }
}

impl<T> IntoRequest<T> for Request<T> {
    fn into_request(self) -> Request<T> {
        self
    }
}

impl<S: Stream + 'static> IntoStreamingRequest for S {
    type Stream = S;
    type Message = S::Item;

    fn into_streaming_request(self) -> Request<S> {
        Request::new(self)
    }
}

impl<S: Stream + 'static> IntoStreamingRequest for Request<S> {
    type Stream = S;
    type Message = S::Item;

    fn into_streaming_request(self) -> Request<S> {
        self
    }
}

mod sealed {
    pub trait Sealed {}

    impl<T> Sealed for T {}
}

/// Formats `timeout` as a `grpc-timeout` value: up to eight decimal digits
/// followed by a unit letter (`n`, `u`, `m`, `S`, `M` or `H`), using the
/// smallest unit whose count still fits.
fn encode_timeout(timeout: Duration) -> String {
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

/// Cancels an outgoing call from anywhere, including other threads.
///
/// Get one from [`Request::cancellation_handle`]. Only client calls can be
/// cancelled this way.
#[derive(Debug, Clone, Default)]
pub struct CancellationHandle {
    shared: Arc<CancelState>,
}

#[derive(Debug, Default)]
struct CancelState {
    fired: AtomicBool,
    waiter: Mutex<Option<Waker>>,
}

impl CancelState {
    fn waiter(&self) -> std::sync::MutexGuard<'_, Option<Waker>> {
        self.waiter.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl CancellationHandle {
    /// Aborts the call: unless it already ended normally, its stream is
    /// reset with `RST_STREAM`. Takes `self` so a handle fires at most once.
    pub fn cancel(self) {
        self.shared.fired.store(true, Ordering::Release);
        let parked = self.shared.waiter().take();
        if let Some(waker) = parked {
            waker.wake();
        }
    }

    /// `true` once any clone of this handle has been cancelled.
    #[cfg(any(feature = "client", test))]
    pub(crate) fn is_cancelled(&self) -> bool {
        self.shared.fired.load(Ordering::Acquire)
    }

    /// Completes when the handle is cancelled.
    #[cfg(any(feature = "client", test))]
    pub(crate) fn cancelled(&self) -> impl Future<Output = ()> + '_ {
        std::future::poll_fn(move |cx| {
            if self.is_cancelled() {
                return Poll::Ready(());
            }
            self.shared.waiter().replace(cx.waker().clone());
            // `cancel` may have fired after the first check but before the
            // waker was stored, in which case nobody will wake us.
            if self.is_cancelled() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
    }
}

/// What a child call takes from its parent server call: see
/// [`Request::propagate_from_with`]. The default propagates the deadline
/// and cancellation, as gRPC C++ `GRPC_PROPAGATE_DEFAULTS`.
///
/// ```rust
/// use grpc_compio::PropagationOptions;
///
/// let options = PropagationOptions::new().deadline(false);
/// assert!(!options.is_deadline_propagated());
/// assert!(options.is_cancellation_propagated());
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PropagationOptions {
    deadline: bool,
    cancellation: bool,
}

impl Default for PropagationOptions {
    fn default() -> Self {
        Self {
            deadline: true,
            cancellation: true,
        }
    }
}

impl PropagationOptions {
    /// The deadline and cancellation both propagate.
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether the child ends by the parent's deadline. As gRPC C++
    /// `enable_deadline_propagation` / `disable_deadline_propagation`.
    pub fn deadline(mut self, propagate: bool) -> Self {
        self.deadline = propagate;
        self
    }

    /// Whether the parent's cancellation cancels the child. As gRPC C++
    /// `enable_cancellation_propagation` /
    /// `disable_cancellation_propagation`.
    pub fn cancellation(mut self, propagate: bool) -> Self {
        self.cancellation = propagate;
        self
    }

    /// Whether the deadline propagates.
    pub fn is_deadline_propagated(&self) -> bool {
        self.deadline
    }

    /// Whether cancellation propagates.
    pub fn is_cancellation_propagated(&self) -> bool {
        self.cancellation
    }
}

/// A server call, as its children see it: the server cancels it when the
/// call ends cancelled, which cancels every child adopted by it. The server
/// puts one in each request's extensions.
#[derive(Debug, Clone, Default)]
pub(crate) struct ParentCall(Arc<Mutex<Children>>);

/// The children of a [`ParentCall`]. Held weakly: a child that has ended
/// needs no cancelling.
#[derive(Debug, Default)]
struct Children {
    cancelled: bool,
    handles: Vec<Weak<CancelState>>,
}

impl ParentCall {
    fn children(&self) -> std::sync::MutexGuard<'_, Children> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Cancels the child `handle` belongs to when this call is cancelled.
    /// `false` when it already was: the child must not start.
    #[cfg(any(feature = "client", test))]
    pub(crate) fn adopt(&self, handle: &CancellationHandle) -> bool {
        let mut children = self.children();
        if children.cancelled {
            return false;
        }
        // Drops the children that have ended before the list grows, so a
        // long call making many short ones keeps a short list.
        if children.handles.len() == children.handles.capacity() {
            children.handles.retain(|child| child.strong_count() > 0);
        }
        children.handles.push(Arc::downgrade(&handle.shared));
        true
    }

    /// The call ended cancelled: cancels its children, and those adopted
    /// from now on.
    #[cfg(any(feature = "server", test))]
    pub(crate) fn cancel(&self) {
        let handles = {
            let mut children = self.children();
            children.cancelled = true;
            std::mem::take(&mut children.handles)
        };
        for shared in handles.iter().filter_map(Weak::upgrade) {
            CancellationHandle { shared }.cancel();
        }
    }
}

/// What a child call took from its parent server call.
#[derive(Debug, Clone)]
#[cfg_attr(not(feature = "client"), allow(dead_code))]
pub(crate) struct Propagated {
    /// The parent's deadline.
    pub(crate) deadline: Option<Instant>,
    /// The parent, to cancel the child with it.
    pub(crate) call: Option<ParentCall>,
}

/// When the server took a call's request head: the start of its deadline
/// and of its observed duration. The server puts this in each request's
/// extensions, so it travels with a call handed to another core.
#[derive(Debug, Clone, Copy)]
#[cfg(feature = "server")]
pub(crate) struct CallArrived(pub(crate) Instant);

/// The socket addresses of the connection a call came in on. The server puts
/// this in each request's extensions.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct ConnectInfo {
    pub(crate) local: Option<SocketAddr>,
    pub(crate) remote: Option<SocketAddr>,
    /// How the connection is secured.
    pub(crate) auth: crate::credentials::AuthInfo,
}

/// The client certificate chain of a TLS connection, put in each request's
/// extensions by the server.
#[cfg(feature = "tls")]
#[derive(Debug, Clone)]
pub(crate) struct PeerCertificates(pub(crate) crate::transport::tls::PeerCerts);

#[derive(Debug, Clone, Copy)]
struct Deadline(Instant);

#[derive(Debug, Clone, Copy)]
struct WaitForReady(bool);

/// The `:authority` of one client call.
#[derive(Debug, Clone)]
pub(crate) struct CallAuthority(pub(crate) http::uri::Authority);

#[cfg(test)]
mod tests {
    use super::*;
    use std::pin::pin;
    use std::task::{Context, Wake};

    #[test]
    fn timeout_uses_finest_unit_that_fits_eight_digits() {
        let cases = [
            (Duration::ZERO, "0n"),
            (Duration::from_nanos(99_999_999), "99999999n"),
            (Duration::from_nanos(100_000_000), "100000u"),
            (Duration::from_nanos(100_000_999), "100000u"),
            (Duration::from_secs(99), "99000000u"),
            (Duration::from_secs(100), "100000m"),
            (Duration::from_secs(100_000), "100000S"),
            (Duration::from_secs(100_000_000), "1666666M"),
            (Duration::from_secs(6_000_000_000), "1666666H"),
            (Duration::MAX, "99999999H"),
        ];
        for (timeout, want) in cases {
            assert_eq!(encode_timeout(timeout), want, "{timeout:?}");
        }
    }

    #[test]
    fn set_timeout_writes_the_header() {
        let mut request = Request::new(());
        request.set_timeout(Duration::from_micros(1500));
        assert_eq!(request.metadata().get("grpc-timeout").unwrap(), "1500000n");
    }

    #[test]
    fn from_http_moves_headers_and_extensions() {
        #[derive(Clone, PartialEq, Debug)]
        struct Tag(u8);

        let mut http = http::Request::new("body");
        http.headers_mut()
            .insert("user-agent", http::HeaderValue::from_static("probe/0.1"));
        http.extensions_mut().insert(Tag(9));

        let request = Request::from_http(http).map(str::len);
        assert_eq!(request.metadata().get("user-agent").unwrap(), "probe/0.1");
        assert_eq!(request.extensions().get::<Tag>(), Some(&Tag(9)));
        let (metadata, extensions, len) = request.into_parts();
        assert_eq!(len, 4);
        let again = Request::from_parts(metadata, extensions, len);
        assert_eq!(again.metadata().len(), 1);
    }

    #[test]
    fn options_default_off() {
        let mut request = Request::new(0u8);
        assert!(!request.wait_for_ready());
        assert!(request.deadline().is_none());
        assert!(request.local_addr().is_none());
        assert!(request.remote_addr().is_none());

        request.set_wait_for_ready(true);
        assert!(request.wait_for_ready());
        request.set_wait_for_ready(false);
        assert!(!request.wait_for_ready());

        let at = Instant::now();
        request.set_deadline(at);
        assert_eq!(request.deadline(), Some(at));

        let remote = "10.1.2.3:4444".parse().unwrap();
        assert!(request.auth_info().is_none());
        request.extensions_mut().insert(ConnectInfo {
            local: None,
            remote: Some(remote),
            auth: crate::credentials::AuthInfo::TLS,
        });
        assert_eq!(request.remote_addr(), Some(remote));
        assert_eq!(request.auth_info(), Some(crate::credentials::AuthInfo::TLS));
        assert!(request.local_addr().is_none());
    }

    struct CountWakes(std::sync::atomic::AtomicUsize);

    impl Wake for CountWakes {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn handles_from_one_request_share_state() {
        let mut request = Request::new(());
        let first = request.cancellation_handle();
        let second = request.cancellation_handle();
        assert!(!first.is_cancelled());

        let counter = Arc::new(CountWakes(0.into()));
        let waker = Waker::from(counter.clone());
        let mut cx = Context::from_waker(&waker);
        let mut wait = pin!(first.cancelled());
        assert!(wait.as_mut().poll(&mut cx).is_pending());

        second.cancel();
        assert_eq!(counter.0.load(Ordering::SeqCst), 1);
        assert!(wait.as_mut().poll(&mut cx).is_ready());

        let stored = request.remove_cancellation_handle().unwrap();
        assert!(stored.is_cancelled());
        assert!(request.remove_cancellation_handle().is_none());
    }

    #[test]
    fn cancel_works_across_threads() {
        let handle = CancellationHandle::default();
        let remote = handle.clone();
        std::thread::spawn(move || remote.cancel()).join().unwrap();
        assert!(handle.is_cancelled());
    }

    #[test]
    fn propagation_options_default_to_both() {
        let options = PropagationOptions::new();
        assert_eq!(options, PropagationOptions::default());
        assert!(options.is_deadline_propagated());
        assert!(options.is_cancellation_propagated());
        let none = options.deadline(false).cancellation(false);
        assert!(!none.is_deadline_propagated());
        assert!(!none.is_cancellation_propagated());
    }

    #[test]
    fn propagating_from_a_client_request_takes_nothing() {
        let mut child = Request::new(());
        child.propagate_from(&Request::new(1));
        let taken = child.propagated().unwrap();
        assert!(taken.deadline.is_none());
        assert!(taken.call.is_none());
    }

    #[test]
    fn propagating_takes_what_the_options_say() {
        let at = Instant::now();
        let mut parent = Request::new(());
        parent.set_deadline(at);
        parent.extensions_mut().insert(ParentCall::default());
        let mut child = Request::new(());
        child.propagate_from(&parent);
        assert_eq!(child.propagated().unwrap().deadline, Some(at));
        assert!(child.propagated().unwrap().call.is_some());
        let only_cancel = PropagationOptions::new().deadline(false);
        child.propagate_from_with(&parent, only_cancel);
        assert!(child.propagated().unwrap().deadline.is_none());
        assert!(child.propagated().unwrap().call.is_some());
        let only_deadline = PropagationOptions::new().cancellation(false);
        child.propagate_from_with(&parent, only_deadline);
        assert_eq!(child.propagated().unwrap().deadline, Some(at));
        assert!(child.propagated().unwrap().call.is_none());
    }

    #[test]
    fn a_cancelled_parent_cancels_its_live_children_and_refuses_new_ones() {
        let parent = ParentCall::default();
        let live = CancellationHandle::default();
        assert!(parent.adopt(&live));
        // Ended children are dropped as the list grows.
        for _ in 0..16 {
            assert!(parent.adopt(&CancellationHandle::default()));
        }
        assert!(parent.children().handles.len() < 16);
        parent.cancel();
        assert!(live.is_cancelled());
        assert!(parent.children().handles.is_empty());
        assert!(!parent.adopt(&CancellationHandle::default()));
    }
}
