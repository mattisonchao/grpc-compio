#[cfg(any(feature = "client", test))]
use std::future::Future;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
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
}
