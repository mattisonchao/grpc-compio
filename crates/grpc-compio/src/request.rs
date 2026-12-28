#[cfg(any(feature = "client", test))]
use std::future::Future;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
#[cfg(any(feature = "client", test))]
use std::task::Poll;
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

mod cancel;
mod methods;
mod propagation;

use cancel::*;
#[cfg(test)]
use methods::encode_timeout;
pub(crate) use propagation::ParentCall;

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

/// Cancels an outgoing call from anywhere, including other threads.
///
/// Get one from [`Request::cancellation_handle`]. Only client calls can be
/// cancelled this way.
#[derive(Debug, Clone, Default)]
pub struct CancellationHandle {
    shared: Arc<CancelState>,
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

/// What a child call took from its parent server call.
#[derive(Debug, Clone)]
#[cfg_attr(not(feature = "client"), allow(dead_code))]
pub(crate) struct Propagated {
    /// The parent's deadline.
    pub(crate) deadline: Option<Instant>,
    /// The parent, to cancel the child with it.
    pub(crate) call: Option<ParentCall>,
}

/// What the server notes of each call, in the request's extensions, so it
/// travels with a call handed to another slot. One value for all of it: the
/// extensions have room for three before they grow, and growing would cost
/// every call another allocation.
#[derive(Debug, Clone)]
#[cfg(any(feature = "server", test))]
#[cfg_attr(not(feature = "server"), allow(dead_code))]
pub(crate) struct CallArrived {
    /// When the server took the call's request head: the start of its
    /// deadline and of its observed duration.
    pub(crate) at: Instant,
    /// When the call must finish.
    pub(crate) deadline: Option<Instant>,
    /// The `:authority` (or `Host`) the client named. Kept apart from
    /// [`CallAuthority`] so a received request passed on to a client keeps
    /// the channel's authority.
    pub(crate) authority: Option<http::uri::Authority>,
    /// Another slot took the call and handed it to this one
    /// (`CallInfo::is_handed_off`).
    pub(crate) handed_off: bool,
}

/// The socket addresses of the connection a call came in on. The server puts
/// this in each request's extensions.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct ConnectInfo {
    pub(crate) local: Option<SocketAddr>,
    pub(crate) remote: Option<SocketAddr>,
    /// How the connection is secured.
    pub(crate) auth: crate::credentials::AuthInfo,
    /// The peer process's credentials, on a Unix socket.
    #[cfg(unix)]
    pub(crate) peer_cred: Option<crate::transport::UCred>,
}

/// The client certificate chain of a TLS connection, put in each request's
/// extensions by the server.
#[cfg(feature = "tls")]
#[derive(Debug, Clone)]
pub(crate) struct PeerCertificates(pub(crate) crate::transport::tls::PeerCerts);

/// What a request's extensions say of the connection it came in on: the one
/// place that reads them, for every type that shows a request.
#[derive(Clone, Copy)]
pub(crate) struct Connection<'a>(pub(crate) &'a Extensions);

impl Connection<'_> {
    fn info(self) -> Option<ConnectInfo> {
        self.0.get().copied()
    }

    pub(crate) fn local_addr(self) -> Option<SocketAddr> {
        self.info()?.local
    }

    pub(crate) fn remote_addr(self) -> Option<SocketAddr> {
        self.info()?.remote
    }

    pub(crate) fn auth_info(self) -> Option<crate::credentials::AuthInfo> {
        Some(self.info()?.auth)
    }

    #[cfg(unix)]
    pub(crate) fn peer_cred(self) -> Option<crate::transport::UCred> {
        self.info()?.peer_cred
    }

    /// The client's certificate chain, leaf first.
    #[cfg(feature = "tls")]
    pub(crate) fn peer_certs(self) -> Option<crate::transport::tls::PeerCerts> {
        let PeerCertificates(chain) = self.0.get()?;
        Some(chain.clone())
    }
}

#[derive(Debug, Clone, Copy)]
struct WaitForReady(bool);

/// Whether a call is safe to repeat (`Request::set_idempotent`).
#[derive(Debug, Clone, Copy)]
pub(crate) struct Idempotent(pub(crate) bool);

/// The `:authority` of one client call.
#[derive(Debug, Clone)]
pub(crate) struct CallAuthority(pub(crate) http::uri::Authority);

#[cfg(test)]
mod tests;
