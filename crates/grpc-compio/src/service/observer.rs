//! Call observers: sync hooks at the start and end of each call on a
//! server, and at each event in between, for metrics, tracing and logging.

use std::cell::Cell;
use std::fmt;
use std::net::SocketAddr;
use std::time::Duration;
#[cfg(feature = "server")]
use std::{fmt, rc::Rc, time::Instant};

use crate::Status;
use crate::metadata::MetadataMap;
#[cfg(feature = "server")]
use crate::request::{CallArrived, ConnectInfo};
#[cfg(feature = "server")]
use crate::rt;

/// Sees every call a server serves start, and makes a [`CallSpan`] that
/// sees its messages and its end. Set with
/// [`Server::observer`](crate::transport::Server::observer).
///
/// The hooks are sync and run on the call's core, inline with the call: they
/// should only record. This is the place for metrics (calls, codes,
/// latency, message counts) and tracing, in place of tower layers.
///
/// ```
/// use std::cell::Cell;
/// use std::rc::Rc;
/// use std::time::Duration;
///
/// use grpc_compio::service::{CallInfo, CallObserver, CallSpan};
/// use grpc_compio::{Code, Status};
///
/// #[derive(Default)]
/// struct CountErrors(Rc<Cell<u64>>);
///
/// struct Span(Rc<Cell<u64>>);
///
/// impl CallObserver for CountErrors {
///     type Span = Span;
///     fn on_start(&self, _call: &CallInfo<'_>) -> Span {
///         Span(self.0.clone())
///     }
/// }
///
/// impl CallSpan for Span {
///     fn on_end(self, status: &Status, _elapsed: Duration) {
///         if status.code() != Code::Ok {
///             self.0.set(self.0.get() + 1);
///         }
///     }
/// }
///
/// let server = grpc_compio::transport::Server::builder().observer(CountErrors::default());
/// ```
pub trait CallObserver: 'static {
    /// What follows one call from its start to its end.
    type Span: CallSpan;

    /// A call has started: its head arrived and names a service.
    fn on_start(&self, call: &CallInfo<'_>) -> Self::Span;
}

/// One call, from its start to its end, as a [`CallObserver`] follows it.
///
/// Every hook but [`on_end`](CallSpan::on_end) has an empty default. The
/// hooks that carry bytes see the bytes the call has anyway: nothing is
/// copied for them.
pub trait CallSpan: 'static {
    /// The handler took a request message.
    fn on_message_received(&self) {}

    /// A response message went out to the transport.
    fn on_message_sent(&self) {}

    /// The handler took a request message of `size` bytes on the wire: as
    /// the client sent it (compressed, if it was), without its 5-byte prefix.
    /// By default this calls [`on_message_received`](Self::on_message_received).
    fn on_message_received_bytes(&self, size: usize) {
        let _ = size;
        self.on_message_received();
    }

    /// A response message of `size` bytes on the wire went out to the
    /// transport: compressed, if the call compresses, without its 5-byte
    /// prefix. By default this calls
    /// [`on_message_sent`](Self::on_message_sent).
    fn on_message_sent_bytes(&self, size: usize) {
        let _ = size;
        self.on_message_sent();
    }

    /// The handler took the request message `message`: its serialized
    /// bytes, decompressed, without the gRPC prefix. Called right before
    /// [`on_message_received`](CallSpan::on_message_received).
    fn on_request_message(&self, message: &[u8]) {
        let _ = message;
    }

    /// The handler read past the last request message: the client ended
    /// the request (half-close). Called at most once, after every request
    /// message the handler took.
    fn on_request_end(&self) {}

    /// The response headers are settled, with the handler's `metadata`:
    /// they go out now, or with the first response message, which comes
    /// right after. Not called for a response that is only a status
    /// (Trailers-Only).
    fn on_response_headers(&self, metadata: &MetadataMap) {
        let _ = metadata;
    }

    /// The response message `message` went out to the transport: its
    /// serialized bytes, before compression, without the gRPC prefix.
    /// Called right before [`on_message_sent`](CallSpan::on_message_sent),
    /// except for a message the handler compressed itself
    /// ([`Responses::send_compressed`](crate::server::Responses::send_compressed)),
    /// whose plain bytes the server never sees.
    fn on_response_message(&self, message: &[u8]) {
        let _ = message;
    }

    /// The client reset the call or the connection broke: nothing more is
    /// sent. Called right before [`on_end`](CallSpan::on_end), which then
    /// has `Cancelled`.
    fn on_cancel(&self) {}

    /// The call ended, `elapsed` after it started. Called exactly once per
    /// call, with the status the client was sent: the handler's or an
    /// interceptor's, `DeadlineExceeded` when the deadline passed, or
    /// `Cancelled` when the client reset the call or the connection broke
    /// (nothing is sent then).
    fn on_end(self, status: &Status, elapsed: Duration);
}

/// What an observer learns about a call when it starts.
#[derive(Debug)]
pub struct CallInfo<'a> {
    method: &'a str,
    authority: Option<&'a str>,
    metadata: &'a MetadataMap,
    peer: Option<SocketAddr>,
    call_type: Option<CallType>,
    deadline: Option<Instant>,
}

impl<'a> CallInfo<'a> {
    /// The path the call names: `/package.Service/Method`.
    pub fn method(&self) -> &'a str {
        self.method
    }

    /// The authority the call names (`:authority`, as `host:port`), when
    /// it has one.
    pub fn authority(&self) -> Option<&'a str> {
        self.authority
    }

    /// When the call's deadline passes: the client's `grpc-timeout` or the
    /// server's own cap, whichever comes first.
    pub fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    /// The call's request metadata, as the client sent it.
    pub fn metadata(&self) -> &'a MetadataMap {
        self.metadata
    }

    /// The client's address, when the transport has one.
    pub fn peer(&self) -> Option<SocketAddr> {
        self.peer
    }

    /// The kind of method called, when the service knows it (generated
    /// services do; see [`Service::call_type`]).
    ///
    /// [`Service::call_type`]: crate::server::Service::call_type
    pub fn call_type(&self) -> Option<CallType> {
        self.call_type
    }
}

/// The kind of a method: whether its requests and responses stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum CallType {
    /// One request message, one response message.
    Unary,
    /// A stream of request messages, one response message.
    ClientStreaming,
    /// One request message, a stream of response messages.
    ServerStreaming,
    /// Streams both ways.
    BidiStreaming,
}

impl CallType {
    /// The kind of a method whose requests (`client_streaming`) and
    /// responses (`server_streaming`) stream or not.
    pub fn new(client_streaming: bool, server_streaming: bool) -> Self {
        match (client_streaming, server_streaming) {
            (false, false) => CallType::Unary,
            (true, false) => CallType::ClientStreaming,
            (false, true) => CallType::ServerStreaming,
            (true, true) => CallType::BidiStreaming,
        }
    }
}

/// A `CallObserver` behind a pointer, so the server isn't generic over it.
#[cfg(feature = "server")]
trait DynObserver {
    fn start(&self, call: &CallInfo<'_>) -> Box<dyn DynSpan>;
}

#[cfg(feature = "server")]
impl<O: CallObserver> DynObserver for O {
    fn start(&self, call: &CallInfo<'_>) -> Box<dyn DynSpan> {
        Box::new(self.on_start(call))
    }
}

#[cfg(feature = "server")]
trait DynSpan {
    fn received(&self, message: &[u8], size: usize);
    fn sent(&self, message: Option<&[u8]>, size: usize);
    fn request_end(&self);
    fn response_headers(&self, metadata: &MetadataMap);
    fn cancel(&self);
    fn end(self: Box<Self>, status: &Status, elapsed: Duration);
}

#[cfg(feature = "server")]
impl<S: CallSpan> DynSpan for S {
    fn received(&self, message: &[u8], size: usize) {
        self.on_request_message(message);
        self.on_message_received_bytes(size);
    }

    fn sent(&self, message: Option<&[u8]>, size: usize) {
        if let Some(message) = message {
            self.on_response_message(message);
        }
        self.on_message_sent_bytes(size);
    }

    fn request_end(&self) {
        self.on_request_end();
    }

    fn response_headers(&self, metadata: &MetadataMap) {
        self.on_response_headers(metadata);
    }

    fn cancel(&self) {
        self.on_cancel();
    }

    fn end(self: Box<Self>, status: &Status, elapsed: Duration) {
        (*self).on_end(status, elapsed);
    }
}

/// A server's observer, if it has one.
#[cfg(feature = "server")]
#[derive(Clone, Default)]
pub(crate) struct Observer(Option<Rc<dyn DynObserver>>);

#[cfg(feature = "server")]
impl fmt::Debug for Observer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(if self.0.is_some() {
            "Some(CallObserver)"
        } else {
            "None"
        })
    }
}

#[cfg(feature = "server")]
impl Observer {
    pub(crate) fn new(observer: impl CallObserver) -> Self {
        Observer(Some(Rc::new(observer)))
    }

    /// Starts following the call of `head`, if there is an observer.
    pub(crate) fn start(
        &self,
        head: &mut http::request::Parts,
        call_type: Option<CallType>,
        deadline: Option<Instant>,
    ) -> Option<ObservedCall> {
        let observer = self.0.as_ref()?;
        // From when the request head arrived, as the deadline: a call that
        // runs to its deadline lasts at least its timeout, however long it
        // took to get here (routing, a hand-off to another core).
        let start = head
            .extensions
            .get::<CallArrived>()
            .map_or_else(rt::now, |arrived| arrived.0);
        let metadata = MetadataMap::from_headers(std::mem::take(&mut head.headers));
        let info = CallInfo {
            method: head.uri.path(),
            authority: head.uri.authority().map(|a| a.as_str()),
            metadata: &metadata,
            peer: head
                .extensions
                .get::<ConnectInfo>()
                .and_then(|info| info.remote),
            call_type,
            deadline,
        };
        let span = observer.start(&info);
        head.headers = metadata.into_headers();
        Some(ObservedCall {
            span: Some(span),
            start,
            request_ended: Cell::new(false),
            headers_seen: Cell::new(false),
        })
    }
}

/// A call an observer follows. Ends it exactly once: with `end`, or as
/// `Cancelled` when dropped before that.
#[cfg(feature = "server")]
pub(crate) struct ObservedCall {
    span: Option<Box<dyn DynSpan>>,
    start: Instant,
    request_ended: Cell<bool>,
    headers_seen: Cell<bool>,
}

#[cfg(feature = "server")]
impl ObservedCall {
    /// The handler took `message` (decompressed), which was `size` bytes on
    /// the wire.
    pub(crate) fn received(&self, message: &[u8], size: usize) {
        if let Some(span) = &self.span {
            span.received(message, size);
        }
    }

    /// A response message of `size` bytes on the wire went out; `message`
    /// is its plain bytes when the server has them.
    pub(crate) fn sent(&self, message: Option<&[u8]>, size: usize) {
        if let Some(span) = &self.span {
            span.sent(message, size);
        }
    }

    /// The handler read the end of the request; only the first time counts.
    pub(crate) fn request_end(&self) {
        if let Some(span) = &self.span
            && !self.request_ended.replace(true)
        {
            span.request_end();
        }
    }

    /// The response headers are settled, with `metadata`: they go out now,
    /// or with the message being queued. Only the first time counts.
    pub(crate) fn response_headers(&self, metadata: &mut http::HeaderMap) {
        if let Some(span) = &self.span
            && !self.headers_seen.replace(true)
        {
            let seen = MetadataMap::from_headers(std::mem::take(metadata));
            span.response_headers(&seen);
            *metadata = seen.into_headers();
        }
    }

    pub(crate) fn end(mut self, status: &Status) {
        self.end_with(status);
    }

    /// The client is gone: the call ends `status` (`Cancelled`).
    pub(crate) fn end_cancelled(mut self, status: &Status) {
        if let Some(span) = &self.span {
            span.cancel();
        }
        self.end_with(status);
    }

    fn end_with(&mut self, status: &Status) {
        if let Some(span) = self.span.take() {
            span.end(status, rt::now().saturating_duration_since(self.start));
        }
    }
}

#[cfg(feature = "server")]
impl Drop for ObservedCall {
    fn drop(&mut self) {
        if self.span.is_some() {
            self.end_with(&Status::cancelled("the call was dropped"));
        }
    }
}
