//! Call observers: sync hooks at the start and end of each call on a
//! server, and at each event in between, for metrics, tracing and logging.

#[cfg(feature = "server")]
use std::cell::Cell;
use std::net::SocketAddr;
use std::time::{Duration, Instant};
#[cfg(feature = "server")]
use std::{fmt, rc::Rc};

use crate::Status;
#[cfg(feature = "server")]
use crate::channelz::{CallCounters, Channelz, ServerNode, SocketCounters, SocketNode};
use crate::metadata::MetadataMap;
#[cfg(feature = "server")]
use crate::request::{CallArrived, ConnectInfo};
#[cfg(feature = "server")]
use crate::server::redirect::HandedOff;
#[cfg(feature = "server")]
use crate::{Code, rt};

/// Sees every call a server serves start, and makes a [`CallSpan`] that
/// sees its messages and its end. Set with
/// [`Server::observer`](crate::server::Server::observer).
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
/// let server = grpc_compio::server::Server::builder().observer(CountErrors::default());
/// ```
pub trait CallObserver: 'static {
    /// What follows one call from its start to its end.
    type Span: CallSpan;

    /// A call has started: its head arrived and names a service.
    fn on_start(&self, call: &CallInfo<'_>) -> Self::Span;

    /// The server's overload protection acted: it refused a connection,
    /// made a call wait, shed one, or failed one past its memory budget.
    /// See [`OverloadEvent`]. Empty by default.
    fn on_overload(&self, event: OverloadEvent) {
        let _ = event;
    }
}

/// What a server's overload protection did, as
/// [`CallObserver::on_overload`] learns it. Each carries the client's
/// address, when the connection has one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum OverloadEvent {
    /// A connection was closed as soon as it was accepted: its core served
    /// [`Server::max_connections`](crate::server::Server::max_connections)
    /// already.
    ConnectionRefused {
        /// The client's address.
        peer: Option<SocketAddr>,
    },
    /// A call waits for room on its connection, behind
    /// [`Server::concurrency_limit_per_connection`](crate::server::Server::concurrency_limit_per_connection).
    /// It starts (or its deadline ends it) later, as any call: through
    /// [`on_start`](CallObserver::on_start), unless the client cancels it
    /// first ([`QueuedCallCancelled`](Self::QueuedCallCancelled)).
    CallQueued {
        /// The client's address.
        peer: Option<SocketAddr>,
    },
    /// A call was shed with `RESOURCE_EXHAUSTED`: its connection's queue
    /// was full, or its core past a
    /// [`LoadShed`](crate::server::LoadShed) limit. The observer sees it
    /// start and end too, as every call the server answers.
    CallShed {
        /// The client's address.
        peer: Option<SocketAddr>,
    },
    /// A call ended `RESOURCE_EXHAUSTED` for its core's memory budget,
    /// [`LoadShed::max_buffered_bytes`](crate::server::LoadShed::max_buffered_bytes):
    /// it arrived while the core held its budget of request bytes (shed
    /// before its handler ran), or a request message of it didn't fit
    /// (failed while it ran). Not reported as [`CallShed`](Self::CallShed)
    /// as well. The observer sees the call end, as every call.
    CallOverMemoryBudget {
        /// The client's address.
        peer: Option<SocketAddr>,
    },
    /// The client cancelled a call while it waited (a
    /// [`CallQueued`](Self::CallQueued) one): it left the queue at once,
    /// giving back its place there. It never started, so the observer never
    /// sees it start or end.
    QueuedCallCancelled {
        /// The client's address.
        peer: Option<SocketAddr>,
    },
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
    /// ([`Responses::send_compressed_message`](crate::server::Responses::send_compressed_message)),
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
    path: &'a str,
    authority: Option<&'a str>,
    metadata: &'a MetadataMap,
    remote_addr: Option<SocketAddr>,
    call_type: Option<CallType>,
    deadline: Option<Instant>,
    handed_off: bool,
}

impl<'a> CallInfo<'a> {
    /// The path the call names: `/package.Service/Method`.
    pub fn path(&self) -> &'a str {
        self.path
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
    pub fn remote_addr(&self) -> Option<SocketAddr> {
        self.remote_addr
    }

    /// The kind of method called, when the service knows it (generated
    /// services do; see [`Service::call_type`]).
    ///
    /// [`Service::call_type`]: crate::server::Service::call_type
    pub fn call_type(&self) -> Option<CallType> {
        self.call_type
    }

    /// Whether the call hopped to its owner core: true for a call that core
    /// routing ([`route_by`]) handed from the core that accepted it to
    /// another core, false for a call served where it arrived.
    ///
    /// Counts calls that hop; a steady rate means stale hints or unsteered
    /// clients.
    ///
    /// [`route_by`]: crate::server::Server::route_by
    pub fn is_handed_off(&self) -> bool {
        self.handed_off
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
    fn overload(&self, event: OverloadEvent);
}

#[cfg(feature = "server")]
impl<O: CallObserver> DynObserver for O {
    fn start(&self, call: &CallInfo<'_>) -> Box<dyn DynSpan> {
        Box::new(self.on_start(call))
    }

    fn overload(&self, event: OverloadEvent) {
        self.on_overload(event);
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

/// A server's observer and its channelz hook, if it has them.
#[cfg(feature = "server")]
#[derive(Clone, Default)]
pub(crate) struct Observer {
    user: Option<Rc<dyn DynObserver>>,
    channelz: Option<ChannelzHook>,
}

/// Where a server reports to channelz: the registry, and once serving, its
/// node on this core.
#[cfg(feature = "server")]
#[derive(Clone)]
struct ChannelzHook {
    channelz: Channelz,
    serving: Option<Rc<Serving>>,
}

#[cfg(feature = "server")]
struct Serving {
    server: ServerNode,
    _listener: SocketNode,
}

#[cfg(feature = "server")]
impl fmt::Debug for Observer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Observer")
            .field("user", &self.user.as_ref().map(|_| "CallObserver"))
            .field("channelz", &self.channelz.is_some())
            .finish()
    }
}

#[cfg(feature = "server")]
impl Observer {
    /// Has `observer` see every call, in place of any earlier one.
    pub(crate) fn set(&mut self, observer: impl CallObserver) {
        self.user = Some(Rc::new(observer));
    }

    /// Reports the server's calls and connections to `channelz`.
    pub(crate) fn set_channelz(&mut self, channelz: &Channelz) {
        self.channelz = Some(ChannelzHook {
            channelz: channelz.clone(),
            serving: None,
        });
    }

    /// The server starts serving on this core, listening on `local`:
    /// registers it with channelz, if on.
    pub(crate) fn serve(&mut self, local: Option<SocketAddr>) {
        if let Some(hook) = &mut self.channelz {
            let name = local.map(|local| local.to_string()).unwrap_or_default();
            let server = hook.channelz.server(name);
            let listener = server.listen_socket(local);
            hook.serving = Some(Rc::new(Serving {
                server,
                _listener: listener,
            }));
        }
    }

    /// Tells the observer, if any, what overload protection did.
    pub(crate) fn overload(&self, event: OverloadEvent) {
        if let Some(observer) = &self.user {
            observer.overload(event);
        }
    }

    /// A connection was accepted: registers it with channelz, if on. Keep
    /// the node while the connection lives.
    pub(crate) fn open_socket(
        &self,
        local: Option<SocketAddr>,
        remote: Option<SocketAddr>,
    ) -> Option<SocketNode> {
        let serving = self.channelz.as_ref()?.serving.as_ref()?;
        Some(serving.server.socket(local, remote))
    }

    /// Starts following the call of `head`, arrived on `socket`, if there
    /// is an observer or channelz.
    pub(crate) fn start(
        &self,
        head: &mut http::request::Parts,
        call_type: Option<CallType>,
        deadline: Option<Instant>,
        socket: Option<&SocketNode>,
    ) -> Option<ObservedCall> {
        let serving = self
            .channelz
            .as_ref()
            .and_then(|hook| hook.serving.as_ref());
        if self.user.is_none() && serving.is_none() {
            return None;
        }
        // From when the request head arrived, as the deadline: a call that
        // runs to its deadline lasts at least its timeout, however long it
        // took to get here (routing, a hand-off to another core).
        let start = head
            .extensions
            .get::<CallArrived>()
            .map_or_else(rt::now, |arrived| arrived.0);
        let tally = serving.map(|serving| {
            let calls = serving.server.calls_rc().clone();
            calls.call_started_at(start);
            let socket = socket.map(|socket| socket.counters_rc().clone());
            if let Some(socket) = &socket {
                socket.remote_stream_started_at(start);
            }
            Tally { calls, socket }
        });
        let span = self.user.as_ref().map(|observer| {
            let metadata = MetadataMap::from_headers(std::mem::take(&mut head.headers));
            let info = CallInfo {
                path: head.uri.path(),
                authority: head.uri.authority().map(|a| a.as_str()),
                metadata: &metadata,
                remote_addr: head
                    .extensions
                    .get::<ConnectInfo>()
                    .and_then(|info| info.remote),
                call_type,
                deadline,
                handed_off: head.extensions.get::<HandedOff>().is_some(),
            };
            let span = observer.start(&info);
            head.headers = metadata.into_headers();
            span
        });
        Some(ObservedCall {
            span,
            start,
            tally,
            request_ended: Cell::new(false),
            headers_seen: Cell::new(false),
        })
    }
}

/// The channelz counters a call bumps.
#[cfg(feature = "server")]
struct Tally {
    calls: Rc<CallCounters>,
    socket: Option<Rc<SocketCounters>>,
}

/// A call an observer or channelz follows. Ends it exactly once: with
/// `end`, or as `Cancelled` when dropped before that.
#[cfg(feature = "server")]
pub(crate) struct ObservedCall {
    span: Option<Box<dyn DynSpan>>,
    start: Instant,
    tally: Option<Tally>,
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
        if let Some(socket) = self.tally.as_ref().and_then(|t| t.socket.as_ref()) {
            socket.message_received();
        }
    }

    /// A response message of `size` bytes on the wire went out; `message`
    /// is its plain bytes when the server has them.
    pub(crate) fn sent(&self, message: Option<&[u8]>, size: usize) {
        if let Some(span) = &self.span {
            span.sent(message, size);
        }
        if let Some(socket) = self.tally.as_ref().and_then(|t| t.socket.as_ref()) {
            socket.message_sent();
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
        if let Some(tally) = self.tally.take() {
            let ok = status.code() == Code::Ok;
            tally.calls.call_ended(ok);
            if let Some(socket) = tally.socket {
                socket.stream_ended(ok);
            }
        }
        if let Some(span) = self.span.take() {
            span.end(status, rt::now().saturating_duration_since(self.start));
        }
    }
}

#[cfg(feature = "server")]
impl Drop for ObservedCall {
    fn drop(&mut self) {
        if self.span.is_some() || self.tally.is_some() {
            self.end_with(&Status::cancelled("the call was dropped"));
        }
    }
}
