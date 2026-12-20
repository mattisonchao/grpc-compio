//! Call observers: sync hooks at the start and end of each call, on a
//! server or a client, and at each event in between, for metrics, tracing
//! and logging.

#[cfg(feature = "server")]
use std::cell::Cell;
#[cfg(feature = "server")]
use std::fmt;
use std::net::SocketAddr;
#[cfg(feature = "server")]
use std::rc::Rc;
use std::time::{Duration, Instant};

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

/// Sees every call start, and makes a [`CallSpan`] that sees its messages
/// and its end. The same trait serves both sides: set it on a server with
/// [`Server::observer`](crate::server::Server::observer), and on a client
/// with [`Channel::observer`](crate::client::Channel::observer) or
/// [`Endpoint::observer`](crate::client::Endpoint::observer). Observers
/// add up: each one set sees every call, in the order they were set.
///
/// The hooks are sync and run on the call's core, inline with the call: they
/// should only record, and can't change the call (a
/// [`CallHook`](crate::service::CallHook) can). This is the place for
/// metrics (calls, codes, latency, message counts), tracing and logging, in
/// place of tower layers.
///
/// On a client, [`on_start`](Self::on_start) runs when the call is made on
/// the channel, before the channel's layers and call credentials, and the
/// span then sees the call as it goes to the wire: what the
/// [`CallSpan`] hooks name the request is what the client sends, and the
/// response what it receives.
///
/// [`on_start`](Self::on_start) runs inside the call's `tracing` span
/// (`grpc.server`, or a generated client's `grpc.client`), so an observer
/// can keep [`tracing::Span::current`] and report the call's later events
/// into it.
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

    /// A call has started: on a server, its head arrived and names a
    /// service; on a client, the caller made it on the channel.
    fn on_start(&self, call: &CallInfo<'_>) -> Self::Span;

    /// The server's overload protection acted: it refused a connection,
    /// made a call wait, shed one, or failed one past its memory budget.
    /// See [`OverloadEvent`]. Empty by default; never called on a client.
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
/// copied for them. "Sent" and "received" are from the side observing: a
/// server receives requests and sends responses, a client the other way
/// round.
pub trait CallSpan: 'static {
    /// A message was received: on a server, the handler took a request
    /// message; on a client, the caller read a response message.
    fn on_message_received(&self) {}

    /// A message went out to the transport: a response message on a
    /// server, a request message on a client.
    fn on_message_sent(&self) {}

    /// A message of `size` bytes on the wire was received (see
    /// [`on_message_received`](Self::on_message_received)): as the peer
    /// sent it (compressed, if it was), without its 5-byte prefix. By
    /// default this calls
    /// [`on_message_received`](Self::on_message_received).
    fn on_message_received_bytes(&self, size: usize) {
        let _ = size;
        self.on_message_received();
    }

    /// A message of `size` bytes on the wire went out to the transport (see
    /// [`on_message_sent`](Self::on_message_sent)): compressed, if the call
    /// compresses, without its 5-byte prefix. On a client that retries, a
    /// new attempt that replays the request reports each message sent anew.
    /// By default this calls [`on_message_sent`](Self::on_message_sent).
    fn on_message_sent_bytes(&self, size: usize) {
        let _ = size;
        self.on_message_sent();
    }

    /// The request message `message`, as serialized bytes without the gRPC
    /// prefix. On a server, the handler took it (decompressed), right
    /// before [`on_message_received`](CallSpan::on_message_received). On a
    /// client, the caller queued it, before compression; a message queued
    /// already compressed
    /// ([`ClientStream::send_compressed_message`](crate::client::ClientStream::send_compressed_message))
    /// isn't seen, since the client never has its plain bytes.
    fn on_request_message(&self, message: &[u8]) {
        let _ = message;
    }

    /// The request ended (half-close). On a server, the handler read past
    /// the last request message; on a client, the caller ended the
    /// request. Called at most once, after every request message.
    fn on_request_end(&self) {}

    /// The response headers, with their `metadata`. On a server, they are
    /// settled: they go out now, or with the first response message, which
    /// comes right after. On a client, they arrived. Not called for a
    /// response that is only a status (Trailers-Only).
    fn on_response_headers(&self, metadata: &MetadataMap) {
        let _ = metadata;
    }

    /// The response message `message`, as serialized bytes without the
    /// gRPC prefix. On a server, it went out to the transport (before
    /// compression), right before
    /// [`on_message_sent`](CallSpan::on_message_sent), except for a message
    /// the handler compressed itself
    /// ([`Responses::send_compressed_message`](crate::server::Responses::send_compressed_message)),
    /// whose plain bytes the server never sees. On a client, the caller
    /// read it (decompressed), right before
    /// [`on_message_received`](CallSpan::on_message_received).
    fn on_response_message(&self, message: &[u8]) {
        let _ = message;
    }

    /// Client only: the response's trailers arrived (with `grpc-status`
    /// and the rest of the status), or its only header block, for a
    /// Trailers-Only response. A call that ends without them (cancelled,
    /// past its deadline, or broken) has none.
    fn on_response_trailers(&self, trailers: &MetadataMap) {
        let _ = trailers;
    }

    /// Client only: the pick of an attempt named the locality of its
    /// endpoint, as gRFC A78's `grpc.lb.locality` label (xDS clusters do):
    /// `{region=..., zone=..., sub_zone=...}`. The default
    /// [`on_optional_label`](Self::on_optional_label) calls it for that
    /// label; a span that overrides `on_optional_label` hears the locality
    /// there instead. An attempt whose pick named no locality tells
    /// nothing.
    fn on_locality(&self, locality: &str) {
        let _ = locality;
    }

    /// Client only: the pick of an attempt named the optional label `key` =
    /// `value`, as gRFC A66's optional labels: A78's `grpc.lb.locality`,
    /// A89's `grpc.lb.backend_service`, or any other a policy sets with
    /// [`Picked::with_label`](crate::client::lb::Picked::with_label). Told
    /// once per label, in the order the pick set them, when the attempt's
    /// stream opens, so after the
    /// [`on_attempt_end`](Self::on_attempt_end) of the attempt before. An
    /// attempt whose pick set no labels tells nothing.
    ///
    /// By default it passes `grpc.lb.locality` on to
    /// [`on_locality`](Self::on_locality) and ignores the rest.
    fn on_optional_label(&self, key: &str, value: &str) {
        // `client::lb::LOCALITY_LABEL`, which builds without the client.
        if key == "grpc.lb.locality" {
            self.on_locality(value);
        }
    }

    /// Client only: the attempt's stream opened on a connection to `addr`,
    /// the server its pick chose. Told once per attempt, when its stream
    /// opens: again for each retry, hedged attempt and transparent retry,
    /// so after the [`on_attempt_end`](Self::on_attempt_end) of the attempt
    /// before, and before the attempt's
    /// [`on_response_headers`](Self::on_response_headers). Not told for a
    /// connection without an IP address (a Unix socket, or an in-process or
    /// custom transport without one). [`CallInfo::remote_addr`] stays
    /// `None` on a client: nothing is picked when the call starts.
    fn on_remote_addr(&self, addr: SocketAddr) {
        let _ = addr;
    }

    /// Client only: an attempt ended with `status`, and the call goes on
    /// with another (gRFC A6): a retry, a hedged attempt, or a transparent
    /// retry of a stream the server refused unprocessed. A hedged attempt
    /// cancelled because another won ends with `CANCELLED`. The last
    /// attempt's end is the call's: see [`on_end`](Self::on_end).
    fn on_attempt_end(&self, status: &Status) {
        let _ = status;
    }

    /// Client only: the attempt that just ended
    /// ([`on_attempt_end`](Self::on_attempt_end), called right before) is
    /// followed by a transparent retry, which doesn't count against the
    /// retry policy.
    fn on_transparent_retry(&self) {}

    /// Client only: what the call's attempts came to (gRFC A45): its
    /// retries, transparent retries, hedged attempts, and the time it spent
    /// waiting between attempts. Called once, right before
    /// [`on_end`](Self::on_end), for every call that opened a stream.
    #[cfg(feature = "client")]
    fn on_retry_stats(&self, stats: crate::client::RetryStats) {
        let _ = stats;
    }

    /// The call was cancelled: on a server, the client reset it or the
    /// connection broke, so nothing more is sent; on a client, the caller
    /// cancelled it or dropped it. Called right before
    /// [`on_end`](CallSpan::on_end), which then has `Cancelled`.
    fn on_cancel(&self) {}

    /// The call ended, `elapsed` after it started. Called exactly once per
    /// call, after every [`CallHook`](crate::service::CallHook) of the call
    /// ran, with the status they left.
    ///
    /// On a server, that is the status the client was sent: the handler's
    /// or an interceptor's, `DeadlineExceeded` when the deadline passed, or
    /// `Cancelled` when the client reset the call or the connection broke
    /// (nothing is sent then). On a client, it is the status the caller
    /// gets, also for a call that failed before it reached a server (no
    /// connection, a layer that refused it) or that was dropped while
    /// opening (`Cancelled`).
    fn on_end(self, status: &Status, elapsed: Duration);
}

/// What an observer learns about a call when it starts.
///
/// On a client: the [`path`](Self::path), the request's
/// [`metadata`](Self::metadata) as the caller set it (before the channel's
/// layers and call credentials run), the [`deadline`](Self::deadline), the
/// [`authority`](Self::authority) the request overrides, if any, and the
/// [`call_type`](Self::call_type) for a generated client. No server has
/// been picked yet, so [`remote_addr`](Self::remote_addr) is `None`: the
/// span hears each attempt's server in [`CallSpan::on_remote_addr`].
#[derive(Debug)]
pub struct CallInfo<'a> {
    path: &'a str,
    authority: Option<&'a str>,
    metadata: &'a MetadataMap,
    remote_addr: Option<SocketAddr>,
    call_type: Option<CallType>,
    deadline: Option<Instant>,
    handed_off: bool,
    client: bool,
    telemetry_label: Option<&'a str>,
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

    /// When the call's deadline passes. On a server: the client's
    /// `grpc-timeout` or the server's own cap, whichever comes first. On a
    /// client: the request's timeout, or the endpoint's default.
    pub fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    /// The call's request metadata: as the client sent it, on a server; as
    /// the caller set it, on a client.
    pub fn metadata(&self) -> &'a MetadataMap {
        self.metadata
    }

    /// The client's address, when the transport has one. Always `None` on
    /// a client: see [`CallSpan::on_remote_addr`].
    pub fn remote_addr(&self) -> Option<SocketAddr> {
        self.remote_addr
    }

    /// The kind of method called: on a server, when the service knows it
    /// (generated services do; see [`Service::call_type`]); on a client,
    /// when a generated client made the call.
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

    /// Whether a client is making the call ([`Channel::observer`]), rather
    /// than a server serving it ([`Server::observer`]): for an observer
    /// set on both sides that treats them apart.
    ///
    /// [`Channel::observer`]: crate::client::Channel::observer
    /// [`Server::observer`]: crate::server::Server::observer
    pub fn is_client(&self) -> bool {
        self.client
    }

    /// The label the application gave a client call for its metrics
    /// ([gRFC A108]'s `grpc.client.call.custom`), with a
    /// [`TelemetryLabel`](crate::client::TelemetryLabel) in the request's
    /// extensions. `None` without one, and on a server.
    ///
    /// [gRFC A108]: https://github.com/grpc/proposal/blob/master/A108-otel-custom-per-call-label.md
    pub fn telemetry_label(&self) -> Option<&'a str> {
        self.telemetry_label
    }

    /// The call a client makes.
    #[cfg(feature = "client")]
    pub(crate) fn client(
        path: &'a str,
        authority: Option<&'a str>,
        metadata: &'a MetadataMap,
        call_type: Option<CallType>,
        deadline: Option<Instant>,
    ) -> Self {
        CallInfo {
            path,
            authority,
            metadata,
            remote_addr: None,
            call_type,
            deadline,
            handed_off: false,
            client: true,
            telemetry_label: None,
        }
    }

    /// This client call, with the application's telemetry label.
    #[cfg(feature = "client")]
    pub(crate) fn with_telemetry_label(mut self, label: Option<&'a str>) -> Self {
        self.telemetry_label = label;
        self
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

/// A `CallObserver` behind a pointer, so servers and channels aren't
/// generic over it.
pub(crate) trait DynObserver {
    fn start(&self, call: &CallInfo<'_>) -> Box<dyn DynSpan>;
    #[cfg_attr(not(feature = "server"), allow(dead_code))]
    fn overload(&self, event: OverloadEvent);
}

impl<O: CallObserver> DynObserver for O {
    fn start(&self, call: &CallInfo<'_>) -> Box<dyn DynSpan> {
        Box::new(self.on_start(call))
    }

    fn overload(&self, event: OverloadEvent) {
        self.on_overload(event);
    }
}

/// A `CallSpan` behind a pointer.
pub(crate) trait DynSpan {
    #[cfg_attr(not(feature = "server"), allow(dead_code))]
    fn received(&self, message: &[u8], size: usize);
    #[cfg_attr(not(feature = "server"), allow(dead_code))]
    fn sent(&self, message: Option<&[u8]>, size: usize);
    fn request_end(&self);
    fn response_headers(&self, metadata: &MetadataMap);
    fn cancel(&self);
    fn end(self: Box<Self>, status: &Status, elapsed: Duration);
    #[cfg(feature = "client")]
    fn client(&self) -> &dyn ClientSpan;
}

/// The client's view of a `CallSpan`: messages in the client's direction,
/// and the client-only events.
#[cfg(feature = "client")]
pub(crate) trait ClientSpan {
    fn request_message(&self, message: &[u8]);
    fn sent_bytes(&self, size: usize);
    fn response_message(&self, message: &[u8], size: usize);
    fn response_trailers(&self, trailers: &MetadataMap);
    fn optional_label(&self, key: &str, value: &str);
    fn remote_addr(&self, addr: SocketAddr);
    fn attempt_end(&self, status: &Status, transparent_retry: bool);
    fn retry_stats(&self, stats: crate::client::RetryStats);
}

#[cfg(feature = "client")]
impl<S: CallSpan> ClientSpan for S {
    fn request_message(&self, message: &[u8]) {
        self.on_request_message(message);
    }

    fn sent_bytes(&self, size: usize) {
        self.on_message_sent_bytes(size);
    }

    fn response_message(&self, message: &[u8], size: usize) {
        self.on_response_message(message);
        self.on_message_received_bytes(size);
    }

    fn response_trailers(&self, trailers: &MetadataMap) {
        self.on_response_trailers(trailers);
    }

    fn optional_label(&self, key: &str, value: &str) {
        self.on_optional_label(key, value);
    }

    fn remote_addr(&self, addr: SocketAddr) {
        self.on_remote_addr(addr);
    }

    fn attempt_end(&self, status: &Status, transparent_retry: bool) {
        self.on_attempt_end(status);
        if transparent_retry {
            self.on_transparent_retry();
        }
    }

    fn retry_stats(&self, stats: crate::client::RetryStats) {
        self.on_retry_stats(stats);
    }
}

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

    #[cfg(feature = "client")]
    fn client(&self) -> &dyn ClientSpan {
        self
    }
}

/// A server's observer and its channelz hook, if it has them.
#[cfg(feature = "server")]
#[derive(Clone, Default)]
pub(crate) struct Observer {
    user: Vec<Rc<dyn DynObserver>>,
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
            .field("user", &self.user.len())
            .field("channelz", &self.channelz.is_some())
            .finish()
    }
}

#[cfg(feature = "server")]
impl Observer {
    /// Has `observer` see every call too, after the ones added before it.
    pub(crate) fn add(&mut self, observer: impl CallObserver) {
        self.user.push(Rc::new(observer));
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
        for observer in &self.user {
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
        if self.user.is_empty() && serving.is_none() {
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
        let span = (!self.user.is_empty()).then(|| {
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
                client: false,
                telemetry_label: None,
            };
            let spans = self.user.iter().map(|o| o.start(&info)).collect();
            head.headers = metadata.into_headers();
            Spans(spans)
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
    span: Option<Spans>,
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

/// The spans of every observer of one call, in the order the observers
/// were added.
pub(crate) struct Spans(pub(crate) Vec<Box<dyn DynSpan>>);

impl Spans {
    #[cfg_attr(not(feature = "server"), allow(dead_code))]
    fn received(&self, message: &[u8], size: usize) {
        self.0.iter().for_each(|s| s.received(message, size));
    }

    #[cfg_attr(not(feature = "server"), allow(dead_code))]
    fn sent(&self, message: Option<&[u8]>, size: usize) {
        self.0.iter().for_each(|s| s.sent(message, size));
    }

    pub(crate) fn request_end(&self) {
        self.0.iter().for_each(|s| s.request_end());
    }

    pub(crate) fn response_headers(&self, metadata: &MetadataMap) {
        self.0.iter().for_each(|s| s.response_headers(metadata));
    }

    pub(crate) fn cancel(&self) {
        self.0.iter().for_each(|s| s.cancel());
    }

    pub(crate) fn end(self, status: &Status, elapsed: Duration) {
        for span in self.0 {
            span.end(status, elapsed);
        }
    }

    /// Runs `event` on each span's client view.
    #[cfg(feature = "client")]
    pub(crate) fn each(&self, event: impl Fn(&dyn ClientSpan)) {
        for span in &self.0 {
            event(span.client());
        }
    }
}

#[cfg(all(test, feature = "client"))]
mod tests {
    use super::*;

    #[test]
    fn a_client_call_carries_its_telemetry_label() {
        let metadata = MetadataMap::new();
        let call = CallInfo::client("/s/m", None, &metadata, None, None);
        assert_eq!(call.telemetry_label(), None);
        let call = call.with_telemetry_label(Some("checkout"));
        assert_eq!(call.telemetry_label(), Some("checkout"));
        assert!(call.is_client());
    }
}
