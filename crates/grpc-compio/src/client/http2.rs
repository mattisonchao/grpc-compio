//! The client's call-transport boundary implemented on h2.
//!
//! An [`Http2`] is one connection. h2 needs its connection future polled
//! for anything to move, so the handshake spawns a task that does only
//! that, and notes what the subchannel's driver reads: the server's stream
//! limit, and how the connection ended. Calls hold the connection by `Rc`,
//! so they keep it (and its task) alive after the channel lets go of it.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker, ready};
use std::time::Instant;

use bytes::Bytes;
use h2::client::{ResponseFuture, SendRequest};
use h2::{Ping, PingPong, Reason, RecvStream, SendStream};
use http::{HeaderMap, Request, Uri};
use tokio::io::{AsyncRead, AsyncWrite};
use tracing::{Instrument, Span};

use super::endpoint::Endpoint;
use super::goaway_watch::GoAwayWatch;
use super::owner::subchannel::Disconnect;
use super::transport::{
    CallStream, ClientTransport, EndSignal, Ended, Head, OpenFuture, Peer, Reset, StreamClosed,
};
use crate::codec::Chunk;
use crate::transport::bdp::Bdp;
use crate::transport::header_limits;
use crate::transport::io::TrackedIo;
use crate::transport::peer_settings::{Direction, PeerSettings};
use crate::{Code, Status, rt};

/// What the connection's task notes for the rest of the connection.
#[derive(Default)]
struct Noted {
    /// The server's `SETTINGS_MAX_CONCURRENT_STREAMS`, once known.
    limit: Cell<Option<u32>>,
    /// The connection ended on a GOAWAY with ENHANCE_YOUR_CALM.
    too_many_pings: Cell<bool>,
    /// The error code of the GOAWAY the server sent, if it sent one.
    goaway: Cell<Option<u32>>,
    /// The kind of socket error the connection ended on, if it did.
    io_error: Cell<Option<std::io::ErrorKind>>,
}

/// The connection's one PING at a time, shared by keep-alive (asked from
/// the subchannel's task) and the BDP estimator (in the connection's
/// task). Only the connection's task polls for the ACK, and wakes
/// keep-alive when it comes.
#[derive(Default)]
struct Pings {
    ping: RefCell<Option<PingPong>>,
    /// Keep-alive waits for an ACK.
    keepalive_out: Cell<bool>,
    /// The ACK keep-alive waited for came.
    keepalive_acked: Cell<bool>,
    keepalive_waker: Cell<Option<Waker>>,
    /// A BDP ping is out.
    bdp_out: Cell<bool>,
    /// The connection's task, to poll for the ACK of a keep-alive ping.
    task_waker: Cell<Option<Waker>>,
}

impl Pings {
    fn out(&self) -> bool {
        self.keepalive_out.get() || self.bdp_out.get()
    }

    fn send(&self) -> bool {
        self.ping
            .borrow_mut()
            .as_mut()
            .is_some_and(|p| p.send_ping(Ping::opaque()).is_ok())
    }

    /// In the connection's task: polls for the ACK of the ping out; true
    /// when it came.
    fn poll_ack(&self, cx: &mut Context<'_>) -> bool {
        self.task_waker.set(Some(cx.waker().clone()));
        if !self.out() {
            return false;
        }
        let mut ping = self.ping.borrow_mut();
        let Some(ping) = ping.as_mut() else {
            return false;
        };
        // An error is the connection's, which ends it.
        matches!(ping.poll_pong(cx), Poll::Ready(Ok(_)))
    }
}

/// An HTTP/2 connection to a server.
pub(crate) struct Http2 {
    /// Opens streams; taken by `close_with`, so h2 can end the connection
    /// once the calls let their streams go.
    send: RefCell<Option<SendRequest<Chunk>>>,
    /// Set by `close_with`, which wakes every call so each resets its
    /// stream.
    closing: Cell<bool>,
    /// The waker of each open call, by its id: one slot per call, removed
    /// when the call goes.
    call_wakers: RefCell<BTreeMap<u64, Waker>>,
    next_call: Cell<u64>,
    /// The server: its address and certificates, when known.
    peer: Peer,
    ended: Rc<EndSignal>,
    noted: Rc<Noted>,
    last_read: Rc<Cell<Instant>>,
    calls: Cell<usize>,
    /// Frames with request headers or data sent, for keep-alive.
    frames_sent: Cell<u64>,
    /// A stream failed because the server is closing the connection.
    going_away: Cell<bool>,
    /// The error code of the server's GOAWAY, as read: the connection takes
    /// no new calls, though the ones on it go on (#205).
    goaway_seen: Rc<Cell<Option<u32>>>,
    /// Set by `close_with`: the status of every call still on it.
    closed: RefCell<Option<Status>>,
    pings: Rc<Pings>,
    /// Set when the client lets go: the connection's task then has
    /// CLOSE_GRACE to end the connection.
    let_go: Rc<EndSignal>,
    /// The connection's span.
    span: Span,
    /// The endpoint dialed.
    target: Uri,
    /// The server's key in the HTTP/3 cache, when this connection may make
    /// way for HTTP/3 on its advertisement.
    discovery: Option<String>,
    /// The server advertised HTTP/3: this connection takes no new calls, so
    /// the next one is dialed over HTTP/3.
    moving: Cell<bool>,
    /// The `SETTINGS_MAX_HEADER_LIST_SIZE` the server announced.
    server_header_limit: Rc<Cell<Option<u32>>>,
}

impl Http2 {
    /// A call sent request headers or data: keep-alive may ping again.
    fn note_sent(&self) {
        self.frames_sent.set(self.frames_sent.get() + 1);
    }

    /// Notes the `alt-svc` of a response: when the server advertises HTTP/3
    /// and no backoff holds it back, this connection makes way for it.
    fn note_alt_svc(&self, headers: &HeaderMap) {
        let (Some(key), Some(value)) = (&self.discovery, headers.get(http::header::ALT_SVC)) else {
            return;
        };
        let Ok(value) = value.to_str() else { return };
        let now = rt::now();
        if super::alt_svc::with_cache(|cache| cache.advertised(key, value, now))
            && !self.moving.replace(true)
        {
            // The subchannel's driver sees it, and dials the next connection.
            self.ended.nudge();
            let _in = self.span.enter();
            tracing::debug!(
                alt_svc = value,
                "the server speaks HTTP/3; moving new calls to it"
            );
        }
    }

    /// Starts HTTP/2 on `io` with `endpoint`'s settings. `peer` is who
    /// `io` is connected to, as far as known. The connection's task runs in
    /// the current span.
    pub(crate) async fn handshake<I>(
        io: I,
        endpoint: &Endpoint,
        peer: Peer,
    ) -> Result<Rc<Self>, Status>
    where
        I: AsyncRead + AsyncWrite + Unpin + 'static,
    {
        let limits = endpoint.header_limits();
        let theirs = PeerSettings::new(Direction::ToClient, endpoint.encoder_header_table_size());
        let ours = PeerSettings::new(Direction::ToServer, None)
            .announcing(limits.h2_limit(), limits.hard());
        // The server's GOAWAY, seen on the raw bytes as it comes (#205).
        let ended = Rc::new(EndSignal::default());
        let (io, goaway_seen) = GoAwayWatch::new(io, ended.clone());
        let (io, last_read) = TrackedIo::new(io, theirs, ours);
        let has_read = io.has_read();
        let server_header_limit = io.max_header_list_size();
        let bytes_read = io.bytes_read();
        // Adaptive windows start at the configured sizes and only grow.
        let (stream_window, connection_window) =
            (endpoint.stream_window(), endpoint.connection_window());
        let mut bdp = endpoint.adaptive_window().then(|| Bdp::new(stream_window));
        let mut builder = h2::client::Builder::new();
        builder
            // gRPC has no use for server push; as gRPC C++ and tonic, say so.
            .enable_push(false)
            .initial_window_size(stream_window)
            .initial_connection_window_size(connection_window)
            // A burst of small messages within the window is no attack.
            .data_frame_budget(crate::transport::small_data_frame_budget(connection_window))
            .max_header_list_size(limits.h2_limit());
        if let Some(size) = endpoint.max_frame_size_value() {
            builder.max_frame_size(size);
        }
        if let Some(max) = endpoint.max_local_error_reset_streams_value() {
            builder.max_local_error_reset_streams(Some(max));
        }
        if let Some(size) = endpoint.header_table_size_value() {
            builder.header_table_size(size);
        }
        let (send, mut connection) = builder.handshake::<_, Chunk>(io).await.map_err(|e| {
            tracing::debug!(error = %e, "HTTP/2 handshake failed");
            connection_error(format!("http2 handshake: {e}"))
        })?;
        let pings = Rc::new(Pings {
            ping: RefCell::new(connection.ping_pong()),
            ..Pings::default()
        });
        let span = Span::current();
        let noted = Rc::new(Noted::default());
        // Set once the server's preface (its SETTINGS frame) arrives: bytes
        // that are not HTTP/2, such as a TLS alert, do not count.
        let spoke = Rc::new(EndSignal::default());
        // Set once the client lets go of the connection: the task is
        // detached, so h2 can still send what it has (a GOAWAY, resets) and
        // shut the socket down, for at most CLOSE_GRACE. Dropping the task
        // instead would close the socket with that unsent.
        let let_go = Rc::new(EndSignal::default());
        {
            let guard = Ended(ended.clone());
            let noted = noted.clone();
            let spoke = spoke.clone();
            let pings = pings.clone();
            let let_go = let_go.clone();
            rt::spawn(
                async move {
                    let _ended = guard;
                    let mut grace = None;
                    let result = poll_fn(|cx| {
                        if let_go.poll_set(cx).is_ready() {
                            let grace =
                                grace.get_or_insert_with(|| Box::pin(rt::sleep(CLOSE_GRACE)));
                            if grace.as_mut().poll(cx).is_ready() {
                                return Poll::Ready(None);
                            }
                        }
                        let polled = Pin::new(&mut connection).poll(cx);
                        pings_step(
                            &pings,
                            bdp.as_mut(),
                            &bytes_read,
                            connection_window,
                            &mut connection,
                            cx,
                        );
                        if has_read.get() && !spoke.is_set() {
                            spoke.set();
                        }
                        let limit = connection.max_concurrent_send_streams();
                        noted
                            .limit
                            .set((limit < u32::MAX as usize).then_some(limit as u32));
                        polled.map(Some)
                    })
                    .await;
                    let Some(result) = result else {
                        tracing::debug!(
                            reason = "let go of, and not closed within the grace",
                            "connection closed"
                        );
                        return;
                    };
                    match result {
                        // While the client holds the connection, h2 ends it
                        // cleanly only after the server's GOAWAY (NO_ERROR).
                        Ok(()) => {
                            if !let_go.is_set() && noted.goaway.get().is_none() {
                                noted.goaway.set(Some(u32::from(Reason::NO_ERROR)));
                            }
                            tracing::debug!(reason = ?Reason::NO_ERROR, "received GOAWAY");
                            tracing::debug!(
                                reason = "the server closed it after GOAWAY",
                                "connection closed"
                            );
                        }
                        Err(error) => {
                            if let Some(io) = error.get_io() {
                                noted.io_error.set(Some(io.kind()));
                            }
                            if error.is_go_away() && error.is_remote() {
                                noted.goaway.set(error.reason().map(u32::from));
                            }
                            if error.is_go_away()
                                && error.reason() == Some(Reason::ENHANCE_YOUR_CALM)
                            {
                                noted.too_many_pings.set(true);
                            }
                            if let Some(reason) = error.reason()
                                && error.is_go_away()
                                && error.is_remote()
                            {
                                tracing::debug!(?reason, "received GOAWAY");
                            }
                            tracing::debug!(reason = %error, "connection closed");
                        }
                    }
                }
                .instrument(span.clone()),
            )
            .detach();
        };
        let http2 = Rc::new(Http2 {
            send: RefCell::new(Some(send)),
            closing: Cell::new(false),
            call_wakers: RefCell::new(BTreeMap::new()),
            next_call: Cell::new(0),
            peer,
            ended,
            noted,
            last_read,
            calls: Cell::new(0),
            frames_sent: Cell::new(0),
            going_away: Cell::new(false),
            goaway_seen,
            closed: RefCell::new(None),
            pings,
            let_go,
            target: endpoint.uri().clone(),
            span,
            #[cfg(feature = "http3")]
            discovery: endpoint.discovery_key(),
            #[cfg(not(feature = "http3"))]
            discovery: None,
            moving: Cell::new(false),
            server_header_limit,
        });
        // As gRPC, the connection is up only once the server has spoken: one
        // that closes before (not an HTTP/2 server, or one shedding load) is
        // a failed dial, which backs off. The dial's timeout bounds the wait.
        poll_fn(|cx| {
            if spoke.poll_set(cx).is_ready() {
                return Poll::Ready(Ok(()));
            }
            if http2.ended.poll_set(cx).is_ready() {
                tracing::debug!(
                    error = "the connection closed before the server's preface",
                    "HTTP/2 handshake failed"
                );
                return Poll::Ready(Err(connection_error(
                    "the connection closed before the server's HTTP/2 preface".into(),
                )));
            }
            Poll::Pending
        })
        .await?;
        tracing::debug!("HTTP/2 handshake done");
        Ok(http2)
    }

    /// The status of a call h2 failed with `error`.
    fn status_of(&self, error: &h2::Error, expired: bool) -> Status {
        if let Some(status) = &*self.closed.borrow() {
            return status.clone(); // coverage: unreachable (callers check closed_now first, and closing sets the status)
        }
        if error.is_go_away() && error.is_remote() {
            self.going_away.set(true);
            // An ENHANCE_YOUR_CALM GOAWAY needs no note here for the
            // keep-alive backoff (gRFC A8): the GoAwayWatch read its code
            // before h2 failed any stream with it.
            if let Some(reason) = error.reason() {
                self.noted.goaway.set(Some(u32::from(reason)));
            } // coverage: unreachable (h2's remote GOAWAY errors always carry a reason)
        }
        if error.is_io() || self.ended.is_set() {
            return connection_error(error.to_string());
        }
        let Some(reason) = error.reason() else {
            return Status::internal(error.to_string()); // coverage: unreachable (h2 gives no reasonless error here but I/O or a closed connection)
        };
        // As gRPC C++ maps a reset (grpc/grpc at 9e14164,
        // src/core/lib/transport/status_conversion.cc:30-38 and
        // src/core/ext/transport/chttp2/transport/http2_status.h:58-77) and
        // PROTOCOL-HTTP2.md's RST_STREAM table says: every other error code,
        // FLOW_CONTROL_ERROR included, is INTERNAL. (grpc-go gives
        // RESOURCE_EXHAUSTED for FLOW_CONTROL_ERROR.)
        let code = match reason {
            // A GOAWAY takes the connection down: its calls are unavailable
            // whatever its error code. ENHANCE_YOUR_CALM ("too_many_pings")
            // too, per gRFC A8; RESOURCE_EXHAUSTED is for a stream reset.
            _ if error.is_go_away() => Code::Unavailable,
            Reason::CANCEL if expired => Code::DeadlineExceeded,
            Reason::CANCEL => Code::Cancelled,
            Reason::REFUSED_STREAM => Code::Unavailable,
            Reason::ENHANCE_YOUR_CALM => Code::ResourceExhausted,
            Reason::INADEQUATE_SECURITY => Code::PermissionDenied,
            _ => Code::Internal,
        };
        let what = if error.is_go_away() {
            "connection closed by GOAWAY"
        } else {
            "stream terminated by RST_STREAM"
        };
        Status::new(code, format!("{what} with error code: {reason:?}"))
    }
}

/// How long a closed connection waits for its calls to reset their streams
/// (and h2 to send GOAWAY) before its socket is closed anyway.
const CLOSE_GRACE: std::time::Duration = std::time::Duration::from_secs(1);

/// A connection-level failure, worded as gRPC's.
fn connection_error(message: String) -> Status {
    Status::unavailable(format!("connection error: desc = \"transport: {message}\""))
}

impl ClientTransport for Http2 {
    fn peer(&self) -> Peer {
        self.peer.clone()
    }

    fn is_ended(&self) -> bool {
        self.ended.is_set()
            || self.going_away.get()
            || self.goaway_seen.get().is_some()
            || self.moving.get()
            || self.closed.borrow().is_some()
    }

    fn poll_ended(&self, cx: &mut Context<'_>) -> Poll<()> {
        self.ended.poll_set(cx)
    }

    fn open(self: Rc<Self>, head: Request<()>) -> OpenFuture {
        Box::pin(async move {
            // A head too big for the server fails here, the connection fine.
            let (parts, ()) = head.into_parts();
            let size = header_limits::request_size(&parts);
            let limit = self.server_header_limit.get();
            header_limits::check_peer_limit(size, limit, "request metadata")?;
            let head = Request::from_parts(parts, ());
            let Some(mut send) = self.send.borrow().clone() else {
                let closed = self.closed.borrow().clone();
                return Err(
                    closed.unwrap_or_else(|| connection_error("the connection is closed".into()))
                );
            };
            // A connection that can't open a stream takes no new calls: the
            // call, which never went out, is tried once more on another.
            let failed = |e: h2::Error| {
                self.going_away.set(true);
                self.status_of(&e, false)
            };
            poll_fn(|cx| send.poll_ready(cx)).await.map_err(failed)?;
            #[cfg(compio_sim)]
            let fault = crate::rt::sim::fault::hit(
                crate::rt::sim::fault::Site::ClientStream,
                Some(head.uri().path()),
            );
            let (response, stream) = send.send_request(head, false).map_err(failed)?;
            self.note_sent();
            #[cfg_attr(not(compio_sim), allow(unused_mut))]
            let mut call = H2Call::new(self, response, stream);
            #[cfg(compio_sim)]
            {
                call.fault = fault;
            }
            Ok(Box::new(call) as Box<dyn CallStream>)
        })
    }

    fn load(&self) -> usize {
        self.calls.get()
    }

    fn stream_limit(&self) -> Option<u32> {
        self.noted.limit.get()
    }

    fn last_read(&self) -> Option<Instant> {
        Some(self.last_read.get())
    }

    fn frames_sent(&self) -> u64 {
        self.frames_sent.get()
    }

    fn send_ping(&self) -> bool {
        let pings = &self.pings;
        if pings.keepalive_out.get() {
            return false;
        }
        // A BDP ping out answers for keep-alive too.
        let sent = pings.bdp_out.get() || pings.send();
        if sent {
            #[cfg(compio_sim)]
            {
                use crate::rt::sim::timing::{PingKind, Side, ping};
                ping(Side::Client, PingKind::Sent);
            }
            pings.keepalive_out.set(true);
            pings.keepalive_acked.set(false);
            // The connection's task polls for the ACK.
            if let Some(task) = pings.task_waker.take() {
                task.wake();
            } // coverage: unreachable (race: a keep-alive ping goes out before the connection's task registers its waker)
        }
        sent
    }

    fn poll_pong(&self, cx: &mut Context<'_>) -> Poll<()> {
        let pings = &self.pings;
        if pings.keepalive_acked.replace(false) {
            return Poll::Ready(());
        }
        // A failed connection never ACKs; its end comes through
        // `poll_ended`.
        pings.keepalive_waker.set(Some(cx.waker().clone()));
        Poll::Pending
    }

    fn too_many_pings(&self) -> bool {
        self.noted.too_many_pings.get()
            || self.goaway_seen.get() == Some(u32::from(Reason::ENHANCE_YOUR_CALM))
    }

    fn goaway_code(&self) -> Option<u32> {
        self.noted.goaway.get().or(self.goaway_seen.get())
    }

    fn disconnect_error(&self) -> Option<Disconnect> {
        self.noted.io_error.get().map(Disconnect::of_io)
    }

    fn close(&self) {
        self.close_with(Status::cancelled("the channel was closed"));
    }

    fn close_with(&self, status: Status) {
        if !self.ended.is_set() {
            let _in = self.span.enter();
            tracing::debug!(reason = %status, "closing connection");
        }
        self.closed.borrow_mut().get_or_insert(status);
        // On the wire, as grpc-go's Close: each call resets its stream
        // (RST_STREAM with CANCEL) as it wakes, and once no stream and no
        // `SendRequest` or ping handle is left, h2 sends GOAWAY (NO_ERROR)
        // and closes the connection, so the server sees every call end.
        drop(self.send.borrow_mut().take());
        drop(self.pings.ping.borrow_mut().take());
        self.closing.set(true);
        let wakers = std::mem::take(&mut *self.call_wakers.borrow_mut());
        for waker in wakers.into_values() {
            waker.wake();
        }
        self.ended.set();
        // A call that is never polled again holds its stream: after a
        // grace, the connection's task stops, which closes the socket.
        self.let_go.set();
    }
}

impl Drop for Http2 {
    /// With no handle left, h2 sends what it still has and closes the
    /// connection on its own; the task gets the grace for that.
    fn drop(&mut self) {
        drop(self.pings.ping.borrow_mut().take());
        self.let_go.set();
    }
}

/// One call's h2 stream, on the client.
pub(crate) struct H2Call {
    http2: Rc<Http2>,
    /// Its slot in the connection's wakers.
    id: u64,
    /// Let go (after a reset) once the connection is closed.
    send: Option<SendStream<Chunk>>,
    response: Response,
    refused: bool,
    /// What `grpc.client.stream` injects when the response head arrives,
    /// under compio-sim.
    #[cfg(compio_sim)]
    fault: Option<crate::rt::sim::fault::Fault>,
}

enum Response {
    Head(ResponseFuture),
    Body(RecvStream),
    /// Let go once the connection is closed.
    Gone,
}

impl H2Call {
    fn new(http2: Rc<Http2>, response: ResponseFuture, send: SendStream<Chunk>) -> Self {
        http2.calls.set(http2.calls.get() + 1);
        let id = http2.next_call.get();
        http2.next_call.set(id + 1);
        H2Call {
            http2,
            id,
            send: Some(send),
            response: Response::Head(response),
            refused: false,
            #[cfg(compio_sim)]
            fault: None,
        }
    }

    /// When the connection was closed on purpose: resets the stream with
    /// CANCEL and lets go of it, so h2 can send GOAWAY and close the
    /// connection, and gives the status the call ends with. Otherwise
    /// registers to be woken when it is.
    fn closed_now(&mut self, cx: &mut Context<'_>) -> Option<Status> {
        if !self.http2.closing.get() {
            let mut wakers = self.http2.call_wakers.borrow_mut();
            match wakers.get_mut(&self.id) {
                Some(waker) if waker.will_wake(cx.waker()) => {}
                Some(waker) => waker.clone_from(cx.waker()),
                None => {
                    wakers.insert(self.id, cx.waker().clone());
                }
            }
            return None;
        }
        if let Some(mut send) = self.send.take() {
            send.send_reset(Reason::CANCEL);
        }
        self.response = Response::Gone;
        self.http2.closed.borrow().clone()
    }
}

#[cfg(compio_sim)]
impl H2Call {
    /// `grpc.client.stream`, as the response head arrives: the stream is
    /// reset as by the server (the server did see the call, so it is never
    /// taken as refused), or the connection is taken as told to go away.
    fn inject_fault(&mut self) -> Option<Status> {
        use crate::rt::sim::fault::Fault;
        match self.fault.take()? {
            Fault::Reset(code) => {
                let reason = Reason::from(code);
                if let Some(mut send) = self.send.take() {
                    send.send_reset(reason);
                }
                self.response = Response::Gone;
                Some(self.http2.status_of(&h2::Error::from(reason), false))
            }
            Fault::GoAway => {
                self.http2.going_away.set(true);
                self.http2.ended.nudge();
                None
            }
            _ => None,
        }
    }
}

impl Drop for H2Call {
    fn drop(&mut self) {
        self.http2.call_wakers.borrow_mut().remove(&self.id);
        let calls = &self.http2.calls;
        calls.set(calls.get().saturating_sub(1));
        if calls.get() == 0 {
            // The subchannel's driver sees the connection idle: a
            // connection group closes idle extras.
            self.http2.ended.nudge();
        }
    }
}

fn reason(reset: Reset) -> Reason {
    match reset {
        Reset::Cancel => Reason::CANCEL,
        Reset::NoError => Reason::NO_ERROR,
        Reset::ProtocolError => Reason::PROTOCOL_ERROR,
    }
}

impl CallStream for H2Call {
    fn poll_capacity(
        &mut self,
        cx: &mut Context<'_>,
        len: usize,
    ) -> Poll<Result<(), StreamClosed>> {
        if self.closed_now(cx).is_some() {
            return Poll::Ready(Err(StreamClosed));
        }
        let Some(send) = &mut self.send else {
            return Poll::Ready(Err(StreamClosed)); // coverage: unreachable (the send half is gone only after a close, which closed_now catches first)
        };
        send.reserve_capacity(len);
        while send.capacity() == 0 {
            match ready!(send.poll_capacity(cx)) {
                Some(Ok(_)) => {} // coverage: unreachable (invariant: h2's poll_capacity is Ready(Some(Ok)) only with capacity above zero (h2 send.rs poll_capacity), which the capacity() check just before ruled out, in the same task (#185))
                Some(Err(_)) | None => return Poll::Ready(Err(StreamClosed)),
            }
        }
        Poll::Ready(Ok(()))
    }

    fn send_data(&mut self, chunk: Chunk) -> Result<(), StreamClosed> {
        let Some(send) = &mut self.send else {
            return Err(StreamClosed);
        };
        send.send_data(chunk, false).map_err(|_| StreamClosed)?;
        self.http2.note_sent();
        Ok(())
    }

    fn send_last_data(&mut self, chunk: Chunk) -> Result<(), StreamClosed> {
        let Some(send) = &mut self.send else {
            return Err(StreamClosed);
        };
        // END_STREAM on the DATA frame that carries the chunk's end.
        send.send_data(chunk, true).map_err(|_| StreamClosed)?;
        self.http2.note_sent();
        Ok(())
    }

    fn close_send(&mut self) {
        if let Some(send) = &mut self.send {
            let _ = send.send_data(Chunk::end(), true);
        }
    }

    fn reset(&mut self, reset: Reset) {
        if let Some(send) = &mut self.send {
            send.send_reset(reason(reset));
        }
    }

    fn poll_head(&mut self, cx: &mut Context<'_>, expired: bool) -> Poll<Result<Head, Status>> {
        if let Some(status) = self.closed_now(cx) {
            return Poll::Ready(Err(status));
        }
        let Response::Head(response) = &mut self.response else {
            return Poll::Ready(Err(Status::internal("the response head was taken")));
        };
        match ready!(Pin::new(response).poll(cx)) {
            Ok(response) => {
                #[cfg(compio_sim)]
                if let Some(status) = self.inject_fault() {
                    return Poll::Ready(Err(status));
                }
                let (head, body) = response.into_parts();
                self.http2.note_alt_svc(&head.headers);
                let end_stream = body.is_end_stream();
                self.response = Response::Body(body);
                Poll::Ready(Ok(Head {
                    status: head.status,
                    headers: head.headers,
                    end_stream,
                }))
            }
            Err(error) => {
                // Refused, or past the GOAWAY's last stream: the server
                // never processed it.
                self.refused = self.http2.closed.borrow().is_none()
                    && (error.reason() == Some(Reason::REFUSED_STREAM)
                        || (error.is_go_away()
                            && error.is_remote()
                            && error.reason() == Some(Reason::NO_ERROR)));
                Poll::Ready(Err(self.http2.status_of(&error, expired)))
            }
        }
    }

    fn poll_data(
        &mut self,
        cx: &mut Context<'_>,
        expired: bool,
    ) -> Poll<Option<Result<Bytes, Status>>> {
        if let Some(status) = self.closed_now(cx) {
            return Poll::Ready(Some(Err(status)));
        }
        let Response::Body(body) = &mut self.response else {
            return Poll::Ready(None);
        };
        let data = ready!(body.poll_data(cx));
        Poll::Ready(data.map(|data| data.map_err(|error| self.http2.status_of(&error, expired))))
    }

    fn poll_trailers(&mut self, cx: &mut Context<'_>) -> Poll<Option<HeaderMap>> {
        if self.closed_now(cx).is_some() {
            return Poll::Ready(None);
        }
        let Response::Body(body) = &mut self.response else {
            return Poll::Ready(None);
        };
        Poll::Ready(ready!(body.poll_trailers(cx)).ok().flatten())
    }

    fn release_capacity(&mut self, n: usize) {
        if let Response::Body(body) = &mut self.response {
            let _ = body.flow_control().release_capacity(n);
        }
    }

    fn refused(&self) -> bool {
        self.refused
    }

    fn closed(&self) -> Option<Status> {
        self.http2.closed.borrow().clone()
    }

    fn peer(&self) -> Peer {
        self.http2.peer.clone()
    }

    fn target(&self) -> Option<&Uri> {
        Some(&self.http2.target)
    }
}

/// In the connection's task, after each poll of the connection: takes the
/// ACK of the ping out (for keep-alive, the BDP estimator or both), grows
/// the windows when the estimate says so, and starts a BDP ping when data
/// came and no ping is out.
fn pings_step<T>(
    pings: &Pings,
    bdp: Option<&mut Bdp>,
    bytes_read: &Cell<u64>,
    connection_window: u32,
    connection: &mut h2::client::Connection<T, Chunk>,
    cx: &mut Context<'_>,
) where
    T: AsyncRead + AsyncWrite + Unpin,
{
    let now = rt::now();
    let mut bdp = bdp;
    if pings.poll_ack(cx) {
        if pings.bdp_out.replace(false)
            && let Some(window) = bdp.as_mut().and_then(|b| b.on_pong(now))
        {
            tracing::trace!(window, "growing the HTTP/2 windows");
            if window > connection_window {
                connection.set_target_window_size(window);
            }
        }
        if pings.keepalive_out.replace(false) {
            pings.keepalive_acked.set(true);
            #[cfg(compio_sim)]
            {
                use crate::rt::sim::timing::{PingKind, Side, ping};
                ping(Side::Client, PingKind::Acked);
            }
            if let Some(waker) = pings.keepalive_waker.take() {
                waker.wake();
            }
        }
    }
    // The streams' window goes out as SETTINGS, one change at a time.
    if let Some(bdp) = bdp.as_mut()
        && let Some(window) = bdp.unsettled()
        && connection.set_initial_window_size(window).is_ok()
    {
        bdp.settled();
    }
    if let Some(bdp) = bdp
        && bdp.on_read(bytes_read.get(), now, !pings.out())
    {
        if pings.send() {
            pings.bdp_out.set(true);
            // Register for its ACK.
            pings.poll_ack(cx);
        } else {
            bdp.cancel();
        }
    }
}
