//! The client's call-transport boundary.
//!
//! A call ([`ClientStream`](super::ClientStream)) works on a [`CallStream`],
//! and a subchannel's driver keeps [`ClientTransport`]s; HTTP/2 implements
//! them on h2, and HTTP/3 on h3.

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};
use std::time::Instant;

use bytes::Bytes;
use http::{HeaderMap, Request, StatusCode, Uri};

use super::balance::policies::OptionalLabels;
use crate::Status;
use crate::channelz::SocketCounters;
use crate::codec::Chunk;

/// Why the client ends a stream early.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Reset {
    /// The call was cancelled (or its deadline passed).
    Cancel,
    /// The response has ended; the request needn't go on.
    NoError,
    /// The response broke gRPC's rules.
    ProtocolError,
}

/// The head of a response.
pub(crate) struct Head {
    pub(crate) status: StatusCode,
    pub(crate) headers: HeaderMap,
    /// The head is the whole response (Trailers-Only).
    pub(crate) end_stream: bool,
}

/// The stream of one call, on the client. `expired` tells whether the
/// call's deadline has passed, for the status of a stream the server reset.
pub(crate) trait CallStream {
    /// Ready once the stream can take `len` more bytes; asks the transport
    /// for that room first. `Err` means the stream can't send, and the
    /// response tells why.
    fn poll_capacity(&mut self, cx: &mut Context<'_>, len: usize)
    -> Poll<Result<(), StreamClosed>>;

    /// Sends one piece of the request: framed messages. Called after
    /// `poll_capacity` is ready, or, to end the request, back to back; the
    /// transport holds what it can't send yet.
    fn send_data(&mut self, chunk: Chunk) -> Result<(), StreamClosed>;

    /// Sends the last piece of the request and ends it, the end riding on
    /// the piece's last frame where the transport can.
    fn send_last_data(&mut self, chunk: Chunk) -> Result<(), StreamClosed> {
        self.send_data(chunk)?;
        self.close_send();
        Ok(())
    }

    /// Ends the request.
    fn close_send(&mut self);

    /// Ends the stream early, both ways.
    fn reset(&mut self, reset: Reset);

    /// The head of the response.
    fn poll_head(&mut self, cx: &mut Context<'_>, expired: bool) -> Poll<Result<Head, Status>>;

    /// The next piece of the response body, `None` at its end.
    fn poll_data(
        &mut self,
        cx: &mut Context<'_>,
        expired: bool,
    ) -> Poll<Option<Result<Bytes, Status>>>;

    /// The trailers, after the body.
    fn poll_trailers(&mut self, cx: &mut Context<'_>) -> Poll<Option<HeaderMap>>;

    /// Gives `n` bytes of received data back to the server's send window.
    fn release_capacity(&mut self, n: usize);

    /// After `poll_head` failed: whether the server refused the stream
    /// without processing it (HTTP/2 REFUSED_STREAM, or a stream past the
    /// server's GOAWAY), so the call may be retried transparently (gRFC A6).
    // coverage: unreachable (every stream type in the crate overrides `refused`)
    fn refused(&self) -> bool {
        false
    }

    /// Why the stream can no longer send, when its connection was closed
    /// on purpose (`Channel::close`, a missed keep-alive): the status every
    /// call on it ends with.
    fn closed(&self) -> Option<Status> {
        None
    }

    /// The server the stream goes to, as far as its connection knows.
    fn peer(&self) -> Peer {
        Peer::default()
    }

    /// The endpoint the connection was dialed for: for tracing.
    fn target(&self) -> Option<&Uri> {
        None
    }

    /// The optional labels the pick named for this attempt (gRFC A66).
    fn labels(&self) -> Option<&OptionalLabels> {
        None
    }
}

/// A stream whose pick named optional labels: the stream, as is, and the
/// labels.
pub(crate) struct Labeled {
    pub(crate) stream: Box<dyn CallStream>,
    pub(crate) labels: OptionalLabels,
    /// The connection's channelz counters, which count this stream: started
    /// when it opened, then succeeded once the server ended it (its
    /// trailers, or a Trailers-Only head) or failed if it went without, as
    /// gRPC C++ counts each HTTP/2 stream (chttp2_transport.cc:1555 and
    /// :978-983), a transparent retry's too (#206).
    socket: Option<Rc<SocketCounters>>,
    /// The server ended the stream.
    ended: bool,
}

impl Labeled {
    /// `stream`, with `labels` if the pick named any, counted on `socket`
    /// if the channel reports to channelz.
    pub(crate) fn wrap(
        stream: Box<dyn CallStream>,
        labels: OptionalLabels,
        socket: Option<Rc<SocketCounters>>,
    ) -> Box<dyn CallStream> {
        if labels.is_empty() && socket.is_none() {
            return stream;
        }
        if let Some(socket) = &socket {
            socket.local_stream_started();
        }
        Box::new(Labeled {
            stream,
            labels,
            socket,
            ended: false,
        })
    }
}

impl Drop for Labeled {
    fn drop(&mut self) {
        if let Some(socket) = &self.socket {
            socket.stream_ended(self.ended);
        }
    }
}

impl CallStream for Labeled {
    fn poll_capacity(
        &mut self,
        cx: &mut Context<'_>,
        len: usize,
    ) -> Poll<Result<(), StreamClosed>> {
        self.stream.poll_capacity(cx, len)
    }

    fn send_data(&mut self, chunk: Chunk) -> Result<(), StreamClosed> {
        self.stream.send_data(chunk)
    }

    fn send_last_data(&mut self, chunk: Chunk) -> Result<(), StreamClosed> {
        self.stream.send_last_data(chunk)
    }

    fn close_send(&mut self) {
        self.stream.close_send();
    }

    fn reset(&mut self, reset: Reset) {
        self.stream.reset(reset);
    }

    fn poll_head(&mut self, cx: &mut Context<'_>, expired: bool) -> Poll<Result<Head, Status>> {
        let head = self.stream.poll_head(cx, expired);
        if let Poll::Ready(Ok(head)) = &head {
            self.ended |= head.end_stream;
        }
        head
    }

    fn poll_data(
        &mut self,
        cx: &mut Context<'_>,
        expired: bool,
    ) -> Poll<Option<Result<Bytes, Status>>> {
        self.stream.poll_data(cx, expired)
    }

    fn poll_trailers(&mut self, cx: &mut Context<'_>) -> Poll<Option<HeaderMap>> {
        let trailers = self.stream.poll_trailers(cx);
        self.ended |= trailers.is_ready();
        trailers
    }

    fn release_capacity(&mut self, n: usize) {
        self.stream.release_capacity(n);
    }

    fn refused(&self) -> bool {
        self.stream.refused()
    }

    fn closed(&self) -> Option<Status> {
        self.stream.closed()
    }

    fn peer(&self) -> Peer {
        self.stream.peer()
    }

    fn target(&self) -> Option<&Uri> {
        self.stream.target()
    }

    fn labels(&self) -> Option<&OptionalLabels> {
        (!self.labels.is_empty()).then_some(&self.labels)
    }
}

/// Who is at the other end of a client connection.
#[derive(Debug, Clone, Default)]
pub(crate) struct Peer {
    /// The server's address: TCP and QUIC connections have one, Unix
    /// sockets and in-process ones don't.
    pub(crate) addr: Option<SocketAddr>,
    /// The certificate chain the server presented, on TLS.
    #[cfg(feature = "tls")]
    pub(crate) certs: Option<crate::transport::tls::PeerCerts>,
}

/// The request stream can't send any more.
#[derive(Debug)]
pub(crate) struct StreamClosed;

/// Opening a call's stream.
pub(crate) type OpenFuture = Pin<Box<dyn Future<Output = Result<Box<dyn CallStream>, Status>>>>;

/// A connection to a server, on which calls are opened. Its subchannel's
/// driver watches it; calls open streams on it.
pub(crate) trait ClientTransport {
    /// The connection takes no new calls: it has ended, or the server is
    /// closing it (GOAWAY).
    fn is_ended(&self) -> bool;

    /// Ready once the connection has ended.
    fn poll_ended(&self, cx: &mut Context<'_>) -> Poll<()>;

    /// Opens a call's stream with request head `head`.
    fn open(self: Rc<Self>, head: Request<()>) -> OpenFuture;

    /// Calls open or being opened on it.
    fn load(&self) -> usize;

    /// The server, as far as the connection knows: for checking a call's
    /// authority against its certificate before the call opens.
    #[cfg_attr(not(feature = "tls"), allow(dead_code))]
    fn peer(&self) -> Peer {
        Peer::default()
    }

    /// The server's limit of concurrent streams, once it has sent one.
    fn stream_limit(&self) -> Option<u32> {
        None
    }

    /// When something was last read from the server, for keep-alive.
    fn last_read(&self) -> Option<Instant> {
        None
    }

    /// How many frames with request headers or data the connection has
    /// sent, for keep-alive's limit of PINGs without data.
    fn frames_sent(&self) -> u64 {
        0
    }

    /// Sends a keep-alive PING. `false` when the transport keeps itself
    /// alive (QUIC) or a PING is already out.
    fn send_ping(&self) -> bool {
        false
    }

    /// Ready once the last PING is answered.
    fn poll_pong(&self, _cx: &mut Context<'_>) -> Poll<()> {
        Poll::Pending
    }

    /// The server closed the connection for sending too many PINGs
    /// (GOAWAY with ENHANCE_YOUR_CALM).
    fn too_many_pings(&self) -> bool {
        false
    }

    /// The error code of the GOAWAY the server sent, if it sent one.
    fn goaway_code(&self) -> Option<u32> {
        None
    }

    /// The socket error the connection ended on, if it did (gRFC A94's
    /// `grpc.disconnect_error`).
    fn disconnect_error(&self) -> Option<super::owner::subchannel::Disconnect> {
        None
    }

    /// Closes the connection: calls on it fail with `Cancelled`.
    fn close(&self);

    /// Closes the connection, failing the calls on it with `status`.
    fn close_with(&self, _status: Status) {
        self.close();
    }
}

/// Set once a connection has ended; wakes whoever waits for that.
#[derive(Default)]
pub(crate) struct EndSignal {
    set: Cell<bool>,
    waiters: RefCell<Vec<Waker>>,
}

impl EndSignal {
    pub(crate) fn is_set(&self) -> bool {
        self.set.get()
    }

    pub(crate) fn set(&self) {
        self.set.set(true);
        for waker in self.waiters.take() {
            waker.wake();
        }
    }

    /// Wakes those waiting for the end without ending: for a change they
    /// should look at (the connection stopped taking calls).
    pub(crate) fn nudge(&self) {
        for waker in self.waiters.take() {
            waker.wake();
        }
    }

    pub(crate) fn poll_set(&self, cx: &mut Context<'_>) -> Poll<()> {
        if self.set.get() {
            return Poll::Ready(());
        }
        let mut waiters = self.waiters.borrow_mut();
        if !waiters.iter().any(|w| w.will_wake(cx.waker())) {
            waiters.push(cx.waker().clone());
        }
        Poll::Pending
    }
}

/// Sets its signal when dropped: held by a connection's task.
pub(crate) struct Ended(pub(crate) Rc<EndSignal>);

impl Drop for Ended {
    fn drop(&mut self) {
        self.0.set();
    }
}
