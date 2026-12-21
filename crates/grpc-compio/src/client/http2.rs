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

mod call;
mod handshake;

use self::call::*;
