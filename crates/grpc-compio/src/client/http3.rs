//! The client's call-transport boundary implemented on h3 and compio-quic:
//! gRPC over HTTP/3, behind the `http3` feature.
//!
//! h3 sends only through futures, so a send in flight is kept in the call
//! and driven whenever either side of the call polls it. Credit goes back
//! to the server only as messages are taken: the call reads ahead from QUIC
//! only while it holds less than a window of unreleased bytes.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::future::{Future, poll_fn};
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Waker, ready};
use std::time::Duration;

use bytes::{Buf, Bytes};
use compio::quic::crypto::rustls::QuicClientConfig;
use compio::quic::h3::client::{RequestStream, SendRequest};
use compio::quic::h3::error::{Code as H3Code, StreamError};
use compio::quic::h3::{ConnectionState, OpenStreams, SendStream};
use compio::quic::{ClientConfig, TransportConfig, VarInt};
use http::uri::Scheme;
use http::{HeaderMap, Request, Response, Uri};

use super::endpoint::{Endpoint, Target};
use super::owner::happy_eyeballs::{Family, interleave_by};
use super::transport::{
    CallStream, ClientTransport, EndSignal, Ended, Head, OpenFuture, Peer, Reset, StreamClosed,
};
use crate::codec::Chunk;
use crate::request::Idempotent;
use crate::routing::SlotId;
use crate::transport::http3::accept_gate::GatedConnection;
use crate::transport::http3::cid;
use crate::{Code, Status, rt};

type SendHalf = RequestStream<SendStream<Chunk>, Chunk>;
type RecvHalf = RequestStream<compio::quic::RecvStream, Chunk>;
/// A send in flight; `false` once the request can't send any more.
type SendOp = Pin<Box<dyn Future<Output = (SendHalf, bool)>>>;
/// The wait for the response head; `None` if the call was stopped first.
type HeadOp = Pin<Box<dyn Future<Output = (RecvHalf, Option<Result<Response<()>, StreamError>>)>>>;

/// HTTP/3's code for closing a connection without an error.
const H3_NO_ERROR: u32 = 0x100;

/// How long a closed connection waits at each step of its close (for its
/// calls to reset their streams, for GOAWAY to go out, for the server to
/// close) before closing the QUIC connection anyway.
const CLOSE_GRACE: Duration = Duration::from_secs(1);

/// QUIC keep-alive when the endpoint sets none: half QUIC's default idle
/// timeout.
const DEFAULT_KEEP_ALIVE: Duration = Duration::from_secs(15);

/// The keep-alive when the endpoint sets none: every 15 s, or half the
/// idle timeout if that is shorter, so a quiet connection stays open.
fn default_keep_alive(idle_timeout: Option<Duration>) -> Duration {
    match idle_timeout {
        // Zero, as QUIC reads it, is no idle timeout.
        Some(idle) if !idle.is_zero() => DEFAULT_KEEP_ALIVE
            .min(idle / 2)
            .max(Duration::from_millis(1)),
        _ => DEFAULT_KEEP_ALIVE,
    }
}

fn unavailable(message: String) -> Status {
    Status::unavailable(format!("connection error: desc = \"transport: {message}\""))
}

/// How a connection's driver stopped driving it.
enum End {
    /// The connection failed, or the server closed it.
    Failed(compio::quic::h3::error::ConnectionError),
    /// The server sent GOAWAY and the last call ended.
    Drained,
    /// The client closed it.
    Closing,
}

/// The calls open on a connection, for draining and closing it.
#[derive(Default)]
struct Calls {
    count: Cell<usize>,
    /// The calls that haven't reset their stream or ended yet.
    live: Cell<usize>,
    /// The client closed the connection.
    closing: Cell<bool>,
    /// The connection's driver, woken when the last call ends.
    driver: RefCell<Option<Waker>>,
    /// The calls waiting on the connection, woken when it closes.
    waiting: RefCell<BTreeMap<u64, Waker>>,
    next: Cell<u64>,
}

impl Calls {
    fn wake_driver(&self) {
        if let Some(driver) = self.driver.borrow_mut().take() {
            driver.wake();
        }
    }
}

/// The outcome of a connection's 0-RTT early data, known once its
/// handshake completes.
#[derive(Default)]
struct Early {
    /// Set when the handshake has completed, or the connection failed.
    done: EndSignal,
    /// The server took the early data.
    accepted: Cell<bool>,
}

/// An HTTP/3 connection to the server, and the task that drives it.
pub(crate) struct Http3 {
    send_request: SendRequest<OpenStreams, Chunk>,
    connection: compio::quic::Connection,
    /// The connection's own UDP endpoint.
    _quic: compio::quic::Endpoint,
    ended: Rc<EndSignal>,
    calls: Rc<Calls>,
    driver: RefCell<Option<rt::JoinHandle<()>>>,
    /// In 0-RTT, while the handshake runs: whether the server takes the
    /// early data.
    early: Option<Rc<Early>>,
    /// The most response bytes a call reads ahead of its handler.
    window: usize,
    /// The `:scheme` calls send: `https` unless the endpoint sets one
    /// (`Endpoint::http2_scheme`).
    scheme: Scheme,
    /// A `grpc.client.stream` fault took the connection as told to go
    /// away, under compio-sim.
    #[cfg(compio_sim)]
    going_away: Cell<bool>,
}

impl Http3 {
    /// The status of a call h3 failed with `error`, as for HTTP/2.
    fn status_of(&self, error: &StreamError, expired: bool) -> Status {
        if let Some(closed) = self.closed() {
            return closed; // coverage: unreachable (the stream is gone)
        }
        match error {
            StreamError::RemoteTerminate { code, .. } => reset_status(*code, expired),
            StreamError::ConnectionError(_) => unavailable(error.to_string()),
            StreamError::HeaderTooBig { .. } => too_big(error),
            _ => Status::internal(error.to_string()),
        }
    }

    /// Why the connection can't carry calls any more, if the client closed
    /// it.
    fn closed(&self) -> Option<Status> {
        self.calls
            .closing
            .get()
            .then(|| Status::cancelled("grpc: the client connection is closing"))
    }
}

/// The status of a call whose stream the server reset with `code`.
fn reset_status(code: H3Code, expired: bool) -> Status {
    let code_of = match code {
        H3Code::H3_REQUEST_CANCELLED if expired => Code::DeadlineExceeded,
        H3Code::H3_REQUEST_CANCELLED => Code::Cancelled,
        H3Code::H3_REQUEST_REJECTED => Code::Unavailable,
        H3Code::H3_EXCESSIVE_LOAD => Code::ResourceExhausted,
        _ => Code::Internal,
    };
    Status::new(
        code_of,
        format!("stream terminated by RESET_STREAM with error code: {code:?}"),
    )
}

impl Drop for Http3 {
    fn drop(&mut self) {
        // A closed connection's driver closes it once the close is on the
        // wire.
        if !self.calls.closing.get() {
            self.connection.close(VarInt::from_u32(H3_NO_ERROR), b"");
        }
    }
}

impl ClientTransport for Http3 {
    fn peer(&self) -> Peer {
        peer_of(&self.connection)
    }

    fn is_ended(&self) -> bool {
        // A connection the server is closing (GOAWAY) takes no new calls.
        #[cfg(compio_sim)]
        if self.going_away.get() {
            return true;
        }
        self.ended.is_set() || self.calls.closing.get() || self.send_request.is_closing()
    }

    fn poll_ended(&self, cx: &mut Context<'_>) -> Poll<()> {
        self.ended.poll_set(cx)
    }

    fn load(&self) -> usize {
        self.calls.count.get()
    }

    // QUIC makes a call wait for a stream when the server's limit is
    // reached, so it reports no limit and one connection takes every call.
    fn open(self: Rc<Self>, head: Request<()>) -> OpenFuture {
        Box::pin(async move {
            if let Some(closed) = self.closed() {
                return Err(closed);
            }
            // During a 0-RTT handshake, only a call safe to repeat goes out
            // now; any other waits for the handshake to complete.
            let mut sent_early = false;
            if let Some(early) = &self.early {
                let safe = matches!(head.extensions().get(), Some(Idempotent(true)));
                if safe && !early.done.is_set() {
                    sent_early = true;
                } else {
                    poll_fn(|cx| early.done.poll_set(cx)).await;
                    if !early.accepted.get() {
                        // The connection has ended: the call goes to
                        // another, never having left.
                        return Err(unavailable(
                            "the server turned down the 0-RTT early data".to_owned(),
                        ));
                    }
                }
            }
            let head = with_scheme(head, self.scheme.clone());
            #[cfg(compio_sim)]
            let fault = crate::rt::sim::fault::hit(
                crate::rt::sim::fault::Site::ClientStream,
                Some(head.uri().path()),
            );
            let mut send_request = self.send_request.clone();
            let stream = send_request
                .send_request(head)
                .await
                .map_err(|e| self.status_of(&e, false))?;
            let (send, recv) = stream.split();
            let mut call = H3Call::new(self, send, recv);
            call.sent_early = sent_early;
            #[cfg(compio_sim)]
            {
                call.fault = fault;
            }
            Ok(Box::new(call) as Box<dyn CallStream>)
        })
    }

    fn close(&self) {
        if self.calls.closing.replace(true) {
            return;
        }
        let waiting = std::mem::take(&mut *self.calls.waiting.borrow_mut());
        for waker in waiting.into_values() {
            waker.wake();
        }
        self.ended.set();
        // The driver puts the close on the wire, even once the connection
        // is dropped.
        if let Some(driver) = self.driver.take() {
            driver.detach();
        } // coverage: unreachable (the stream is gone)
        self.calls.wake_driver();
    }
}

/// `head` with `scheme`: `https` unless the endpoint overrides it, as HTTP/3
/// runs only over TLS.
fn with_scheme(head: Request<()>, scheme: Scheme) -> Request<()> {
    let (mut parts, ()) = head.into_parts();
    let mut uri = std::mem::take(&mut parts.uri).into_parts();
    uri.scheme = Some(scheme);
    parts.uri = Uri::from_parts(uri).unwrap_or_default();
    Request::from_parts(parts, ())
}

/// Who is at the other end of `connection`.
fn peer_of(connection: &compio::quic::Connection) -> Peer {
    Peer {
        addr: Some(connection.remote_address()),
        certs: connection
            .peer_identity()
            .map(|chain| std::sync::Arc::new(*chain)),
    }
}

/// The status of a call whose header block h3 refused for its size: a
/// request bigger than the server takes, or a response bigger than the
/// channel does.
fn too_big(error: &StreamError) -> Status {
    match error {
        StreamError::HeaderTooBig {
            actual_size,
            max_size,
            ..
        } => Status::resource_exhausted(format!(
            "a header block of {actual_size} bytes exceeds the limit of {max_size} bytes"
        )),
        _ => Status::internal(error.to_string()), // coverage: unreachable (an h3 error kind real peers don't send)
    }
}

mod call;
mod handshake;

use self::call::*;
pub(crate) use self::handshake::*;

#[cfg(test)]
mod dial_tests;
#[cfg(test)]
mod tests;
