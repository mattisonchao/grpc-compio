//! The client's call-transport boundary implemented on h3 and compio-quic:
//! gRPC over HTTP/3, behind the `http3` feature.
//!
//! h3 sends only through futures, so a send in flight is kept in the call
//! and driven whenever either side of the call polls it. Credit goes back
//! to the server only as messages are taken: the call reads ahead from QUIC
//! only while it holds less than a window of unreleased bytes.

use std::cell::{Cell, RefCell};
use std::future::{Future, poll_fn};
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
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
use super::transport::{
    CallStream, ClientTransport, EndSignal, Ended, Head, OpenFuture, Peer, Reset, StreamClosed,
};
use crate::codec::Chunk;
use crate::{Code, Status, rt};

type SendHalf = RequestStream<SendStream<Chunk>, Chunk>;
type RecvHalf = RequestStream<compio::quic::RecvStream, Chunk>;
type SendOp = Pin<Box<dyn Future<Output = (SendHalf, Result<(), StreamError>)>>>;
type HeadOp = Pin<Box<dyn Future<Output = (RecvHalf, Result<Response<()>, StreamError>)>>>;

/// HTTP/3's code for closing a connection without an error.
const H3_NO_ERROR: u32 = 0x100;

/// QUIC keep-alive when the endpoint sets none: half QUIC's default idle
/// timeout.
const DEFAULT_KEEP_ALIVE: Duration = Duration::from_secs(15);

fn unavailable(message: String) -> Status {
    Status::unavailable(format!("connection error: desc = \"transport: {message}\""))
}

/// Dials the endpoint over QUIC and starts HTTP/3 on the connection: on
/// `port` when given (the one the server advertised), else on the
/// endpoint's.
pub(crate) async fn connect(
    endpoint: &Endpoint,
    address: Option<SocketAddr>,
    port: Option<u16>,
) -> Result<Rc<dyn ClientTransport>, Status> {
    let uri = endpoint.uri();
    if !matches!(endpoint.target(), Target::Tcp) {
        return Err(unavailable(format!(
            "{uri}: HTTP/3 runs over UDP only, not Unix or in-process"
        )));
    }
    let tls = endpoint.tls().ok_or_else(|| {
        unavailable(format!(
            "{uri}: HTTP/3 needs a TLS config (Endpoint::tls_config)"
        ))
    })?;
    let server_name = tls.server_name().to_str().into_owned();
    let tls = tls.rustls_config(crate::transport::http3::ALPN);
    let crypto = QuicClientConfig::try_from(tls)
        .map_err(|e| unavailable(format!("HTTP/3 TLS configuration: {e}")))?;
    let mut transport = TransportConfig::default();
    transport
        .stream_receive_window(VarInt::from_u32(endpoint.stream_window()))
        .receive_window(VarInt::from_u32(endpoint.connection_window()));
    // QUIC closes a connection that is quiet for its idle timeout (30 s by
    // default), which would end quiet calls: ping often enough to keep it.
    let keep_alive = endpoint
        .keep_alive()
        .map_or(DEFAULT_KEEP_ALIVE, |keep_alive| keep_alive.interval);
    transport.keep_alive_interval(Some(keep_alive));
    let mut config = ClientConfig::new(Arc::new(crypto));
    config.transport_config(Arc::new(transport));

    let mut addrs = match address {
        Some(address) => vec![address],
        None => endpoint
            .resolve()
            .await
            .map_err(|e| unavailable(format!("resolve {uri}: {e}")))?,
    };
    if let Some(port) = port {
        addrs.iter_mut().for_each(|addr| addr.set_port(port));
    }
    let mut last = format!("dial {uri}: no addresses");
    for addr in addrs {
        match dial(addr, &server_name, config.clone()).await {
            Ok((quic, connection)) => {
                return handshake(quic, connection, endpoint.stream_window() as usize).await;
            }
            Err(error) => last = format!("dial {uri}: {error}"),
        }
    }
    Err(unavailable(last))
}

async fn dial(
    addr: SocketAddr,
    server_name: &str,
    config: ClientConfig,
) -> Result<(compio::quic::Endpoint, compio::quic::Connection), String> {
    let local: SocketAddr = match addr {
        SocketAddr::V4(_) => (Ipv4Addr::UNSPECIFIED, 0).into(),
        SocketAddr::V6(_) => (Ipv6Addr::UNSPECIFIED, 0).into(),
    };
    let quic = compio::quic::Endpoint::client(local)
        .await
        .map_err(|e| e.to_string())?;
    let connection = quic
        .connect(addr, server_name, Some(config))
        .map_err(|e| e.to_string())?
        .await
        .map_err(|e| e.to_string())?;
    Ok((quic, connection))
}

async fn handshake(
    quic: compio::quic::Endpoint,
    connection: compio::quic::Connection,
    window: usize,
) -> Result<Rc<dyn ClientTransport>, Status> {
    let (mut driver, send_request) = compio::quic::h3::client::builder()
        .build::<_, _, Chunk>(connection.clone())
        .await
        .map_err(|e| unavailable(format!("http3 handshake: {e}")))?;
    let ended = Rc::new(EndSignal::default());
    let calls = Rc::new(Calls::default());
    let guard = Ended(ended.clone());
    let draining = send_request.clone();
    let open_calls = calls.clone();
    let quic_connection = connection.clone();
    let driver = rt::spawn(async move {
        let _ended = guard;
        let closed = poll_fn(|cx| {
            if let Poll::Ready(error) = driver.poll_close(cx) {
                return Poll::Ready(Some(error));
            }
            // After the server's GOAWAY, the connection ends with its last
            // call, as gRPC clients drain.
            if draining.is_closing() {
                *open_calls.driver.borrow_mut() = Some(cx.waker().clone());
                if open_calls.count.get() == 0 {
                    return Poll::Ready(None);
                }
            }
            Poll::Pending
        })
        .await;
        match closed {
            Some(error) if !error.is_h3_no_error() => {
                tracing::debug!(%error, "HTTP/3 client connection failed");
            }
            Some(_) => {}
            None => quic_connection.close(VarInt::from_u32(H3_NO_ERROR), b""),
        }
    });
    Ok(Rc::new(Http3 {
        send_request,
        connection,
        _quic: quic,
        ended,
        calls,
        closing: Cell::new(false),
        driver: RefCell::new(Some(driver)),
        window,
    }))
}

/// The calls open on a connection, for draining it.
#[derive(Default)]
struct Calls {
    count: Cell<usize>,
    /// The connection's driver, woken when the last call ends.
    driver: RefCell<Option<Waker>>,
}

/// An HTTP/3 connection to the server, and the task that drives it.
pub(crate) struct Http3 {
    send_request: SendRequest<OpenStreams, Chunk>,
    connection: compio::quic::Connection,
    /// The connection's own UDP endpoint.
    _quic: compio::quic::Endpoint,
    ended: Rc<EndSignal>,
    calls: Rc<Calls>,
    closing: Cell<bool>,
    driver: RefCell<Option<rt::JoinHandle<()>>>,
    /// The most response bytes a call reads ahead of its handler.
    window: usize,
}

impl Http3 {
    /// The status of a call h3 failed with `error`, as for HTTP/2.
    fn status_of(&self, error: &StreamError, expired: bool) -> Status {
        if self.closing.get() {
            return Status::cancelled("grpc: the client connection is closing");
        }
        match error {
            StreamError::RemoteTerminate { code, .. } => {
                let code_of = match *code {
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
            StreamError::ConnectionError(_) => unavailable(error.to_string()),
            _ => Status::internal(error.to_string()),
        }
    }
}

impl Drop for Http3 {
    fn drop(&mut self) {
        self.connection.close(VarInt::from_u32(H3_NO_ERROR), b"");
    }
}

impl ClientTransport for Http3 {
    fn is_ended(&self) -> bool {
        // A connection the server is closing (GOAWAY) takes no new calls.
        self.ended.is_set() || self.send_request.is_closing()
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
            let head = with_https(head);
            let mut send_request = self.send_request.clone();
            let stream = send_request
                .send_request(head)
                .await
                .map_err(|e| self.status_of(&e, false))?;
            let (send, recv) = stream.split();
            let call = H3Call::new(self, send, recv);
            Ok(Box::new(call) as Box<dyn CallStream>)
        })
    }

    fn close(&self) {
        self.closing.set(true);
        drop(self.driver.take());
        self.connection
            .close(VarInt::from_u32(H3_NO_ERROR), b"grpc: closing");
    }
}

/// `head` with the `https` scheme: HTTP/3 runs only over TLS.
fn with_https(head: Request<()>) -> Request<()> {
    let (mut parts, ()) = head.into_parts();
    let mut uri = std::mem::take(&mut parts.uri).into_parts();
    uri.scheme = Some(Scheme::HTTPS);
    parts.uri = Uri::from_parts(uri).unwrap_or_default();
    Request::from_parts(parts, ())
}

enum Sending {
    Idle(Box<SendHalf>),
    Busy(SendOp),
    /// The request was reset, or a send failed.
    Done,
}

enum Receiving {
    Head(HeadOp),
    Body(Box<RecvHalf>),
    Gone,
}

/// One call's HTTP/3 request stream, on the client.
struct H3Call {
    http3: Rc<Http3>,
    sending: Sending,
    /// The request has been finished (or is being, after the send in
    /// flight).
    send_finished: bool,
    /// The task waiting for the send in flight.
    send_waiter: Option<Waker>,
    receiving: Receiving,
    /// Response bytes handed to the call and not released yet.
    held: usize,
    /// The task waiting for room under the window.
    reader: Option<Waker>,
}

impl H3Call {
    fn new(http3: Rc<Http3>, send: SendHalf, recv: RecvHalf) -> Self {
        let mut recv = recv;
        let head: HeadOp = Box::pin(async move {
            let response = recv.recv_response().await;
            (recv, response)
        });
        http3.calls.count.set(http3.calls.count.get() + 1);
        H3Call {
            http3,
            sending: Sending::Idle(Box::new(send)),
            send_finished: false,
            send_waiter: None,
            receiving: Receiving::Head(head),
            held: 0,
            reader: None,
        }
    }

    /// Drives the send in flight. Ready once there is none: `Err` if the
    /// request can't send any more.
    fn drive(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), StreamClosed>> {
        let Sending::Busy(op) = &mut self.sending else {
            return Poll::Ready(match self.sending {
                Sending::Done => Err(StreamClosed),
                _ => Ok(()),
            });
        };
        let (send, result) = ready!(op.as_mut().poll(cx));
        if let Some(waiter) = self.send_waiter.take() {
            waiter.wake();
        }
        if result.is_ok() {
            self.sending = Sending::Idle(Box::new(send));
            Poll::Ready(Ok(()))
        } else {
            self.sending = Sending::Done;
            Poll::Ready(Err(StreamClosed))
        }
    }

    /// Runs `op` after the send in flight, if any.
    fn then<F, Fut>(&mut self, op: F)
    where
        F: FnOnce(SendHalf) -> Fut + 'static,
        Fut: Future<Output = (SendHalf, Result<(), StreamError>)> + 'static,
    {
        self.sending = match std::mem::replace(&mut self.sending, Sending::Done) {
            Sending::Idle(send) => Sending::Busy(Box::pin(op(*send))),
            Sending::Busy(earlier) => Sending::Busy(Box::pin(async move {
                match earlier.await {
                    (send, Ok(())) => op(send).await,
                    failed => failed,
                }
            })),
            Sending::Done => Sending::Done,
        };
    }
}

impl Drop for H3Call {
    fn drop(&mut self) {
        let calls = &self.http3.calls;
        calls.count.set(calls.count.get().saturating_sub(1));
        if calls.count.get() == 0
            && let Some(driver) = calls.driver.borrow_mut().take()
        {
            driver.wake();
        }
    }
}

fn code(reset: Reset) -> H3Code {
    match reset {
        Reset::Cancel => H3Code::H3_REQUEST_CANCELLED,
        Reset::NoError => H3Code::H3_NO_ERROR,
        Reset::ProtocolError => H3Code::H3_GENERAL_PROTOCOL_ERROR,
    }
}

impl CallStream for H3Call {
    fn closed(&self) -> Option<Status> {
        self.http3
            .closing
            .get()
            .then(|| Status::cancelled("grpc: the client connection is closing"))
    }

    fn peer(&self) -> Peer {
        let connection = &self.http3.connection;
        Peer {
            addr: Some(connection.remote_address()),
            certs: connection
                .peer_identity()
                .map(|chain| std::sync::Arc::new(*chain)),
        }
    }

    /// The send in flight is the back-pressure: QUIC takes it once the
    /// server's window has room, and the next piece waits for it.
    fn poll_capacity(
        &mut self,
        cx: &mut Context<'_>,
        _len: usize,
    ) -> Poll<Result<(), StreamClosed>> {
        let sent = self.drive(cx);
        if sent.is_pending() {
            self.send_waiter = Some(cx.waker().clone());
        }
        sent
    }

    /// Queues `chunk` after the send in flight; it starts on the next poll
    /// of either side of the call.
    fn send_data(&mut self, chunk: Chunk) -> Result<(), StreamClosed> {
        if matches!(self.sending, Sending::Done) {
            return Err(StreamClosed);
        }
        self.then(|mut send| async move {
            let result = send.send_data(chunk).await;
            (send, result)
        });
        Ok(())
    }

    fn close_send(&mut self) {
        if std::mem::replace(&mut self.send_finished, true) {
            return;
        }
        self.then(|mut send| async move {
            let result = send.finish().await;
            (send, result)
        });
    }

    fn reset(&mut self, reset: Reset) {
        let code = code(reset);
        if let Receiving::Body(recv) = &mut self.receiving {
            recv.stop_sending(code);
        }
        self.receiving = Receiving::Gone;
        if reset == Reset::NoError && self.send_finished {
            return;
        }
        match std::mem::replace(&mut self.sending, Sending::Done) {
            Sending::Idle(mut send) => send.stop_stream(code),
            Sending::Busy(op) => rt::spawn(async move {
                let (mut send, _) = op.await;
                send.stop_stream(code);
            })
            .detach(),
            Sending::Done => {}
        }
    }

    fn poll_head(&mut self, cx: &mut Context<'_>, expired: bool) -> Poll<Result<Head, Status>> {
        let _ = self.drive(cx);
        let Receiving::Head(op) = &mut self.receiving else {
            return Poll::Ready(Err(Status::cancelled("the call has ended")));
        };
        let (recv, response) = ready!(op.as_mut().poll(cx));
        match response {
            Ok(response) => {
                self.receiving = Receiving::Body(Box::new(recv));
                let (head, ()) = response.into_parts();
                // A response head with a status is the whole response
                // (Trailers-Only); one with messages never has one.
                let end_stream = head.headers.contains_key("grpc-status");
                Poll::Ready(Ok(Head {
                    status: head.status,
                    headers: head.headers,
                    end_stream,
                }))
            }
            Err(error) => {
                self.receiving = Receiving::Gone;
                Poll::Ready(Err(self.http3.status_of(&error, expired)))
            }
        }
    }

    fn poll_data(
        &mut self,
        cx: &mut Context<'_>,
        expired: bool,
    ) -> Poll<Option<Result<Bytes, Status>>> {
        let _ = self.drive(cx);
        let Receiving::Body(recv) = &mut self.receiving else {
            return Poll::Ready(None);
        };
        if self.held >= self.http3.window {
            self.reader = Some(cx.waker().clone());
            return Poll::Pending;
        }
        match ready!(recv.poll_recv_data(cx)) {
            Ok(Some(mut data)) => {
                let data = data.copy_to_bytes(data.remaining());
                self.held += data.len();
                Poll::Ready(Some(Ok(data)))
            }
            Ok(None) => Poll::Ready(None),
            Err(error) => Poll::Ready(Some(Err(self.http3.status_of(&error, expired)))),
        }
    }

    fn poll_trailers(&mut self, cx: &mut Context<'_>) -> Poll<Option<HeaderMap>> {
        let _ = self.drive(cx);
        let Receiving::Body(recv) = &mut self.receiving else {
            return Poll::Ready(None);
        };
        Poll::Ready(ready!(recv.poll_recv_trailers(cx)).ok().flatten())
    }

    fn release_capacity(&mut self, n: usize) {
        let blocked = self.held >= self.http3.window;
        self.held = self.held.saturating_sub(n);
        if blocked
            && self.held < self.http3.window
            && let Some(reader) = self.reader.take()
        {
            reader.wake();
        }
    }
}
