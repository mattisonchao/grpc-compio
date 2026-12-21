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
use crate::routing::CoreId;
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

/// Dials the endpoint over QUIC and starts HTTP/3 on the connection: at
/// `addresses` (else the endpoint's, resolved), racing them as over TCP; on
/// `port` when given (the one the server advertised), else on the
/// endpoint's. With `steer`, the connection is steered to that server core:
/// its first Initial names the core in its destination connection ID
/// (`transport::http3::cid`), which a per-core server's reuseport program
/// routes to the core. Cores past the layout's 65,536 aren't steered.
pub(crate) async fn connect(
    endpoint: &Endpoint,
    addresses: &[SocketAddr],
    port: Option<u16>,
    steer: Option<CoreId>,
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
    let mut tls = tls.rustls_config(crate::transport::http3::ALPN);
    tls.enable_early_data = endpoint.early_data();
    let crypto = QuicClientConfig::try_from(tls)
        .map_err(|e| unavailable(format!("HTTP/3 TLS configuration: {e}")))?;
    let mut transport = TransportConfig::default();
    transport
        .stream_receive_window(VarInt::from_u32(endpoint.stream_window()))
        .receive_window(VarInt::from_u32(endpoint.connection_window()));
    let quic = endpoint.http3_quic();
    quic.apply(&mut transport);
    // QUIC closes a connection that is quiet for its idle timeout, which
    // would end quiet calls: ping often enough to keep it.
    let keep_alive = endpoint.keep_alive().map_or_else(
        || default_keep_alive(quic.idle_timeout),
        |keep_alive| keep_alive.interval,
    );
    // quinn arms its own timer for it: keep it within what timers take.
    transport.keep_alive_interval(Some(keep_alive.min(crate::util::LONGEST_TIMER)));
    let mut config = ClientConfig::new(Arc::new(crypto));
    config.transport_config(Arc::new(transport));
    steer_initial(&mut config, steer);

    let mut addrs = match addresses {
        [] => endpoint
            .resolve()
            .await
            .map_err(|e| unavailable(format!("resolve {uri}: {e}")))?,
        listed => listed.to_vec(),
    };
    if let Some(port) = port {
        addrs.iter_mut().for_each(|addr| addr.set_port(port));
    }
    // The addresses race with Happy Eyeballs, as over TCP: an address that
    // doesn't answer (nothing listens on UDP there, and nothing says so)
    // doesn't hold up the next. 0-RTT only with one address: an attempt in
    // early data is ready at once, so it would win the race whether the
    // address answers or not.
    let addrs = interleave_by(addrs, Family::of);
    let early_data = addrs.len() == 1 && endpoint.dial_early();
    let scheme = endpoint.scheme_value().cloned().unwrap_or(Scheme::HTTPS);
    let window = endpoint.stream_window() as usize;
    let header_limit = endpoint.header_limits().hard();
    let attempt = |addr: SocketAddr| {
        let (server_name, config, scheme) = (&server_name, config.clone(), scheme.clone());
        async move {
            let bind = endpoint.tcp_options().bind_address(addr);
            let (quic, connection, early) = dial(addr, bind, server_name, config, early_data)
                .await
                .map_err(|error| unavailable(format!("dial {uri} at {addr}: {error}")))?;
            let early = early.then(|| endpoint.early_turned_down());
            handshake(quic, connection, early, window, header_limit, scheme).await
        }
    };
    super::dial::race(&addrs, endpoint.happy_eyeballs_delay_value(), attempt)
        .await
        .map_err(|failed| {
            failed.unwrap_or_else(|| unavailable(format!("dial {uri}: no addresses")))
        })
}

async fn dial(
    addr: SocketAddr,
    bind: Option<SocketAddr>,
    server_name: &str,
    config: ClientConfig,
    early_data: bool,
) -> Result<(compio::quic::Endpoint, compio::quic::Connection, bool), String> {
    // `grpc.client.connect`, as for TCP.
    #[cfg(compio_sim)]
    crate::rt::sim::fault::io_step(crate::rt::sim::fault::Site::ClientConnect)
        .await
        .map_err(|e| e.to_string())?;
    let local: SocketAddr = bind.unwrap_or_else(|| match addr {
        SocketAddr::V4(_) => (Ipv4Addr::UNSPECIFIED, 0).into(),
        SocketAddr::V6(_) => (Ipv6Addr::UNSPECIFIED, 0).into(),
    });
    let quic = compio::quic::Endpoint::client(local)
        .await
        .map_err(|e| e.to_string())?;
    let connecting = quic
        .connect(addr, server_name, Some(config))
        .map_err(|e| e.to_string())?;
    // With a resumable session and early data on, the connection takes
    // calls at once, in 0-RTT; else after the handshake.
    let connecting = if early_data {
        match connecting.into_0rtt() {
            Ok(connection) => return Ok((quic, connection, true)),
            Err(connecting) => connecting,
        }
    } else {
        connecting
    };
    let connection = connecting.await.map_err(|e| e.to_string())?;
    Ok((quic, connection, false))
}

async fn handshake(
    quic: compio::quic::Endpoint,
    connection: compio::quic::Connection,
    // In 0-RTT: where to tell the endpoint if the server turns the early
    // data down.
    early: Option<Arc<AtomicBool>>,
    window: usize,
    header_limit: u32,
    scheme: Scheme,
) -> Result<Rc<dyn ClientTransport>, Status> {
    let (mut driver, send_request) = compio::quic::h3::client::builder()
        .max_field_section_size(u64::from(header_limit))
        .build::<_, _, Chunk>(connection.clone())
        .await
        .map_err(|e| unavailable(format!("http3 handshake: {e}")))?; // coverage: unreachable (race: the connection dies between QUIC and the h3 handshake)
    let ended = Rc::new(EndSignal::default());
    // In 0-RTT, the handshake goes on: its end tells whether the server
    // took the early data. If not, everything sent in it is lost, h3's own
    // streams included, so the connection ends and calls go to a new one.
    let early = early.map(|turned_down| {
        let early = Rc::new(Early::default());
        let (outcome, ended, connection) = (early.clone(), ended.clone(), connection.clone());
        rt::spawn(async move {
            // A connection that failed first took nothing either; it has
            // ended on its own.
            let outcome_of = connection.accepted_0rtt().await;
            let accepted = outcome_of.as_ref().is_ok_and(|accepted| *accepted);
            outcome.accepted.set(accepted);
            if outcome_of.is_ok() && !accepted {
                tracing::debug!("the server turned down HTTP/3 0-RTT early data");
                // The next dial doesn't try a session this server may not
                // resume either.
                turned_down.store(true, Ordering::Relaxed);
                ended.set();
            }
            outcome.done.set();
        })
        .detach();
        early
    });
    let calls = Rc::new(Calls::default());
    let guard = Ended(ended.clone());
    let draining = send_request.clone();
    let open_calls = calls.clone();
    let quic_connection = connection.clone();
    // The close on the wire outlives the `Http3`, and needs its endpoint.
    let endpoint = quic.clone();
    let driver = rt::spawn(async move {
        let _ended = guard;
        let _endpoint = endpoint;
        let ended = poll_fn(|cx| {
            if let Poll::Ready(error) = driver.poll_close(cx) {
                return Poll::Ready(End::Failed(error));
            }
            *open_calls.driver.borrow_mut() = Some(cx.waker().clone());
            if open_calls.closing.get() {
                return Poll::Ready(End::Closing);
            }
            // After the server's GOAWAY, the connection ends with its last
            // call, as gRPC clients drain.
            if draining.is_closing() && open_calls.count.get() == 0 {
                return Poll::Ready(End::Drained);
            }
            Poll::Pending
        })
        .await;
        match ended {
            End::Failed(error) => {
                if !error.is_h3_no_error() {
                    tracing::debug!(%error, "HTTP/3 client connection failed");
                } // coverage: unreachable (untested: a connection that fails with H3_NO_ERROR (#185))
                return;
            }
            End::Drained => {}
            End::Closing => {
                // On the wire, as for HTTP/2: each call resets its stream
                // as it wakes (RESET_STREAM and STOP_SENDING with
                // H3_REQUEST_CANCELLED), then GOAWAY, then the close.
                let reset = poll_fn(|cx| {
                    if driver.poll_close(cx).is_ready() || open_calls.live.get() == 0 {
                        return Poll::Ready(());
                    }
                    *open_calls.driver.borrow_mut() = Some(cx.waker().clone());
                    Poll::Pending
                });
                let _ = rt::timeout(CLOSE_GRACE, reset).await;
                if rt::timeout(CLOSE_GRACE, driver.shutdown(0)).await.is_ok() {
                    // A QUIC close discards what isn't sent yet: give the
                    // resets and GOAWAY the grace to go out, and the server
                    // the chance to close first.
                    let _ = rt::timeout(CLOSE_GRACE, driver.wait_idle()).await;
                } // coverage: unreachable (the call already ended)
            }
        }
        quic_connection.close(VarInt::from_u32(H3_NO_ERROR), b"");
    });
    Ok(Rc::new(Http3 {
        send_request,
        connection,
        _quic: quic,
        ended,
        calls,
        driver: RefCell::new(Some(driver)),
        early,
        window,
        scheme,
        #[cfg(compio_sim)]
        going_away: Cell::new(false),
    }))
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
    /// A call sent in early data failed: its status, until the handshake
    /// tells whether the server turned the early data down.
    EarlyFailed(Status),
}

/// Tells an operation in flight on one side of a call's stream (a send, or
/// the wait for the response head) to stop that side with a code: the
/// operation owns the stream half, so only it can.
#[derive(Default)]
struct Stop {
    code: Cell<Option<H3Code>>,
    wakers: RefCell<Vec<Waker>>,
}

impl Stop {
    fn set(&self, code: H3Code) {
        if self.code.get().is_none() {
            self.code.set(Some(code));
            for waker in self.wakers.take() {
                waker.wake();
            }
        } // coverage: unreachable (the call already ended)
    }

    fn poll(&self, cx: &mut Context<'_>) -> Poll<H3Code> {
        if let Some(code) = self.code.get() {
            return Poll::Ready(code);
        }
        let mut wakers = self.wakers.borrow_mut();
        if !wakers.iter().any(|waker| waker.will_wake(cx.waker())) {
            wakers.push(cx.waker().clone());
        }
        Poll::Pending
    }
}

/// `op`'s output, or the code `stop` was set with if that comes first.
async fn unless_stopped<T>(stop: &Stop, op: impl Future<Output = T>) -> Result<T, H3Code> {
    let mut op = pin!(op);
    poll_fn(|cx| {
        if let Poll::Ready(code) = stop.poll(cx) {
            return Poll::Ready(Err(code));
        }
        op.as_mut().poll(cx).map(Ok)
    })
    .await
}

/// One call's HTTP/3 request stream, on the client.
struct H3Call {
    http3: Rc<Http3>,
    /// The call's slot among the connection's waiting calls.
    id: u64,
    /// The call still counts among the connection's live calls.
    live: bool,
    /// Stops the send in flight.
    stop_send: Rc<Stop>,
    /// Stops the wait for the response head.
    stop_head: Rc<Stop>,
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
    /// The call went out in 0-RTT early data.
    sent_early: bool,
    /// The server turned the early data down, so never saw the call: it
    /// may be retried (as a refused stream).
    refused: bool,
    /// The task reading the response, which also drives the sends: a send
    /// queued from another task (the request body's) wakes it.
    receiver: Option<Waker>,
    /// What `grpc.client.stream` injects when the response head arrives,
    /// under compio-sim.
    #[cfg(compio_sim)]
    fault: Option<crate::rt::sim::fault::Fault>,
}

impl H3Call {
    fn new(http3: Rc<Http3>, send: SendHalf, recv: RecvHalf) -> Self {
        let mut recv = recv;
        let stop_head = Rc::new(Stop::default());
        let stop = stop_head.clone();
        let head: HeadOp = Box::pin(async move {
            match unless_stopped(&stop, recv.recv_response()).await {
                Ok(response) => (recv, Some(response)),
                Err(code) => {
                    recv.stop_sending(code);
                    (recv, None)
                }
            }
        });
        let calls = &http3.calls;
        calls.count.set(calls.count.get() + 1);
        calls.live.set(calls.live.get() + 1);
        let id = calls.next.get();
        calls.next.set(id + 1);
        H3Call {
            http3,
            id,
            live: true,
            stop_send: Rc::new(Stop::default()),
            stop_head,
            sending: Sending::Idle(Box::new(send)),
            send_finished: false,
            send_waiter: None,
            receiving: Receiving::Head(head),
            held: 0,
            reader: None,
            receiver: None,
            #[cfg(compio_sim)]
            fault: None,
            sent_early: false,
            refused: false,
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
        let (send, sent) = ready!(op.as_mut().poll(cx));
        if let Some(waiter) = self.send_waiter.take() {
            waiter.wake();
        }
        if sent {
            self.sending = Sending::Idle(Box::new(send));
            Poll::Ready(Ok(()))
        } else {
            self.sending = Sending::Done;
            Poll::Ready(Err(StreamClosed))
        }
    }

    /// Drives the send in flight from the task reading the response, and
    /// remembers that task for sends queued later.
    fn drive_as_receiver(&mut self, cx: &mut Context<'_>) {
        let _ = self.drive(cx);
        match &self.receiver {
            Some(waker) if waker.will_wake(cx.waker()) => {}
            _ => self.receiver = Some(cx.waker().clone()),
        }
    }

    /// Runs `op` after the send in flight, if any.
    fn then<F, Fut>(&mut self, op: F)
    where
        F: FnOnce(SendHalf) -> Fut + 'static,
        Fut: Future<Output = (SendHalf, bool)> + 'static,
    {
        self.sending = match std::mem::replace(&mut self.sending, Sending::Done) {
            Sending::Idle(send) => Sending::Busy(Box::pin(op(*send))),
            Sending::Busy(earlier) => Sending::Busy(Box::pin(async move {
                match earlier.await {
                    (send, true) => op(send).await,
                    failed => failed,
                }
            })),
            Sending::Done => Sending::Done,
        };
        if let Some(receiver) = self.receiver.take() {
            receiver.wake();
        }
    }

    /// No longer counts among the connection's live calls.
    fn done(&mut self) {
        if std::mem::replace(&mut self.live, false) {
            let calls = &self.http3.calls;
            calls.live.set(calls.live.get() - 1);
            if calls.live.get() == 0 {
                calls.wake_driver();
            }
        }
    }

    /// If the client closed the connection: resets the stream, and the
    /// status the call ends with. Otherwise the call is woken when it does.
    fn closed_now(&mut self, cx: &mut Context<'_>) -> Option<Status> {
        let Some(closed) = self.http3.closed() else {
            let mut waiting = self.http3.calls.waiting.borrow_mut();
            match waiting.get_mut(&self.id) {
                Some(waker) if waker.will_wake(cx.waker()) => {}
                Some(waker) => waker.clone_from(cx.waker()),
                None => {
                    waiting.insert(self.id, cx.waker().clone());
                }
            }
            return None;
        };
        self.reset(Reset::Cancel);
        Some(closed)
    }
}

impl Drop for H3Call {
    fn drop(&mut self) {
        self.done();
        let calls = &self.http3.calls;
        calls.waiting.borrow_mut().remove(&self.id);
        calls.count.set(calls.count.get().saturating_sub(1));
        if calls.count.get() == 0 {
            calls.wake_driver();
        }
    }
}

/// Whether a send on `send` that `unless_stopped` ran went through; if the
/// call was stopped first, the request is reset with the stop's code.
fn sent(send: &mut SendHalf, result: Result<Result<(), StreamError>, H3Code>) -> bool {
    match result {
        Ok(result) => result.is_ok(),
        Err(code) => {
            send.stop_stream(code);
            false
        }
    }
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

#[cfg(compio_sim)]
impl H3Call {
    /// `grpc.client.stream`, as the response head arrives: as on HTTP/2,
    /// with the HTTP/2 code taken to its HTTP/3 counterpart.
    fn inject_fault(&mut self, expired: bool) -> Option<Status> {
        use crate::rt::sim::fault::Fault;
        match self.fault.take()? {
            Fault::Reset(code) => {
                let code = match h2::Reason::from(code) {
                    h2::Reason::CANCEL => H3Code::H3_REQUEST_CANCELLED,
                    h2::Reason::REFUSED_STREAM => H3Code::H3_REQUEST_REJECTED,
                    h2::Reason::ENHANCE_YOUR_CALM => H3Code::H3_EXCESSIVE_LOAD,
                    _ => H3Code::H3_INTERNAL_ERROR,
                };
                self.reset(Reset::Cancel);
                Some(reset_status(code, expired))
            }
            Fault::GoAway => {
                self.http3.going_away.set(true);
                self.http3.ended.nudge();
                None
            }
            _ => None,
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
        self.http3.closed()
    }

    fn refused(&self) -> bool {
        self.refused
    }

    fn peer(&self) -> Peer {
        peer_of(&self.http3.connection)
    }

    /// The send in flight is the back-pressure: QUIC takes it once the
    /// server's window has room, and the next piece waits for it.
    fn poll_capacity(
        &mut self,
        cx: &mut Context<'_>,
        _len: usize,
    ) -> Poll<Result<(), StreamClosed>> {
        if self.closed_now(cx).is_some() {
            return Poll::Ready(Err(StreamClosed));
        }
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
        let stop = self.stop_send.clone();
        self.then(|mut send| async move {
            let result = unless_stopped(&stop, send.send_data(chunk)).await;
            let sent = sent(&mut send, result);
            (send, sent)
        });
        Ok(())
    }

    fn close_send(&mut self) {
        if std::mem::replace(&mut self.send_finished, true) {
            return;
        }
        let stop = self.stop_send.clone();
        self.then(|mut send| async move {
            let result = unless_stopped(&stop, send.finish()).await;
            let sent = sent(&mut send, result);
            (send, sent)
        });
    }

    /// Stops each side of the stream with `reset`'s code. An operation in
    /// flight on a side owns its half, so it is stopped and left to finish
    /// (at once) on a task of its own.
    fn reset(&mut self, reset: Reset) {
        let code = code(reset);
        self.done();
        match std::mem::replace(&mut self.receiving, Receiving::Gone) {
            Receiving::Body(mut recv) => recv.stop_sending(code),
            Receiving::Head(op) => {
                self.stop_head.set(code);
                rt::spawn(op).detach();
            }
            Receiving::Gone | Receiving::EarlyFailed(_) => {}
        }
        if reset == Reset::NoError && self.send_finished {
            return;
        }
        match std::mem::replace(&mut self.sending, Sending::Done) {
            Sending::Idle(mut send) => send.stop_stream(code),
            Sending::Busy(op) => {
                self.stop_send.set(code);
                rt::spawn(op).detach();
            }
            Sending::Done => {}
        }
    }

    fn poll_head(&mut self, cx: &mut Context<'_>, expired: bool) -> Poll<Result<Head, Status>> {
        if let Some(closed) = self.closed_now(cx) {
            return Poll::Ready(Err(closed));
        }
        self.drive_as_receiver(cx);
        if let Receiving::EarlyFailed(status) = &self.receiving {
            // A call sent in early data failed: once the handshake's outcome
            // is known, the failure, retryable if the server turned the
            // early data down.
            if let Some(early) = &self.http3.early {
                ready!(early.done.poll_set(cx));
                self.refused = !early.accepted.get();
            } // coverage: unreachable (the stream is gone)
            let status = status.clone();
            self.receiving = Receiving::Gone;
            return Poll::Ready(Err(status));
        }
        let Receiving::Head(op) = &mut self.receiving else {
            return Poll::Ready(Err(Status::cancelled("the call has ended")));
        };
        let (recv, response) = ready!(op.as_mut().poll(cx));
        match response {
            // coverage: unreachable (the call already ended)
            None => {
                self.receiving = Receiving::Gone;
                Poll::Ready(Err(Status::cancelled("the call has ended")))
            }
            Some(Ok(response)) => {
                self.receiving = Receiving::Body(Box::new(recv));
                #[cfg(compio_sim)]
                if let Some(status) = self.inject_fault(expired) {
                    return Poll::Ready(Err(status));
                }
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
            Some(Err(error)) => {
                self.receiving = Receiving::Gone;
                let status = self.http3.status_of(&error, expired);
                if self.sent_early {
                    // It may have failed because the server turned the early
                    // data down: the handshake's outcome tells.
                    self.receiving = Receiving::EarlyFailed(status);
                    return self.poll_head(cx, expired);
                }
                Poll::Ready(Err(status))
            }
        }
    }

    fn poll_data(
        &mut self,
        cx: &mut Context<'_>,
        expired: bool,
    ) -> Poll<Option<Result<Bytes, Status>>> {
        if let Some(closed) = self.closed_now(cx) {
            return Poll::Ready(Some(Err(closed)));
        }
        self.drive_as_receiver(cx);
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
        if self.closed_now(cx).is_some() {
            return Poll::Ready(None);
        }
        self.drive_as_receiver(cx);
        let Receiving::Body(recv) = &mut self.receiving else {
            return Poll::Ready(None);
        };
        Poll::Ready(match ready!(recv.poll_recv_trailers(cx)) {
            Ok(trailers) => trailers,
            // Trailers over the channel's limit: the call ends with why.
            // coverage: unreachable (an oversize trailer after headers were sent; real peers don't send one)
            Err(error @ StreamError::HeaderTooBig { .. }) => {
                let mut trailers = HeaderMap::new();
                let _ = too_big(&error).add_header(&mut trailers);
                Some(trailers)
            }
            Err(_) => None, // coverage: unreachable (an h3 error kind real peers don't send)
        })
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

/// Makes `config`'s connections start towards server core `steer`: their
/// first Initial's destination connection ID names it.
fn steer_initial(config: &mut ClientConfig, steer: Option<CoreId>) {
    if let Some(core) = steer.and_then(|core| u16::try_from(core.get()).ok()) {
        config.initial_dst_cid_provider(Arc::new(move || cid::initial_dcid(core)));
    }
}

#[cfg(test)]
mod dial_tests;
#[cfg(test)]
mod tests;
