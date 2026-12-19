// Copyright 2026 The Oxia Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Adapted from Oxia crates/oxia-common/src/rpc/connection.rs (at f07ffb00) for
// grpc-compio.

//! One HTTP/2 connection to a server, dialed lazily and again after it
//! ends, with gRPC's connection backoff and HTTP/2 keep-alive.

use std::cell::{Cell, RefCell};
use std::future::{Future, poll_fn};
use std::io;
use std::net::SocketAddr;
use std::pin::{Pin, pin};
use std::rc::{Rc, Weak};
use std::task::{Context, Poll, Waker, ready};
use std::time::{Duration, Instant};

use h2::client::SendRequest;
use h2::{Ping, PingPong};
use http::header::{CONTENT_TYPE, TE, USER_AGENT};
use http::{HeaderMap, HeaderName, HeaderValue, Method, Request, Uri};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use super::endpoint::{Endpoint, Target};
use super::http2::H2Call;
use super::stream::{ClientStream, reason_code};
use super::transport::{ClientTransport, OpenFuture};
use crate::codec::Chunk;
use crate::timeout::encode_timeout;
use crate::{Code, Status, rt};

/// gRPC's connection backoff: <https://github.com/grpc/grpc/blob/master/doc/connection-backoff.md>.
const INITIAL_BACKOFF: Duration = Duration::from_secs(1);
const MULTIPLIER: f64 = 1.6;
const JITTER: f64 = 0.2;
const MAX_BACKOFF: Duration = Duration::from_secs(120);

const GRPC_TIMEOUT: HeaderName = HeaderName::from_static("grpc-timeout");
const USER_AGENT_VALUE: &str = concat!("grpc-compio/", env!("CARGO_PKG_VERSION"));

/// A lazily dialed, redialed connection to one endpoint, on one core.
pub(crate) struct Connection {
    endpoint: Endpoint,
    /// The address to dial, when a resolver found it; otherwise the
    /// endpoint's host is looked up on each dial.
    address: Option<SocketAddr>,
    transport: RefCell<Transport>,
    /// The next backoff delay, after a failed dial.
    backoff: Cell<Duration>,
    /// Connections opened beside the first when every one was at the
    /// server's stream limit, up to `Endpoint::max_connections` in all.
    extra: RefCell<Vec<Rc<dyn ClientTransport>>>,
    /// The dial of an extra connection, while one is in progress.
    extra_dial: RefCell<Option<Rc<Dial>>>,
    /// After a failed extra dial, no other until then.
    extra_backoff_until: Cell<Option<Instant>>,
}

enum Transport {
    /// No connection: the next call dials.
    Idle,
    /// Being dialed, for every call that waits.
    Connecting(Rc<Dial>),
    /// Dialed: calls go on it until it ends.
    Ready(Rc<dyn ClientTransport>),
    /// The last dial failed: calls fail fast with its status until `until`,
    /// unless they wait for ready.
    Failed { until: Instant, status: Status },
}

impl Connection {
    pub(crate) fn new(endpoint: Endpoint) -> Rc<Self> {
        Self::with_address(endpoint, None)
    }

    /// A connection that dials `address`, or else the endpoint's host, with
    /// the settings and authority of `endpoint`.
    pub(crate) fn with_address(endpoint: Endpoint, address: Option<SocketAddr>) -> Rc<Self> {
        Rc::new(Connection {
            endpoint,
            address,
            transport: RefCell::new(Transport::Idle),
            backoff: Cell::new(INITIAL_BACKOFF),
            extra: RefCell::new(Vec::new()),
            extra_dial: RefCell::new(None),
            extra_backoff_until: Cell::new(None),
        })
    }

    /// Dials now if there is no connection.
    pub(crate) async fn open_transport(self: &Rc<Self>) -> Result<(), Status> {
        self.transport(false).await.map(drop)
    }

    pub(crate) fn endpoint(&self) -> &Endpoint {
        &self.endpoint
    }

    /// The HTTP/2 connection, dialed now if there is none. Fails at once
    /// while backing off after a failed dial.
    pub(crate) async fn connect(self: &Rc<Self>) -> Result<Rc<dyn ClientTransport>, Status> {
        self.transport(false).await
    }

    /// Until when the connection backs off after a failed dial.
    pub(crate) fn backoff_until(&self) -> Option<Instant> {
        match &*self.transport.borrow() {
            Transport::Failed { until, .. } if rt::now() < *until => Some(*until),
            _ => None,
        }
    }

    /// Whether the connection is up right now.
    pub(crate) fn is_ready(&self) -> bool {
        matches!(&*self.transport.borrow(), Transport::Ready(h) if !h.is_ended())
    }

    /// Opens a call to `path` with `metadata`, as grpc-go's `NewStream`.
    pub(crate) async fn open(
        self: &Rc<Self>,
        path: &str,
        metadata: HeaderMap,
        deadline: Option<Instant>,
        wait_for_ready: bool,
        max_message_len: usize,
    ) -> Result<ClientStream, Status> {
        let uri = Uri::builder()
            .scheme(if self.endpoint.is_tls() {
                "https"
            } else {
                "http"
            })
            .authority(
                self.endpoint
                    .uri()
                    .authority()
                    .cloned()
                    .ok_or_else(|| Status::internal("the endpoint has no authority"))?,
            )
            .path_and_query(path)
            .build()
            .map_err(|_| Status::internal(format!("malformed method name {path:?}")))?;
        let opened = async {
            let http2 = self.pick(wait_for_ready).await?;
            let timeout = deadline.map(|d| d.saturating_duration_since(rt::now()));
            let head = request_head(uri, metadata, timeout, self.endpoint.user_agent_value());
            http2.open(head, deadline, max_message_len).await
        };
        match deadline {
            Some(deadline) => rt::timeout_at(deadline, opened)
                .await
                .unwrap_or_else(|_| Err(super::stream::deadline_exceeded())),
            None => opened.await,
        }
    }

    /// The connection for a new call: the first with a stream to spare, or
    /// an extra one dialed when all are at the server's limit, or else the
    /// least busy, where the call waits for a stream (gRFC A105).
    async fn pick(
        self: &Rc<Self>,
        wait_for_ready: bool,
    ) -> Result<Rc<dyn ClientTransport>, Status> {
        let first = self.transport(wait_for_ready).await?;
        let max = self.endpoint.max_connections_value();
        if max <= 1 || first.has_room() {
            return Ok(first);
        }
        loop {
            let dial = {
                let mut extra = self.extra.borrow_mut();
                extra.retain(|http2| !http2.is_ended());
                if let Some(http2) = extra.iter().find(|http2| http2.has_room()) {
                    return Ok(http2.clone());
                }
                let backing_off = self
                    .extra_backoff_until
                    .get()
                    .is_some_and(|t| rt::now() < t);
                if 1 + extra.len() >= max || backing_off {
                    let least = extra
                        .iter()
                        .min_by_key(|http2| http2.load())
                        .filter(|http2| http2.load() < first.load());
                    return Ok(least.unwrap_or(&first).clone());
                }
                let mut extra_dial = self.extra_dial.borrow_mut();
                extra_dial
                    .get_or_insert_with(|| {
                        let dial = Rc::new(Dial::default());
                        rt::spawn(extra_dial_task(
                            Rc::downgrade(self),
                            self.endpoint.clone(),
                            self.address,
                            dial.clone(),
                        ))
                        .detach();
                        dial
                    })
                    .clone()
            };
            // The dialed connection joins `extra`; a failed dial leaves the
            // call on the connections there are.
            let _ = poll_fn(|cx| dial.poll_result(cx)).await;
            if first.is_ended() {
                return self.transport(wait_for_ready).await;
            }
        }
    }

    /// Records the result of an extra dial.
    fn dialed_extra(&self, result: &Result<Rc<dyn ClientTransport>, Status>) {
        self.extra_dial.borrow_mut().take();
        match result {
            Ok(http2) => {
                self.extra_backoff_until.set(None);
                self.extra.borrow_mut().push(http2.clone());
            }
            Err(_) => {
                let until = rt::now() + jittered(INITIAL_BACKOFF);
                self.extra_backoff_until.set(Some(until));
            }
        }
    }

    /// The HTTP/2 connection, dialed if there is none: once for every call
    /// that waits.
    async fn transport(
        self: &Rc<Self>,
        wait_for_ready: bool,
    ) -> Result<Rc<dyn ClientTransport>, Status> {
        enum Next {
            Ready(Rc<dyn ClientTransport>),
            Wait(Rc<Dial>),
            Backoff(Instant, Status),
        }
        loop {
            let next = {
                let mut transport = self.transport.borrow_mut();
                match &*transport {
                    Transport::Ready(http2) if !http2.is_ended() => Next::Ready(http2.clone()),
                    Transport::Connecting(dial) => Next::Wait(dial.clone()),
                    Transport::Failed { until, status } if rt::now() < *until => {
                        Next::Backoff(*until, status.clone())
                    }
                    _ => {
                        let dial = Rc::new(Dial::default());
                        *transport = Transport::Connecting(dial.clone());
                        rt::spawn(dial_task(
                            Rc::downgrade(self),
                            self.endpoint.clone(),
                            self.address,
                            dial.clone(),
                        ))
                        .detach();
                        Next::Wait(dial)
                    }
                }
            };
            match next {
                Next::Ready(http2) => return Ok(http2),
                Next::Backoff(_, status) if !wait_for_ready => return Err(status),
                Next::Backoff(until, _) => rt::sleep_until(until).await,
                Next::Wait(dial) => match poll_fn(|cx| dial.poll_result(cx)).await {
                    Ok(http2) => return Ok(http2),
                    Err(status) if !wait_for_ready => return Err(status),
                    Err(_) => {}
                },
            }
        }
    }

    /// Records the result of a dial.
    fn dialed(&self, dial: &Rc<Dial>, result: &Result<Rc<dyn ClientTransport>, Status>) {
        let mut transport = self.transport.borrow_mut();
        if !matches!(&*transport, Transport::Connecting(own) if Rc::ptr_eq(own, dial)) {
            return;
        }
        *transport = match result {
            Ok(http2) => {
                self.backoff.set(INITIAL_BACKOFF);
                Transport::Ready(http2.clone())
            }
            Err(status) => {
                let delay = self.backoff.get();
                let next = delay.mul_f64(MULTIPLIER).min(MAX_BACKOFF);
                self.backoff.set(next);
                Transport::Failed {
                    until: rt::now() + jittered(delay),
                    status: status.clone(),
                }
            }
        };
    }

    /// Closes the connection: calls on it fail with `Cancelled`.
    pub(crate) fn close(&self) {
        for http2 in self.extra.take() {
            http2.close();
        }
        if let Transport::Ready(http2) = self.transport.replace(Transport::Idle) {
            http2.close();
        }
    }
}

/// `delay` with gRPC's ±20% jitter.
fn jittered(delay: Duration) -> Duration {
    let unit = (rt::random_u64() >> 11) as f64 / (1u64 << 53) as f64; // [0, 1)
    delay.mul_f64(1.0 + JITTER * (unit * 2.0 - 1.0))
}

#[derive(Default)]
struct Dial {
    result: RefCell<Option<Result<Rc<dyn ClientTransport>, Status>>>,
    waiters: RefCell<Vec<Waker>>,
}

impl Dial {
    fn poll_result(&self, cx: &mut Context<'_>) -> Poll<Result<Rc<dyn ClientTransport>, Status>> {
        if let Some(result) = &*self.result.borrow() {
            return Poll::Ready(result.clone());
        }
        let mut waiters = self.waiters.borrow_mut();
        if !waiters.iter().any(|w| w.will_wake(cx.waker())) {
            waiters.push(cx.waker().clone());
        }
        Poll::Pending
    }

    fn complete(&self, result: Result<Rc<dyn ClientTransport>, Status>) {
        *self.result.borrow_mut() = Some(result);
        for waker in self.waiters.take() {
            waker.wake();
        }
    }
}

async fn dial_task(
    connection: Weak<Connection>,
    endpoint: Endpoint,
    address: Option<SocketAddr>,
    dial: Rc<Dial>,
) {
    let result = dial_once(&endpoint, address).await;
    if let Some(connection) = connection.upgrade() {
        connection.dialed(&dial, &result);
    }
    dial.complete(result);
}

/// Dials an extra connection for `connection`.
async fn extra_dial_task(
    connection: Weak<Connection>,
    endpoint: Endpoint,
    address: Option<SocketAddr>,
    dial: Rc<Dial>,
) {
    let result = dial_once(&endpoint, address).await;
    if let Some(connection) = connection.upgrade() {
        connection.dialed_extra(&result);
    }
    dial.complete(result);
}

/// Dials `address`, or the endpoint's host, within the connect timeout.
async fn dial_once(
    endpoint: &Endpoint,
    address: Option<SocketAddr>,
) -> Result<Rc<dyn ClientTransport>, Status> {
    let dialing = connect(endpoint, address);
    match rt::timeout(endpoint.connect_timeout_value(), dialing).await {
        Ok(result) => result,
        Err(_) => Err(unavailable(format!("dial {}: i/o timeout", endpoint.uri()))),
    }
}

fn unavailable(message: String) -> Status {
    Status::unavailable(format!("connection error: desc = \"transport: {message}\""))
}

/// Dials `address`, or else the endpoint's target, and starts HTTP/2 on the
/// connection.
async fn connect(
    endpoint: &Endpoint,
    address: Option<SocketAddr>,
) -> Result<Rc<dyn ClientTransport>, Status> {
    #[cfg(feature = "http3")]
    if endpoint.is_http3() {
        #[cfg(not(grpc_compio_sim))]
        return super::http3::connect(endpoint, address).await;
        #[cfg(grpc_compio_sim)]
        return Err(unavailable("HTTP/3 is not simulated".to_owned()));
    }
    let addrs = match (address, endpoint.target()) {
        (Some(address), _) => vec![address],
        #[cfg(unix)]
        (None, Target::Unix(path)) => {
            let stream = rt::UnixStream::connect(path)
                .await
                .map_err(|e| unavailable(format!("dial unix:{}: {e}", path.display())))?;
            return Ok(Rc::new(secure(stream, endpoint).await?));
        }
        (None, Target::InProcess(id)) => {
            let stream = crate::transport::in_process::connect(*id)
                .map_err(|e| unavailable(format!("dial in-process: {e}")))?;
            return Ok(Rc::new(handshake(stream, endpoint).await?));
        }
        (None, Target::Tcp) => endpoint
            .resolve()
            .await
            .map_err(|e| unavailable(format!("resolve {}: {e}", endpoint.uri())))?,
    };
    let mut last: Option<io::Error> = None;
    for addr in addrs {
        match rt::TcpStream::connect(addr).await {
            Ok(stream) => return Ok(Rc::new(secure(stream, endpoint).await?)),
            Err(e) => last = Some(e),
        }
    }
    let error = last.unwrap_or_else(|| io::Error::new(io::ErrorKind::NotFound, "no addresses"));
    Err(unavailable(format!("dial {}: {error}", endpoint.uri())))
}

/// Runs TLS on `stream` if the endpoint has it, then starts HTTP/2. As
/// grpc-go, it fails a TLS server that doesn't select HTTP/2 with ALPN.
async fn secure<I>(stream: I, endpoint: &Endpoint) -> Result<Http2, Status>
where
    I: AsyncRead + AsyncWrite + Unpin + 'static,
{
    #[cfg(feature = "tls")]
    if let Some(tls) = endpoint.tls() {
        let io = tls
            .connect(stream)
            .await
            .map_err(|e| unavailable(format!("authentication handshake failed: {e}")))?;
        return handshake(io, endpoint).await;
    }
    if endpoint.is_tls() {
        return Err(unavailable(format!(
            "{}: https needs a TLS config (Endpoint::tls_config, feature \"tls\")",
            endpoint.uri()
        )));
    }
    handshake(stream, endpoint).await
}

async fn handshake<I>(io: I, endpoint: &Endpoint) -> Result<Http2, Status>
where
    I: AsyncRead + AsyncWrite + Unpin + 'static,
{
    let last_read = Rc::new(Cell::new(rt::now()));
    let io = ClientIo {
        io,
        last_read: last_read.clone(),
    };
    let mut builder = h2::client::Builder::new();
    builder
        .initial_window_size(endpoint.stream_window())
        .initial_connection_window_size(endpoint.connection_window());
    let (send_request, mut connection) = builder
        .handshake::<_, Chunk>(io)
        .await
        .map_err(|e| unavailable(format!("http2 handshake: {e}")))?;
    let ended = Rc::new(EndSignal::default());
    let active = Rc::new(Cell::new(0usize));
    let ping_pong = connection.ping_pong();
    let driver = rt::spawn(drive(
        connection,
        ping_pong,
        last_read,
        active.clone(),
        endpoint.keep_alive(),
        Ended(ended.clone()),
    ));
    Ok(Http2 {
        send_request,
        ended,
        active,
        opening: Cell::new(0),
        closing: Cell::new(false),
        driver: RefCell::new(Some(driver)),
    })
}

/// An HTTP/2 connection to the server, and the task that drives it.
pub(crate) struct Http2 {
    send_request: SendRequest<Chunk>,
    /// The connection has ended: the next call dials another.
    ended: Rc<EndSignal>,
    /// Calls open on it, for keep-alive.
    active: Rc<Cell<usize>>,
    /// Calls being opened on it, not yet counted in `active`.
    opening: Cell<usize>,
    closing: Cell<bool>,
    driver: RefCell<Option<rt::JoinHandle<()>>>,
}

impl ClientTransport for Http2 {
    fn is_ended(&self) -> bool {
        self.ended.is_set()
    }

    fn poll_ended(&self, cx: &mut Context<'_>) -> Poll<()> {
        self.ended.poll_set(cx)
    }

    fn open(
        self: Rc<Self>,
        head: Request<()>,
        deadline: Option<Instant>,
        max_message_len: usize,
    ) -> OpenFuture {
        Box::pin(async move {
            self.opening.set(self.opening.get() + 1);
            let opening = Opening(&self.opening);
            let sent = async {
                let mut send_request = self.send_request.clone().ready().await?;
                send_request.send_request(head, false)
            };
            let (response, send) = sent.await.map_err(|e| self.status_of(&e, false))?;
            drop(opening);
            let call = H2Call::new(self.clone(), response, send);
            Ok(ClientStream::new(Box::new(call), deadline, max_message_len))
        })
    }

    fn load(&self) -> usize {
        self.active.get() + self.opening.get()
    }

    /// Under the server's `SETTINGS_MAX_CONCURRENT_STREAMS` (unlimited until
    /// its settings come).
    fn has_room(&self) -> bool {
        !self.ended.is_set() && self.load() < self.send_request.current_max_send_streams()
    }

    fn close(&self) {
        self.closing.set(true);
        drop(self.driver.take());
    }
}

impl Http2 {
    pub(crate) fn call_started(&self) {
        self.active.set(self.active.get() + 1);
    }

    pub(crate) fn call_ended(&self) {
        self.active.set(self.active.get().saturating_sub(1));
    }

    /// The status of a call h2 failed with `error`, as grpc-go gives it.
    /// `expired` tells whether the call's deadline had passed.
    pub(crate) fn status_of(&self, error: &h2::Error, expired: bool) -> Status {
        if self.closing.get() {
            return Status::cancelled("grpc: the client connection is closing");
        }
        match error.reason() {
            Some(reason) if error.is_reset() && error.is_remote() => {
                let code = match reason_code(reason) {
                    Code::Cancelled if expired => Code::DeadlineExceeded,
                    code => code,
                };
                Status::new(
                    code,
                    format!("stream terminated by RST_STREAM with error code: {reason:?}"),
                )
            }
            _ if error.is_io() || error.is_go_away() => unavailable(format!("{error}")),
            _ => Status::internal(error.to_string()),
        }
    }
}

/// Set once a connection has ended, waking whoever waits for that.
/// Counts a call as being opened while it lives.
struct Opening<'a>(&'a Cell<usize>);

impl Drop for Opening<'_> {
    fn drop(&mut self) {
        self.0.set(self.0.get() - 1);
    }
}

#[derive(Default)]
pub(crate) struct EndSignal {
    set: Cell<bool>,
    waiters: RefCell<Vec<Waker>>,
}

impl EndSignal {
    pub(crate) fn is_set(&self) -> bool {
        self.set.get()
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

/// Marks a connection ended once its driver ends or is dropped.
pub(crate) struct Ended(pub(crate) Rc<EndSignal>);

impl Drop for Ended {
    fn drop(&mut self) {
        self.0.set.set(true);
        for waker in self.0.waiters.take() {
            waker.wake();
        }
    }
}

/// Keep-alive settings: ping after `interval` without reads, fail after
/// `timeout` more without one, only while calls are open unless
/// `while_idle`.
#[derive(Debug, Clone, Copy)]
pub(crate) struct KeepAlive {
    pub(crate) interval: Duration,
    pub(crate) timeout: Duration,
    pub(crate) while_idle: bool,
}

async fn drive<I>(
    connection: h2::client::Connection<ClientIo<I>, Chunk>,
    ping_pong: Option<PingPong>,
    last_read: Rc<Cell<Instant>>,
    active: Rc<Cell<usize>>,
    keep_alive: Option<KeepAlive>,
    _ended: Ended,
) where
    I: AsyncRead + AsyncWrite + Unpin,
{
    let mut connection = pin!(connection);
    let mut pinger: Pin<Box<dyn Future<Output = ()>>> = match (keep_alive, ping_pong) {
        (Some(keep_alive), Some(ping_pong)) => {
            Box::pin(keepalive(ping_pong, last_read, active, keep_alive))
        }
        _ => Box::pin(std::future::pending()),
    };
    let failed = poll_fn(|cx| {
        if let Poll::Ready(ended) = connection.as_mut().poll(cx) {
            return Poll::Ready(ended.err().map(|e| e.to_string()));
        }
        pinger
            .as_mut()
            .poll(cx)
            .map(|()| Some("keepalive ping failed to receive ACK within timeout".to_owned()))
    })
    .await;
    if let Some(error) = failed {
        tracing::debug!(%error, "client connection failed");
    }
}

/// Pings the server once nothing has been read for the interval, and ends
/// (failing the connection) when nothing is read within the timeout after.
async fn keepalive(
    mut ping_pong: PingPong,
    last_read: Rc<Cell<Instant>>,
    active: Rc<Cell<usize>>,
    k: KeepAlive,
) {
    loop {
        let idle_until = last_read.get() + k.interval;
        if rt::now() < idle_until {
            rt::sleep_until(idle_until).await;
            continue;
        }
        if !k.while_idle && active.get() == 0 {
            rt::sleep(k.interval).await;
            continue;
        }
        let _ = ping_pong.send_ping(Ping::opaque());
        let sent = rt::now();
        loop {
            let quiet_until = last_read.get().max(sent) + k.timeout;
            if rt::now() >= quiet_until {
                return;
            }
            let mut expiry = pin!(rt::sleep_until(quiet_until));
            let ponged = poll_fn(|cx| match ping_pong.poll_pong(cx) {
                Poll::Ready(_) => Poll::Ready(true),
                Poll::Pending => expiry.as_mut().poll(cx).map(|()| false),
            });
            if ponged.await {
                break;
            }
        }
    }
}

/// The I/O of a client connection, noting when it last read, for keep-alive.
struct ClientIo<I> {
    io: I,
    last_read: Rc<Cell<Instant>>,
}

impl<I: AsyncRead + Unpin> AsyncRead for ClientIo<I> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        ready!(Pin::new(&mut self.io).poll_read(cx, buf))?;
        if buf.filled().len() > before {
            self.last_read.set(rt::now());
        }
        Poll::Ready(Ok(()))
    }
}

impl<I: AsyncWrite + Unpin> AsyncWrite for ClientIo<I> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

/// The request headers of a call, as grpc-go writes them.
fn request_head(
    uri: Uri,
    metadata: HeaderMap,
    timeout: Option<Duration>,
    user_agent: HeaderValue,
) -> Request<()> {
    let mut head = Request::new(());
    *head.method_mut() = Method::POST;
    *head.uri_mut() = uri;
    *head.headers_mut() = metadata;
    let headers = head.headers_mut();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/grpc"));
    headers.insert(TE, HeaderValue::from_static("trailers"));
    headers.insert(USER_AGENT, user_agent);
    match timeout {
        Some(timeout) => {
            let value = HeaderValue::try_from(encode_timeout(timeout)).expect("digits and a unit");
            headers.insert(GRPC_TIMEOUT, value);
        }
        None => {
            headers.remove(GRPC_TIMEOUT);
        }
    }
    head
}

pub(crate) fn default_user_agent() -> HeaderValue {
    HeaderValue::from_static(USER_AGENT_VALUE)
}
