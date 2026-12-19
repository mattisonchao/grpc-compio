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

// Connection and call handling adapted from Oxia
// crates/oxia-common/src/rpc/grpc_server.rs and grpc_server/listener.rs (at
// f07ffb00) for grpc-compio.

//! The server: builder, router, accepting connections and serving their
//! calls.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::fmt;
use std::future::{Future, poll_fn};
use std::io;
use std::net::SocketAddr;
use std::pin::{Pin, pin};
use std::rc::Rc;

use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use h2::RecvStream;
use h2::server::SendResponse;

use http::{HeaderMap, HeaderValue, Request, StatusCode};
use tokio::io::{AsyncRead, AsyncWrite};

use super::error::Error;
use super::http2::H2ServerStream;
use super::listener::{Listener, ListenerOptions};
use super::shutdown::{Closing, Waiter};
use super::stream::ServerStream;
use crate::codec::{Chunk, DEFAULT_MAX_RECV_MESSAGE_SIZE};
use crate::metadata::MetadataMap;
use crate::request::ConnectInfo;
use crate::routing::redirect::{CoreRouting, Dispatched, Parcel};
use crate::routing::{CoreGroup, CoreId, Placement};
use crate::server::{
    Call, CallHandle, CallState, NamedService, Service, drive, head, trailers_only,
};
use crate::service::{CallObserver, CallType, ObservedCall, Observer};
use crate::{Status, rt};

/// How long a client has to start HTTP/2 on a new connection: grpc-go's
/// `connectionTimeout`.
const DEFAULT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(120);

/// The delay after the first of the accepts that fail in a row: grpc-go's.
const FIRST_ACCEPT_DELAY: Duration = Duration::from_millis(5);

/// The longest delay after an accept that failed: grpc-go's.
const MAX_ACCEPT_DELAY: Duration = Duration::from_secs(1);

/// Server settings, copied into every connection.
#[derive(Debug, Clone)]
pub(super) struct Config {
    pub(super) initial_stream_window_size: u32,
    pub(super) initial_connection_window_size: u32,
    pub(super) max_concurrent_streams: Option<u32>,
    max_frame_size: Option<u32>,
    timeout: Option<Duration>,
    pub(super) handshake_timeout: Duration,
    pub(super) keepalive_interval: Option<Duration>,
    keepalive_timeout: Duration,
    max_connection_idle: Option<Duration>,
    max_connection_age: Option<Duration>,
    max_connection_age_grace: Option<Duration>,
    #[cfg(feature = "tls")]
    pub(super) tls: Option<super::tls::ServerTls>,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            // A held stream holds at most one stream
            // window, and the connection window covers about 15 of them.
            initial_stream_window_size: 1024 * 1024,
            initial_connection_window_size: 16 * 1024 * 1024,
            max_concurrent_streams: None,
            max_frame_size: None,
            timeout: None,
            handshake_timeout: DEFAULT_HANDSHAKE_TIMEOUT,
            keepalive_interval: None,
            keepalive_timeout: Duration::from_secs(20),
            max_connection_idle: None,
            max_connection_age: None,
            max_connection_age_grace: None,
            #[cfg(feature = "tls")]
            tls: None,
        }
    }
}

/// A gRPC server builder, as tonic's `transport::Server`.
///
/// ```no_run
/// # use grpc_compio::transport::Server;
/// # async fn run<S>(svc: S) -> Result<(), grpc_compio::transport::Error>
/// # where S: grpc_compio::server::Service + grpc_compio::server::NamedService {
/// Server::builder()
///     .add_service(svc)
///     .serve("[::1]:50051".parse().unwrap())
///     .await
/// # }
/// ```
#[derive(Debug, Clone, Default)]
pub struct Server {
    config: Config,
    observer: Observer,
    core: CoreRouting,
}

impl Server {
    /// A builder with the default settings.
    pub fn builder() -> Self {
        Server::default()
    }

    /// The HTTP/2 window of each stream. Default 1 MiB.
    pub fn initial_stream_window_size(mut self, size: impl Into<Option<u32>>) -> Self {
        if let Some(size) = size.into() {
            self.config.initial_stream_window_size = size;
        }
        self
    }

    /// The HTTP/2 window of each connection. Default 16 MiB.
    pub fn initial_connection_window_size(mut self, size: impl Into<Option<u32>>) -> Self {
        if let Some(size) = size.into() {
            self.config.initial_connection_window_size = size;
        }
        self
    }

    /// The most calls a client may have open at once on one connection.
    pub fn max_concurrent_streams(mut self, max: impl Into<Option<u32>>) -> Self {
        self.config.max_concurrent_streams = max.into();
        self
    }

    /// The largest HTTP/2 frame the server accepts.
    pub fn max_frame_size(mut self, size: impl Into<Option<u32>>) -> Self {
        self.config.max_frame_size = size.into();
        self
    }

    /// A cap on every call's deadline, applied whether or not the client
    /// sent one.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.config.timeout = Some(timeout);
        self
    }

    /// Pings a client after `interval` without reading anything from it,
    /// and closes the connection if the client doesn't answer within
    /// `http2_keepalive_timeout`. Default off.
    pub fn http2_keepalive_interval(mut self, interval: impl Into<Option<Duration>>) -> Self {
        self.config.keepalive_interval = interval.into();
        self
    }

    /// How long to wait for a keep-alive PING's answer. Default 20 s.
    pub fn http2_keepalive_timeout(mut self, timeout: Duration) -> Self {
        self.config.keepalive_timeout = timeout;
        self
    }

    /// Closes a connection gracefully (GOAWAY) after it has had no open
    /// calls for this long, as grpc-go's `MaxConnectionIdle`. Default off.
    pub fn max_connection_idle(mut self, idle: impl Into<Option<Duration>>) -> Self {
        self.config.max_connection_idle = idle.into();
        self
    }

    /// Closes a connection gracefully (GOAWAY) once it is this old, ±10%
    /// jitter, as grpc-go's `MaxConnectionAge`: clients reconnect, which
    /// lets load balancers spread them again. Default off.
    pub fn max_connection_age(mut self, age: impl Into<Option<Duration>>) -> Self {
        self.config.max_connection_age = age.into();
        self
    }

    /// After `max_connection_age`, how long calls in flight get to finish
    /// before the connection is closed. Default: as long as they need.
    pub fn max_connection_age_grace(mut self, grace: impl Into<Option<Duration>>) -> Self {
        self.config.max_connection_age_grace = grace.into();
        self
    }

    /// How long a new connection has to complete the HTTP/2 handshake.
    /// Default 120 s, as grpc-go.
    pub fn handshake_timeout(mut self, timeout: Duration) -> Self {
        self.config.handshake_timeout = timeout;
        self
    }

    /// Has `observer` see every call start and end, for metrics and
    /// tracing. See [`CallObserver`].
    pub fn observer(mut self, observer: impl CallObserver) -> Self {
        self.observer = Observer::new(observer);
        self
    }

    /// Serves over TLS with `config`, instead of plain HTTP/2 (h2c).
    ///
    /// Clients must select HTTP/2 with ALPN, as grpc-go requires. With a
    /// client CA, the client's certificates are available to handlers through
    /// [`Request::peer_certs`](crate::Request::peer_certs).
    ///
    /// # Errors
    ///
    /// [`Error::Tls`] if the identity or the CA doesn't parse.
    #[cfg(feature = "tls")]
    pub fn tls_config(mut self, config: super::tls::ServerTlsConfig) -> Result<Self, Error> {
        self.config.tls = Some(config.build()?);
        Ok(self)
    }

    /// Adds a service and returns a router to add more and serve.
    pub fn add_service<S: NamedService + Service>(&mut self, service: S) -> Router {
        Router {
            config: self.config.clone(),
            routes: Routes {
                observer: self.observer.clone(),
                core: self.core.clone(),
                ..Routes::default()
            },
        }
        .add_service(service)
    }
}

/// Core routing: see [`routing`](crate::routing).
impl Server {
    /// Serves as core `me` of `group`.
    ///
    /// Other cores of the group can then hand this server calls whose key
    /// it owns (see [`route_by`](Self::route_by)), through core `me`'s
    /// inbox. While it serves, the server drains that inbox itself, unless
    /// the application took it with
    /// [`CoreGroup::take_inbox`](crate::routing::CoreGroup::take_inbox)
    /// first; then the application must drain it on this server's thread.
    ///
    /// # Panics
    ///
    /// If `me` is not a core of `group`.
    pub fn core_group(mut self, group: &CoreGroup, me: CoreId) -> Self {
        self.core.set_core(group, me);
        self
    }

    /// Runs each call on the core that owns its route key.
    ///
    /// For each new call, `key` gets the method path
    /// (`/package.Service/Method`) and the request metadata, and returns the
    /// call's route key, or `None` to run the call where it arrived. The key
    /// must come from the headers: the body isn't read yet.
    ///
    /// When `placement` names another core of the
    /// [`core_group`](Self::core_group) as the key's owner, the call is
    /// handed, unread, to that core, which runs it through its own services
    /// and observer, with the same deadline. The connection stays on this
    /// core, which passes the call's frames on. If the owner core no longer
    /// owns the key when the call arrives (a custom placement moved it), it
    /// gives the call back, and this core looks the owner up again, a few
    /// times at most before failing the call with `Unavailable`. A call
    /// whose owner core has stopped serving fails with `Unavailable`; one
    /// whose owner hasn't started yet waits in its inbox.
    ///
    /// ```
    /// use grpc_compio::routing::{CoreGroup, CoreId, HashPlacement};
    /// use grpc_compio::transport::Server;
    ///
    /// let group = CoreGroup::new(4);
    /// let me = CoreId::new(0); // the core this server runs on
    /// let server = Server::builder()
    ///     .core_group(&group, me)
    ///     .route_by(HashPlacement::new(group.len()), |_method, metadata| {
    ///         metadata.get("shard-id")?.to_str().ok()?.parse().ok()
    ///     });
    /// ```
    ///
    /// # Panics
    ///
    /// Serving panics if the server has no
    /// [`core_group`](Self::core_group).
    pub fn route_by(
        mut self,
        placement: impl Placement,
        key: impl Fn(&str, &MetadataMap) -> Option<u64> + 'static,
    ) -> Self {
        self.core.set_route(placement, key);
        self
    }
}

/// The calls a service gets, boxed so services of different types can share
/// a router.
trait DynService {
    fn call<'a>(&'a self, call: Call) -> Pin<Box<dyn Future<Output = Status> + 'a>>;
    fn call_type(&self, method: &str) -> Option<CallType>;
}

impl<S: Service> DynService for S {
    fn call<'a>(&'a self, call: Call) -> Pin<Box<dyn Future<Output = Status> + 'a>> {
        Box::pin(Service::call(self, call))
    }

    fn call_type(&self, method: &str) -> Option<CallType> {
        Service::call_type(self, method)
    }
}

#[derive(Default, Clone)]
pub(super) struct Routes {
    services: HashMap<&'static str, Rc<dyn DynService>>,
    observer: Observer,
    core: CoreRouting,
}

impl Routes {
    /// The service of a `/package.Service/Method` path.
    fn route(&self, path: &str) -> Option<&Rc<dyn DynService>> {
        let name = path.strip_prefix('/')?.rsplit_once('/')?.0;
        self.services.get(name)
    }
}

/// Services to serve, and the server settings: what `Server::add_service`
/// returns.
pub struct Router {
    pub(super) config: Config,
    pub(super) routes: Routes,
}

impl fmt::Debug for Router {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut names: Vec<_> = self.routes.services.keys().collect();
        names.sort();
        f.debug_struct("Router")
            .field("config", &self.config)
            .field("services", &names)
            .finish()
    }
}

impl Router {
    /// Adds a service. A later service with the same name replaces an
    /// earlier one.
    pub fn add_service<S: NamedService + Service>(mut self, service: S) -> Self {
        self.routes.services.insert(S::NAME, Rc::new(service));
        self
    }

    /// Serves on `addr` on the current core until the process ends.
    pub async fn serve(self, addr: SocketAddr) -> Result<(), Error> {
        self.serve_with_shutdown(addr, std::future::pending()).await
    }

    /// Serves on `addr` on the current core until `signal` completes, then
    /// shuts down gracefully.
    pub async fn serve_with_shutdown(
        self,
        addr: SocketAddr,
        signal: impl Future<Output = ()>,
    ) -> Result<(), Error> {
        let listener = Listener::bind(addr, ListenerOptions::new())
            .await
            .map_err(|source| Error::Bind { addr, source })?;
        self.serve_with_listener(listener, signal).await
    }

    /// Serves the connections `listener` accepts until `signal` completes.
    ///
    /// Then it stops accepting, tells every client to open no more calls
    /// (GOAWAY), and returns once the calls in flight have ended.
    pub async fn serve_with_listener(
        self,
        listener: Listener,
        signal: impl Future<Output = ()>,
    ) -> Result<(), Error> {
        let closing = Rc::<Closing>::default();
        let routes = Rc::new(self.routes);
        let config = Rc::new(self.config);
        routes.core.check();
        // Takes calls other cores hand to this one, until serving ends.
        let _handed = routes.core.serve(receive_handed(&routes));
        let accepted = {
            let accept_waiter = Closing::waiter(&closing);
            let mut signal = pin!(signal);
            let mut accepting = pin!(accept_loop(
                &listener,
                &closing,
                &accept_waiter,
                &routes,
                &config
            ));
            poll_fn(|cx| {
                if signal.as_mut().poll(cx).is_ready() {
                    closing.close();
                }
                accepting.as_mut().poll(cx)
            })
            .await
        };
        drop(listener);
        closing.close();
        closing.ended().await;
        accepted
    }
}

/// Accepts connections until the shutdown starts, backing off on failures
/// that clear up, as grpc-go does.
async fn accept_loop(
    listener: &Listener,
    closing: &Rc<Closing>,
    waiter: &Waiter,
    routes: &Rc<Routes>,
    config: &Rc<Config>,
) -> Result<(), Error> {
    let mut delay = Duration::ZERO;
    loop {
        let error = match waiter.unless_closed(listener.accept()).await {
            None => return Ok(()),
            Some(Ok((stream, info))) => {
                delay = Duration::ZERO;
                let waiter = Closing::waiter(closing);
                #[cfg(feature = "tls")]
                if let Some(tls) = &config.tls {
                    let connection = serve_tls(
                        stream,
                        tls.clone(),
                        info,
                        routes.clone(),
                        config.clone(),
                        waiter,
                    );
                    rt::spawn(connection).detach();
                    continue;
                }
                let connection =
                    serve_connection(stream, info, None, routes.clone(), config.clone(), waiter);
                rt::spawn(connection).detach();
                continue;
            }
            Some(Err(error)) => error,
        };
        if !is_temporary(&error) {
            return Err(Error::Accept(error));
        }
        delay = if delay.is_zero() {
            FIRST_ACCEPT_DELAY
        } else {
            (delay * 2).min(MAX_ACCEPT_DELAY)
        };
        tracing::debug!(%error, ?delay, "accept failed, retrying");
        if waiter.unless_closed(rt::sleep(delay)).await.is_none() {
            return Ok(());
        }
    }
}

/// Whether an accept failure clears up by itself, as grpc-go judges it.
fn is_temporary(error: &io::Error) -> bool {
    let by_kind = matches!(
        error.kind(),
        io::ErrorKind::Interrupted
            | io::ErrorKind::WouldBlock
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::TimedOut
    );
    #[cfg(all(unix, not(grpc_compio_sim)))]
    let out_of_files = matches!(error.raw_os_error(), Some(libc::EMFILE | libc::ENFILE));
    #[cfg(not(all(unix, not(grpc_compio_sim))))]
    let out_of_files = false;
    by_kind || out_of_files
}

/// The client's certificates of a TLS connection: never any without TLS.
#[cfg(feature = "tls")]
pub(super) type PeerCerts = super::tls::PeerCerts;
#[cfg(not(feature = "tls"))]
pub(super) type PeerCerts = std::convert::Infallible;

/// Runs the TLS handshake on a new connection, within the TLS timeout, then
/// serves its calls.
#[cfg(feature = "tls")]
async fn serve_tls(
    stream: super::conn::Conn,
    tls: super::tls::ServerTls,
    info: ConnectInfo,
    routes: Rc<Routes>,
    config: Rc<Config>,
    waiter: Waiter,
) {
    let handshake = rt::timeout(tls.timeout(), tls.accept(stream));
    let (io, certs) = match waiter.unless_closed(handshake).await {
        None => return,
        Some(Ok(Ok(accepted))) => accepted,
        Some(Ok(Err(error))) => {
            // grpc-go logs these as warnings; a scanner or a bad client is
            // not the server's problem.
            tracing::debug!(remote = ?info.remote, %error, "TLS handshake failed");
            return;
        }
        Some(Err(_)) => {
            tracing::debug!(remote = ?info.remote, "no TLS handshake in time");
            return;
        }
    };
    serve_connection(io, info, certs, routes, config, waiter).await;
}

/// Serves the calls of one connection until the client closes it, or the
/// shutdown starts and its calls end.
async fn serve_connection<I>(
    io: I,
    info: ConnectInfo,
    peer_certs: Option<PeerCerts>,
    routes: Rc<Routes>,
    config: Rc<Config>,
    waiter: Waiter,
) where
    I: AsyncRead + AsyncWrite + Unpin + 'static,
{
    let mut builder = h2::server::Builder::new();
    builder
        .initial_window_size(config.initial_stream_window_size)
        .initial_connection_window_size(config.initial_connection_window_size);
    if let Some(max) = config.max_concurrent_streams {
        builder.max_concurrent_streams(max);
    }
    if let Some(size) = config.max_frame_size {
        builder.max_frame_size(size);
    }
    let (io, last_read) = super::io::TrackedIo::new(io);
    let handshake = rt::timeout(config.handshake_timeout, builder.handshake::<_, Chunk>(io));
    let mut connection = match waiter.unless_closed(handshake).await {
        None => return,
        Some(Ok(Ok(connection))) => connection,
        Some(Ok(Err(error))) => {
            tracing::debug!(remote = ?info.remote, %error, "HTTP/2 handshake failed");
            return;
        }
        Some(Err(_)) => {
            tracing::debug!(remote = ?info.remote, "no HTTP/2 handshake in time");
            return;
        }
    };
    let calls = Rc::new(OpenCalls::default());
    let mut timers = ConnectionTimers::new(&config, &mut connection, last_read);
    let mut draining = false;
    loop {
        let accepted = poll_fn(|cx| {
            if !draining && waiter.poll_closed(cx).is_ready() {
                connection.graceful_shutdown();
                draining = true;
            }
            match timers.poll(cx, &calls) {
                Poll::Ready(TimerEvent::Drain) if !draining => {
                    connection.graceful_shutdown();
                    draining = true;
                }
                Poll::Ready(TimerEvent::Close(reason)) => {
                    return Poll::Ready(Err(reason));
                }
                _ => {}
            }
            connection.poll_accept(cx).map(Ok)
        })
        .await;
        match accepted {
            Ok(Some(Ok((request, respond)))) => serve_request(
                request,
                respond,
                info,
                peer_certs.as_ref(),
                &routes,
                &config,
                &calls,
            ),
            Ok(Some(Err(error))) => {
                tracing::debug!(remote = ?info.remote, %error, "connection failed");
                return;
            }
            Ok(None) => return,
            Err(reason) => {
                tracing::debug!(remote = ?info.remote, reason, "closing connection");
                return;
            }
        }
    }
}

/// The calls open on one connection, for the idle timer.
struct OpenCalls {
    count: Cell<usize>,
    /// When the count last dropped to zero.
    idle_since: Cell<Instant>,
    waker: RefCell<Option<Waker>>,
}

impl Default for OpenCalls {
    fn default() -> Self {
        OpenCalls {
            count: Cell::new(0),
            idle_since: Cell::new(rt::now()),
            waker: RefCell::new(None),
        }
    }
}

/// Counts one call as open until dropped.
struct CallGuard(Rc<OpenCalls>);

impl CallGuard {
    fn new(calls: &Rc<OpenCalls>) -> Self {
        calls.count.set(calls.count.get() + 1);
        CallGuard(calls.clone())
    }
}

impl Drop for CallGuard {
    fn drop(&mut self) {
        let calls = &self.0;
        calls.count.set(calls.count.get() - 1);
        if calls.count.get() == 0 {
            calls.idle_since.set(rt::now());
            if let Some(waker) = calls.waker.borrow_mut().take() {
                waker.wake();
            }
        }
    }
}

enum TimerEvent {
    /// Start a graceful shutdown (GOAWAY).
    Drain,
    /// Close the connection now.
    Close(&'static str),
}

type Timer = Pin<Box<dyn Future<Output = ()>>>;

/// The connection's keep-alive, idle and age timers.
struct ConnectionTimers {
    keepalive: Option<Timer>,
    idle: Option<(Duration, Timer)>,
    age: Option<Timer>,
    grace: Option<Duration>,
    grace_timer: Option<Timer>,
}

impl ConnectionTimers {
    fn new<I, B>(
        config: &Config,
        connection: &mut h2::server::Connection<I, B>,
        last_read: Rc<Cell<Instant>>,
    ) -> Self
    where
        I: AsyncRead + AsyncWrite + Unpin,
        B: bytes::Buf,
    {
        let keepalive = match (config.keepalive_interval, connection.ping_pong()) {
            (Some(interval), Some(ping_pong)) => Some(Box::pin(keepalive(
                ping_pong,
                last_read,
                interval,
                config.keepalive_timeout,
            )) as Timer),
            _ => None,
        };
        let idle = config
            .max_connection_idle
            .map(|idle| (idle, Box::pin(rt::sleep(idle)) as Timer));
        let age = config.max_connection_age.map(|age| {
            // ±10% jitter, as grpc-go, so connections made together don't all
            // close together.
            let unit = (rt::random_u64() >> 11) as f64 / (1u64 << 53) as f64;
            let age = age.mul_f64(0.9 + 0.2 * unit);
            Box::pin(rt::sleep(age)) as Timer
        });
        ConnectionTimers {
            keepalive,
            idle,
            age,
            grace: config.max_connection_age_grace,
            grace_timer: None,
        }
    }

    fn poll(&mut self, cx: &mut Context<'_>, calls: &OpenCalls) -> Poll<TimerEvent> {
        if let Some(keepalive) = &mut self.keepalive
            && keepalive.as_mut().poll(cx).is_ready()
        {
            return Poll::Ready(TimerEvent::Close("keepalive ping not acknowledged"));
        }
        if let Some(grace) = &mut self.grace_timer
            && grace.as_mut().poll(cx).is_ready()
        {
            return Poll::Ready(TimerEvent::Close("max connection age grace passed"));
        }
        if let Some(age) = &mut self.age
            && age.as_mut().poll(cx).is_ready()
        {
            self.age = None;
            if let Some(grace) = self.grace {
                let mut timer = Box::pin(rt::sleep(grace)) as Timer;
                let _ = timer.as_mut().poll(cx);
                self.grace_timer = Some(timer);
            }
            return Poll::Ready(TimerEvent::Drain);
        }
        if let Some((idle, timer)) = &mut self.idle {
            *calls.waker.borrow_mut() = Some(cx.waker().clone());
            if timer.as_mut().poll(cx).is_ready() {
                let idle_until = calls.idle_since.get() + *idle;
                if calls.count.get() == 0 && rt::now() >= idle_until {
                    self.idle = None;
                    return Poll::Ready(TimerEvent::Drain);
                }
                // Busy, or idle only since recently: check again later.
                let next = if calls.count.get() == 0 {
                    idle_until
                } else {
                    rt::now() + *idle
                };
                *timer = Box::pin(rt::sleep_until(next));
                let _ = timer.as_mut().poll(cx);
            }
        }
        Poll::Pending
    }
}

/// Pings the client once nothing has been read for `interval`; completes
/// (the connection fails) when nothing is read for `timeout` after a ping.
async fn keepalive(
    mut ping_pong: h2::PingPong,
    last_read: Rc<Cell<Instant>>,
    interval: Duration,
    timeout: Duration,
) {
    loop {
        let idle_until = last_read.get() + interval;
        if rt::now() < idle_until {
            rt::sleep_until(idle_until).await;
            continue;
        }
        if ping_pong.send_ping(h2::Ping::opaque()).is_err() {
            return;
        }
        let sent = rt::now();
        loop {
            let quiet_until = last_read.get().max(sent) + timeout;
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

/// Starts the call of `request` on a task of its own, or answers it at once.
fn serve_request(
    request: Request<RecvStream>,
    respond: SendResponse<Chunk>,
    info: ConnectInfo,
    peer_certs: Option<&PeerCerts>,
    routes: &Rc<Routes>,
    config: &Rc<Config>,
    calls: &Rc<OpenCalls>,
) {
    let (head, body) = request.into_parts();
    let mut stream = H2ServerStream::new(body, respond);
    let Some((head, content_type, deadline)) = prepare(head, &mut stream, info, peer_certs, config)
    else {
        return;
    };
    let (head, stream) = match routes.core.dispatch(head, stream, &content_type, deadline) {
        Dispatched::Here(head, stream) => (head, stream),
        Dispatched::Moved(ended) => {
            // The call runs on its owner core, but its stream is open on
            // this connection until it ends there.
            let open = CallGuard::new(calls);
            rt::spawn(async move {
                ended.await;
                drop(open);
            })
            .detach();
            return;
        }
    };
    start_call(head, stream, content_type, deadline, routes, || {
        CallGuard::new(calls)
    });
}

/// Checks the head of a request that arrived on `stream`, whatever the
/// transport, and gives it the connection's details. Returns the head, the
/// response's content type and the call's deadline, or `None` once it has
/// refused the request.
pub(super) fn prepare<S: ServerStream>(
    mut head: http::request::Parts,
    stream: &mut S,
    info: ConnectInfo,
    peer_certs: Option<&PeerCerts>,
    config: &Config,
) -> Option<(http::request::Parts, HeaderValue, Option<Instant>)> {
    let start = match head::check(&head) {
        Ok(start) => start,
        Err(refusal) => {
            let answer = trailers_only(
                refusal.http_status,
                refusal.content_type,
                &mut HeaderMap::new(),
                &refusal.status,
            );
            let _ = stream.send_headers(answer, true);
            return None;
        }
    };
    head.extensions.insert(info);
    // Before the observer starts, so it sees them too.
    #[cfg(feature = "tls")]
    if let Some(certs) = peer_certs {
        head.extensions
            .insert(crate::request::PeerCertificates(certs.clone()));
    }
    #[cfg(not(feature = "tls"))]
    let _ = peer_certs;
    let timeout = match (start.timeout, config.timeout) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    };
    let deadline = timeout.map(|timeout| rt::now() + timeout);
    Some((head, start.content_type, deadline))
}

/// Takes the calls other cores hand to this server's core.
fn receive_handed(routes: &Rc<Routes>) -> impl Fn(Parcel) + 'static {
    let routes = Rc::downgrade(routes);
    move |parcel| {
        // Once the server is gone, dropping the parcel answers the call.
        let Some(routes) = routes.upgrade() else {
            return;
        };
        if let Some(call) = routes.core.receive(parcel) {
            let ended = call.ended;
            start_call(
                call.head,
                call.stream,
                call.content_type,
                call.deadline,
                &routes,
                || ended,
            );
        }
    }
}

/// Starts a call whose head was checked: on a task of its own, or answered
/// at once when no service serves it. `open` marks the call open until it
/// ends.
pub(super) fn start_call<S: ServerStream, G: 'static>(
    mut head: http::request::Parts,
    mut stream: S,
    content_type: HeaderValue,
    deadline: Option<Instant>,
    routes: &Rc<Routes>,
    open: impl FnOnce() -> G,
) {
    let service = routes.route(head.uri.path()).cloned();
    let call_type = service.as_ref().and_then(|s| s.call_type(head.uri.path()));
    let observed = routes.observer.start(&mut head, call_type);
    let Some(service) = service else {
        let status =
            Status::unimplemented(format!("unknown service {}", service_name(head.uri.path())));
        let answer = trailers_only(StatusCode::OK, content_type, &mut HeaderMap::new(), &status);
        let _ = stream.send_headers(answer, true);
        if let Some(observed) = observed {
            observed.end(&status);
        }
        return;
    };
    rt::spawn(run_call(
        service,
        head,
        observed,
        deadline,
        content_type,
        stream,
        open(),
    ))
    .detach();
}

/// The service part of a path, for error messages.
fn service_name(path: &str) -> &str {
    path.strip_prefix('/')
        .and_then(|p| p.rsplit_once('/'))
        .map_or(path, |(service, _)| service)
}

/// Runs one call until it ends.
async fn run_call<S: ServerStream, G>(
    service: Rc<dyn DynService>,
    head: http::request::Parts,
    observed: Option<ObservedCall>,
    deadline: Option<std::time::Instant>,
    content_type: HeaderValue,
    stream: S,
    // Marks the call open on its connection until it ends.
    _open: G,
) {
    let state = Rc::new(RefCell::new(CallState::new(
        stream,
        content_type,
        DEFAULT_MAX_RECV_MESSAGE_SIZE,
    )));
    state.borrow_mut().observe(observed);
    let handle: Rc<dyn CallHandle> = state.clone();
    let call = Call::new(head, deadline, handle);
    let outcome = drive(&state, deadline, service.call(call)).await;
    // The handler may still hold its request stream; it sees the call ended.
    state.borrow_mut().finish(outcome);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn routes_by_service_name() {
        struct Echo;
        impl Service for Echo {
            async fn call(&self, _call: Call) -> Status {
                Status::ok("")
            }
        }
        let mut routes = Routes::default();
        routes.services.insert("pkg.Echo", Rc::new(Echo));
        assert!(routes.route("/pkg.Echo/Say").is_some());
        assert!(routes.route("/pkg.Echo/").is_some());
        assert!(routes.route("/pkg.Other/Say").is_none());
        assert!(routes.route("pkg.Echo/Say").is_none());
        assert!(routes.route("/x").is_none());
        assert_eq!(service_name("/pkg.Echo/Say"), "pkg.Echo");
        assert_eq!(service_name("/x"), "/x");
    }

    #[test]
    fn temporary_accept_errors() {
        assert!(is_temporary(&io::ErrorKind::ConnectionAborted.into()));
        assert!(!is_temporary(&io::ErrorKind::PermissionDenied.into()));
    }
}
