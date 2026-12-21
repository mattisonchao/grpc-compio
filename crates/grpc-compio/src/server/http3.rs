//! Serving calls over HTTP/3: a QUIC endpoint on the current core, its
//! connections, and their request streams.

mod quic;
mod stream;
#[cfg(unix)]
#[cfg_attr(
    not(any(target_vendor = "apple", target_os = "freebsd")),
    allow(dead_code)
)]
mod udp;

use std::future::{Future, poll_fn};

use std::cell::{Cell, RefCell};
use std::net::SocketAddr;
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use compio::quic::crypto::rustls::QuicServerConfig;
use compio::quic::h3::server::RequestResolver;
use compio::quic::{Endpoint, EndpointConfig, Incoming, ServerConfig, TransportConfig, VarInt};
use http::HeaderValue;

use self::quic::H3Quic;
use self::stream::H3ServerStream;
use crate::channelz::SocketNode;
use crate::codec::Chunk;
use crate::request::ConnectInfo;
use crate::routing::CoreId;
use crate::rt;
use crate::server::adapter::{Adapted, adapt};
use crate::server::builder::{
    CallSource, Config, CoreRoutes, Malformed, PeerCerts, Router, no_override, prepare,
    refuse_call, start_call,
};
use crate::server::load::CoreLoad;
use crate::server::redirect::{Hinted, Placed, Routed};
use crate::server::relay;
use crate::server::shutdown::{Shutdown, Watch};
use crate::server::{Listener, ListenerOptions};
use crate::transport::Error;
use crate::transport::http3::{cid, reuseport};

/// HTTP/3's code for closing a connection without an error.
const H3_NO_ERROR: u32 = 0x100;

impl Router {
    /// Serves over HTTP/3 on UDP `addr`, on the current core, until the
    /// process ends.
    ///
    /// HTTP/3 runs over TLS only: it takes the server's
    /// [`tls_config`](crate::server::Server::tls_config), with ALPN `h3`
    /// instead of `h2`, and fails with [`Error::Tls`] without one.
    pub async fn serve_http3(self, addr: SocketAddr) -> Result<(), Error> {
        self.serve_http3_with_shutdown(addr, std::future::pending())
            .await
    }

    /// Serves over HTTP/3 on UDP `addr` until `signal` completes, then shuts
    /// down gracefully.
    pub async fn serve_http3_with_shutdown(
        self,
        addr: SocketAddr,
        signal: impl Future<Output = ()>,
    ) -> Result<(), Error> {
        self.check_settings()?;
        let socket = bind_udp(addr)?;
        self.serve_http3_with_compio_socket(socket, signal).await
    }

    /// Serves over HTTP/3 on a UDP socket the application bound itself (for
    /// example with `SO_REUSEPORT`, one per core), until `signal` completes.
    ///
    /// Then it stops accepting connections, tells every client to open no
    /// more calls (GOAWAY), and returns once the calls in flight have ended.
    pub async fn serve_http3_with_socket(
        self,
        socket: std::net::UdpSocket,
        signal: impl Future<Output = ()>,
    ) -> Result<(), Error> {
        let socket = from_std(socket)?;
        self.serve_http3_with_compio_socket(socket, signal).await
    }

    /// Serves over HTTP/3 on a compio UDP socket the application bound
    /// itself, until `signal` completes, as
    /// [`serve_http3_with_socket`](Self::serve_http3_with_socket) does. The
    /// socket belongs to the current core's runtime.
    async fn serve_http3_with_compio_socket(
        self,
        socket: compio::net::UdpSocket,
        signal: impl Future<Output = ()>,
    ) -> Result<(), Error> {
        self.check_settings()?;
        let quic = quic_config(&self.config)?;
        let mut routes = self.routes;
        routes.core.check();
        routes.observer.serve(socket.local_addr().ok());
        routes.authz.serve();
        routes.load = Rc::new(CoreLoad::new(self.config.load_shed));
        let routes = Rc::new(routes);
        // Takes the calls other cores hand to this one, until serving ends.
        let _handed = {
            let weak = Rc::downgrade(&routes);
            routes.core.serve(move |parcel| {
                if let Some(routes) = weak.upgrade() {
                    crate::server::driver::start_handed(parcel, &routes);
                } // coverage: unreachable (race: a handed parcel arrives after the server ended)
            })?
        };
        let mut config = self.config;
        config.start_metrics();
        run(socket, quic, no_override(signal), routes, Rc::new(config)).await
    }

    /// Serves h2 on TCP and HTTP/3 on UDP, both on `addr`'s port, with the
    /// same services, on the current core, until the process ends. h2
    /// responses advertise HTTP/3 with `alt-svc`, so clients can move to it.
    ///
    /// HTTP/3 needs the server's
    /// [`tls_config`](crate::server::Server::tls_config); h2 then runs
    /// over TLS too.
    pub async fn serve_with_http3(self, addr: SocketAddr) -> Result<(), Error> {
        self.serve_with_http3_and_shutdown(addr, std::future::pending())
            .await
    }

    /// Serves h2 and HTTP/3 on `addr`'s port until `signal` completes, then
    /// shuts both down gracefully. With port 0, both take a port TCP
    /// picked and no UDP socket holds.
    pub async fn serve_with_http3_and_shutdown(
        self,
        addr: SocketAddr,
        signal: impl Future<Output = ()>,
    ) -> Result<(), Error> {
        self.check_settings()?;
        let (listener, socket) = bind_tcp_and_udp(addr).await?;
        self.serve_with_http3_compio_listeners(listener, socket, signal)
            .await
    }

    /// Serves h2 on `listener` and HTTP/3 on `socket` (which the application
    /// bound, usually on the same port), with the same services, until
    /// `signal` completes. Then one shutdown drains both: neither takes new
    /// connections, both tell clients to open no more calls (GOAWAY), and
    /// this returns once the calls in flight on either have ended.
    pub async fn serve_with_http3_listeners(
        self,
        listener: Listener,
        socket: std::net::UdpSocket,
        signal: impl Future<Output = ()>,
    ) -> Result<(), Error> {
        let socket = from_std(socket)?;
        self.serve_with_http3_compio_listeners(listener, socket, signal)
            .await
    }

    /// Serves h2 on `listener` and HTTP/3 on a compio UDP `socket`, as
    /// [`serve_with_http3_listeners`](Self::serve_with_http3_listeners) does.
    /// The socket belongs to the current core's runtime.
    async fn serve_with_http3_compio_listeners(
        self,
        listener: Listener,
        socket: compio::net::UdpSocket,
        signal: impl Future<Output = ()>,
    ) -> Result<(), Error> {
        // Boxed, as in `serve_with_listener`: awaited in place, the serving
        // future would sit beside this one's arguments, doubling it.
        Box::pin(self.serve_h2_h3(listener, socket, no_override(signal))).await
    }

    /// [`serve_with_http3_compio_listeners`](Self::serve_with_http3_compio_listeners),
    /// with a signal that may give the shutdown a grace of its own,
    /// overriding [`Server::shutdown_grace`](crate::server::Server::shutdown_grace).
    pub(super) async fn serve_h2_h3(
        mut self,
        listener: Listener,
        socket: compio::net::UdpSocket,
        signal: impl Future<Output = Option<Duration>>,
    ) -> Result<(), Error> {
        self.check_settings()?;
        let quic = quic_config(&self.config)?;
        // h2 responses point clients at HTTP/3 on this port, for a day.
        let port = socket.local_addr()?.port();
        self.config.alt_svc = HeaderValue::from_str(&format!("h3=\":{port}\"; ma=86400")).ok();
        let (routes, config) = self.ready(&listener);
        let stop = Shutdown::default();
        // The signal's grace, for both.
        let grace = Cell::new(None);
        let fired = |watch: Watch| {
            let grace = &grace;
            async move {
                let _ = watch.until(std::future::pending::<()>()).await;
                grace.get()
            }
        };
        // h2's core driver takes the calls other cores hand this one.
        let mut h2 = pin!(crate::server::driver::run_core(
            listener,
            fired(stop.watch()),
            routes.clone(),
            config.clone(),
        ));
        let mut h3 = pin!(run(socket, quic, fired(stop.watch()), routes, config));
        let mut signal = pin!(signal);
        let (mut h2_done, mut h3_done) = (None, None);
        let mut signalled = false;
        poll_fn(|cx| {
            if !signalled && let Poll::Ready(override_grace) = signal.as_mut().poll(cx) {
                signalled = true;
                grace.set(override_grace);
                stop.fire();
            }
            if h2_done.is_none()
                && let Poll::Ready(result) = h2.as_mut().poll(cx)
            {
                // One failing (or ending) stops the other.
                stop.fire();
                h2_done = Some(result);
            }
            if h3_done.is_none()
                && let Poll::Ready(result) = h3.as_mut().poll(cx)
            {
                stop.fire();
                h3_done = Some(result);
            }
            if h2_done.is_some() && h3_done.is_some() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
        h2_done.unwrap_or(Ok(())).and(h3_done.unwrap_or(Ok(())))
    }
}

/// A TCP listener and a UDP socket on `addr`'s port. With port 0, TCP picks
/// the port, which a UDP socket may already hold (TCP and UDP ports are
/// separate; a QUIC client's socket, say): then both close and TCP picks
/// again, up to [`reuseport::PORT_ZERO_ATTEMPTS`] times.
async fn bind_tcp_and_udp(addr: SocketAddr) -> Result<(Listener, compio::net::UdpSocket), Error> {
    bind_twins(addr, || Listener::bind(addr, ListenerOptions::new())).await
}

/// [`bind_tcp_and_udp`], with `listen` binding each TCP listener on
/// `addr`.
async fn bind_twins<F>(
    addr: SocketAddr,
    mut listen: impl FnMut() -> F,
) -> Result<(Listener, compio::net::UdpSocket), Error>
where
    F: Future<Output = std::io::Result<Listener>>,
{
    let mut attempt = 1;
    loop {
        let listener = listen()
            .await
            .map_err(|source| Error::Bind { addr, source })?;
        let udp = SocketAddr::new(addr.ip(), listener.local_addr()?.port());
        let socket = bind_udp(udp);
        let in_use = matches!(&socket, Err(Error::Bind { source, .. })
            if source.kind() == std::io::ErrorKind::AddrInUse);
        if !(in_use && addr.port() == 0 && attempt < reuseport::PORT_ZERO_ATTEMPTS) {
            return Ok((listener, socket?));
        }
        attempt += 1;
    }
}

/// A UDP socket bound to `addr` for HTTP/3.
fn bind_udp(addr: SocketAddr) -> Result<compio::net::UdpSocket, Error> {
    std::net::UdpSocket::bind(addr)
        .and_then(from_std)
        .map_err(|source| Error::Bind { addr, source })
}

/// Takes over a std UDP socket on the current core.
pub(super) fn from_std(socket: std::net::UdpSocket) -> std::io::Result<compio::net::UdpSocket> {
    socket.set_nonblocking(true)?;
    // Where the kernel attaches control messages on arrival, a datagram
    // queued before compio-quic turns them on panics the core that reads
    // it. See `udp`.
    #[cfg(any(target_vendor = "apple", target_os = "freebsd"))]
    udp::prime(&socket)?;
    compio::net::UdpSocket::from_std(socket)
}

/// Binds `cores` UDP sockets on `addr`, one per core, sharing the port with
/// `SO_REUSEPORT` (with port 0, the port the first one got), for
/// [`Router::serve_http3_with_socket`] on each core: socket `i` for the
/// server of core `i`, which names that core with
/// [`Server::core`](crate::server::Server::core).
///
/// On Linux the sockets carry a classic BPF program (no privileges needed)
/// that sends each datagram to the core its QUIC connection ID names, so a
/// connection stays on its core when the client's address changes (NAT
/// rebinding), and a steering client can pick its core. Datagrams that name
/// no core are spread by the kernel's hash. Elsewhere, or if the program
/// can't attach (logged once), every datagram is hashed, and a client
/// whose address changes may lose its connection.
///
/// Each core's server must name its core (with `core`) and keep
/// [`http3_steering`](crate::server::Server::http3_steering) on. Sockets
/// bound any other way get no steering.
/// [`PerCore::serve_http3`](crate::server::PerCore::serve_http3)
/// does all of this.
pub fn bind_http3_per_core(
    addr: SocketAddr,
    cores: usize,
) -> Result<Vec<std::net::UdpSocket>, Error> {
    let sockets = reuseport::bind(addr, cores).map_err(|source| Error::Bind { addr, source })?;
    if let Some(first) = sockets.first() {
        reuseport::steer(first);
    } // coverage: unreachable (bind always returns at least one socket)
    Ok(sockets)
}

/// The QUIC endpoint of `core`: it issues connection IDs that name the core,
/// so a reuseport program sends the connection's datagrams to this core's
/// socket whatever address the client sends from (`transport::http3::cid`).
/// Without a core (or past the layout's 65,536), quinn's random IDs.
fn endpoint_config(core: Option<CoreId>) -> EndpointConfig {
    let mut config = EndpointConfig::default();
    if let Some(core) = core.and_then(|core| u16::try_from(core.get()).ok()) {
        config.cid_generator(move || Box::new(cid::CoreCids::new(core)));
    }
    config
}

/// The core this server's connection IDs name, if they name one.
fn cid_core(config: &Config, routes: &CoreRoutes) -> Option<CoreId> {
    if !config.http3_steering {
        return None;
    }
    config.http3_core.or_else(|| routes.core.core_id())
}

/// This core, when a connection's first Initial named it: the client
/// steered the connection here.
fn steered_to(core: Option<CoreId>, original: &[u8]) -> Option<CoreId> {
    let core = core?;
    (cid::decode(original).map(u32::from) == Some(core.get())).then_some(core)
}

/// Serves HTTP/3 on `socket` until `signal` completes, then drains. The
/// signal may give the shutdown a grace, overriding the server's; once it
/// has passed, the calls still running are cancelled.
async fn run(
    socket: compio::net::UdpSocket,
    quic: ServerConfig,
    signal: impl Future<Output = Option<Duration>>,
    routes: Rc<CoreRoutes>,
    config: Rc<Config>,
) -> Result<(), Error> {
    let endpoint = Endpoint::new(
        socket,
        endpoint_config(cid_core(&config, &routes)),
        Some(quic),
        None,
    )?;
    let local = endpoint.local_addr()?;
    let closing = Shutdown::default();
    // When the calls still running are cancelled, once the shutdown starts
    // with a grace.
    let mut cancel_at = None;
    {
        let waiter = closing.watch();
        let mut signal = pin!(signal);
        let mut signalled = false;
        let mut accepting = pin!(async {
            while let Some(Some(incoming)) = waiter.until(endpoint.wait_incoming()).await {
                let connection = serve_connection(
                    incoming,
                    local,
                    routes.clone(),
                    config.clone(),
                    closing.watch(),
                );
                rt::spawn(connection).detach();
            }
        });
        poll_fn(|cx| {
            // A handler's panic, with HandlerPanics::Propagate, ends serving.
            routes.panicked.resume(cx);
            if !signalled && let Poll::Ready(grace) = signal.as_mut().poll(cx) {
                signalled = true;
                // Noted before the connections hear of the shutdown.
                let grace = grace.or(config.shutdown_grace);
                routes.stop.start(grace);
                cancel_at = grace.map(|grace| rt::now() + grace);
                closing.fire();
            }
            accepting.as_mut().poll(cx)
        })
        .await;
    }
    closing.fire();
    {
        let mut drained = pin!(closing.drained());
        let mut cancel = pin!(cancel_at.map(rt::sleep_until));
        poll_fn(|cx| {
            if let Some(sleeping) = cancel.as_mut().as_pin_mut()
                && sleeping.poll(cx).is_ready()
            {
                cancel.set(None);
                tracing::debug!("the shutdown's grace passed: cancelling the HTTP/3 calls");
                routes.stop.cancel();
            }
            drained.as_mut().poll(cx)
        })
        .await;
    }
    endpoint.close(VarInt::from_u32(H3_NO_ERROR), b"");
    let _ = rt::timeout(config.handshake_timeout, endpoint.shutdown()).await;
    Ok(())
}

/// The QUIC settings of the endpoint, from the server's.
fn quic_config(config: &Config) -> Result<ServerConfig, Error> {
    let tls = config
        .tls
        .as_ref()
        .ok_or_else(|| Error::Tls("HTTP/3 needs a TLS config (Server::tls_config)".to_owned()))?;
    let mut rustls = tls.rustls_config(crate::transport::http3::ALPN);
    // QUIC takes early data unbounded (flow control bounds it) or not at
    // all.
    rustls.max_early_data_size = if config.http3_early_data { u32::MAX } else { 0 };
    let crypto = QuicServerConfig::try_from(rustls)
        .map_err(|e| Error::Tls(format!("HTTP/3 needs TLS 1.3: {e}")))?;
    let mut transport = TransportConfig::default();
    transport
        .stream_receive_window(VarInt::from_u32(config.initial_stream_window_size))
        .receive_window(VarInt::from_u32(config.initial_connection_window_size));
    if let Some(max) = config.max_concurrent_streams {
        transport.max_concurrent_bidi_streams(VarInt::from_u32(max));
    }
    if let Some(interval) = config.keepalive_interval {
        // quinn arms its own timer for it: keep it within what timers take.
        transport.keep_alive_interval(Some(interval.min(crate::util::LONGEST_TIMER)));
    }
    config.http3_quic.apply(&mut transport);
    let mut quic = ServerConfig::with_crypto(Arc::new(crypto));
    quic.transport_config(Arc::new(transport));
    // Connection migration (RFC 9000 §9): a client whose address changes,
    // by a NAT rebinding or a move to another network, keeps its
    // connection; QUIC validates the new path before trusting it with more
    // than it received. Calls see the new address (`H3Quic::remote_address`),
    // and steering keeps the connection on its core by connection ID.
    quic.migration(true);
    Ok(quic)
}

/// Serves the calls of one QUIC connection until the client closes it, or
/// the shutdown starts and its calls end.
async fn serve_connection(
    incoming: Incoming,
    local: SocketAddr,
    routes: Rc<CoreRoutes>,
    config: Rc<Config>,
    waiter: Watch,
) {
    let remote = incoming.remote_address();
    let steered = steered_to(cid_core(&config, &routes), &incoming.orig_dst_cid());
    let handshake = async {
        let connection = if config.http3_early_data {
            // Serves the connection before its handshake completes, so the
            // client's 0-RTT requests can run (`start_request` holds those
            // that aren't safe to repeat).
            let mut connecting = incoming.accept().map_err(|e| e.to_string())?;
            // The client's transport parameters, and with them the streams
            // we may open, come with the end of its ClientHello, which can
            // take more than one datagram (a post-quantum key share does).
            // quinn applies them without a stream-limit event, so h3 opening
            // its control stream before they are in would wait for good.
            // Waiting for the whole ClientHello costs no round trip.
            connecting
                .handshake_data()
                .await
                .map_err(|e| e.to_string())?; // coverage: unreachable (race: the client goes before its ClientHello completes)
            match connecting.into_0rtt() {
                Ok(connection) => connection,
                Err(connecting) => connecting.await.map_err(|e| e.to_string())?, // coverage: unreachable (`into_0rtt` always succeeds on a server connection)
            }
        } else {
            incoming.await.map_err(|e| e.to_string())?
        };
        let quic = H3Quic::new(connection.clone());
        let h3 = compio::quic::h3::server::builder()
            .max_field_section_size(u64::from(config.header_limits.hard()))
            .build::<_, Chunk>(quic.clone())
            .await
            .map_err(|e| e.to_string())?; // coverage: unreachable (race: the connection dies between the handshake and SETTINGS)
        Ok::<_, String>((connection, quic, h3))
    };
    let (connection, quic, mut h3) = match waiter
        .until(rt::timeout(config.handshake_timeout, handshake))
        .await
    {
        None => return,
        Some(Ok(Ok(connected))) => connected,
        Some(Ok(Err(error))) => {
            tracing::debug!(%remote, %error, "HTTP/3 handshake failed");
            return;
        }
        Some(Err(_)) => {
            tracing::debug!(%remote, "no HTTP/3 handshake in time");
            return;
        }
    };
    let early_data = config.http3_early_data;
    let shared = Rc::new(Shared {
        steered,
        socket: routes.observer.open_socket(Some(local), Some(remote)),
        info: ConnectInfo {
            local: Some(local),
            remote: Some(remote),
            auth: crate::credentials::AuthInfo::TLS,
            ..ConnectInfo::default()
        },
        peer_certs: RefCell::new(None),
        handshaken: Shutdown::default(),
        quic,
        routes,
        config,
    });
    if early_data {
        // The handshake may still be running: its end releases the calls
        // held for it, and brings the client's certificates.
        let shared = shared.clone();
        let connection = connection.clone();
        rt::spawn(async move {
            if connection.accepted_0rtt().await.is_ok() {
                shared.handshake_completed(&connection);
            }
        })
        .detach();
    } else {
        shared.handshake_completed(&connection);
    }
    // Ends the calls of the connection once it has gone.
    let gone = Shutdown::default();
    let in_flight = Rc::new(InFlight::default());
    let mut draining = false;
    // Draining with no call left: until when the client may still close the
    // connection itself.
    let mut grace = None;
    loop {
        let accepted = {
            let mut accept = pin!(h3.accept());
            poll_fn(|cx| {
                if !draining && waiter.poll_fired(cx).is_ready() {
                    return Poll::Ready(None);
                }
                // Draining, with no call left. Closing the connection now
                // would drop what QUIC hasn't delivered yet, such as the
                // tail of the last response, so the client gets a moment to
                // close it once it has everything (accept then ends). A
                // client that went away holds the shutdown for that moment,
                // not QUIC's idle timeout.
                if draining && in_flight.is_idle(cx) {
                    let grace = grace.get_or_insert_with(|| Box::pin(rt::sleep(CLOSE_GRACE)));
                    if grace.as_mut().poll(cx).is_ready() {
                        return Poll::Ready(Some(Ok(None)));
                    }
                } else {
                    grace = None;
                }
                accept.as_mut().poll(cx).map(Some)
            })
            .await
        };
        match accepted {
            None => {
                draining = true;
                // coverage: unreachable (race: the connection closes mid-shutdown, so GOAWAY fails)
                if let Err(error) = h3.shutdown(0).await {
                    tracing::debug!(%remote, %error, "HTTP/3 GOAWAY failed");
                    break;
                }
            }
            Some(Ok(Some(resolver))) => {
                let open = CallOpen::new(&in_flight);
                let request = start_request(resolver, shared.clone(), gone.watch(), open);
                rt::spawn(request).detach();
            }
            Some(Ok(None)) => break,
            Some(Err(error)) => {
                tracing::debug!(%remote, %error, "HTTP/3 connection ended");
                break;
            }
        }
    }
    gone.fire();
    connection.close(VarInt::from_u32(H3_NO_ERROR), b"");
}

/// How long a draining connection with no call left waits for the client to
/// close it. `Connection::closed` can't bound this wait: dropping it before
/// it completes cancels the task that drives the connection.
const CLOSE_GRACE: std::time::Duration = std::time::Duration::from_secs(1);

/// The calls of one connection that haven't ended, from their request
/// stream's arrival.
#[derive(Default)]
struct InFlight {
    count: Cell<usize>,
    waker: Cell<Option<Waker>>,
}

impl InFlight {
    /// Whether no call is open; otherwise wakes `cx` when one ends.
    fn is_idle(&self, cx: &mut Context<'_>) -> bool {
        if self.count.get() == 0 {
            return true;
        }
        self.waker.set(Some(cx.waker().clone()));
        false
    }
}

/// Counts a call as open on its connection until dropped.
struct CallOpen(Rc<InFlight>);

impl CallOpen {
    fn new(in_flight: &Rc<InFlight>) -> Self {
        in_flight.count.set(in_flight.count.get() + 1);
        CallOpen(in_flight.clone())
    }
}

impl Drop for CallOpen {
    fn drop(&mut self) {
        self.0.count.set(self.0.count.get() - 1);
        if let Some(waker) = self.0.waker.take() {
            waker.wake();
        }
    }
}

/// What the calls of one connection share.
struct Shared {
    info: ConnectInfo,
    /// This core, when the client steered the connection here: its
    /// Initial named this core in our connection-ID layout.
    steered: Option<CoreId>,
    /// The client's certificates, when the TLS configuration asks for
    /// them: known once the handshake has completed.
    peer_certs: RefCell<Option<PeerCerts>>,
    /// Fires when the TLS handshake has completed: at once without early
    /// data. A replay of a client's 0-RTT data never completes it.
    handshaken: Shutdown,
    /// The connection in channelz, when the server reports to it.
    socket: Option<SocketNode>,
    /// Hands each call the watch on its response stream.
    quic: H3Quic,
    routes: Rc<CoreRoutes>,
    config: Rc<Config>,
}

impl Shared {
    fn handshake_completed(&self, connection: &compio::quic::Connection) {
        *self.peer_certs.borrow_mut() = connection
            .peer_identity()
            .map(|certs| std::sync::Arc::new(*certs));
        self.handshaken.fire();
    }

    /// Ready once the handshake has completed, or with `false` once the
    /// connection has gone (`gone`) first.
    async fn handshake(&self, gone: &Watch) -> bool {
        let handshaken = self.handshaken.watch();
        poll_fn(|cx| {
            if handshaken.poll_fired(cx).is_ready() {
                return Poll::Ready(true);
            }
            gone.poll_fired(cx).map(|()| false)
        })
        .await
    }
}

/// Reads the head of a request and starts its call.
async fn start_request(
    resolver: RequestResolver<H3Quic, Chunk>,
    shared: Rc<Shared>,
    gone: Watch,
    open: CallOpen,
) {
    let (request, stream) = match resolver.resolve_request().await {
        Ok(resolved) => resolved,
        Err(error) => {
            tracing::debug!(remote = ?shared.info.remote, %error, "bad HTTP/3 request");
            return;
        }
    };
    // A request in 0-RTT early data may be an attacker's replay: only a
    // method safe to repeat runs before the handshake completes, which a
    // replay never does. Any other call waits for it (at once, unless the
    // server takes early data), and then has the client's certificates.
    let runs_early = shared.quic.take_early(stream.id())
        && shared.routes.is_idempotent(
            request.uri().authority().map(|a| a.as_str()),
            request.uri().path(),
        );
    if !runs_early && !shared.handshake(&gone).await {
        return; // coverage: unreachable (a replay rustls refuses needs a forged ticket)
    }
    let watches = shared.quic.claim(stream.id());
    let (send, recv) = stream.split();
    let window = shared.config.initial_stream_window_size as usize;
    let mut stream = H3ServerStream::new(send, recv, window, gone, watches);
    // The call counts as open on its connection until its response is out.
    stream.hold_until_sent(open);
    let (mut head, ()) = request.into_parts();
    let Adapted::Call(stream) = adapt(shared.config.adapter.as_ref(), &mut head, stream) else {
        return;
    };
    // The client's address as of this call: a migrated or rebound
    // connection has moved since it was accepted.
    let info = ConnectInfo {
        remote: Some(shared.quic.remote_address()),
        ..shared.info
    };
    let Some((mut head, mut stream, content_type, deadline)) = prepare(
        head,
        stream,
        Malformed::AtOnce,
        info,
        shared.peer_certs.borrow().as_ref(),
        None,
        &shared.config,
    ) else {
        return;
    };
    // The server's call filter decides before the call goes anywhere.
    if let Err(status) = shared.routes.filter(None, &head) {
        refuse_call(head, stream, content_type, status, &shared.routes);
        return;
    }
    // Core routing: a call whose key another core owns goes there. Its h3
    // stream isn't `Send`, so this core keeps it and relays it to the
    // owner's stream.
    let routes = &shared.routes;
    let placed = match routes.core.route(&mut head, shared.steered) {
        Routed::Placed(placed) => placed,
        Routed::Reject(status) => {
            routes.core.reject(&mut stream, &content_type, &status);
            return;
        }
        Routed::Resolve(resolve) => routes.core.resolve(resolve, deadline).await,
    };
    let hint = match placed {
        Placed::Run { hint } => hint,
        Placed::Move(owner) => {
            let (relayed, end) = relay::pair();
            let _ended = routes
                .core
                .hand_off(head, relayed, &content_type, deadline, owner);
            relay::run(end, stream).await;
            return;
        }
    };
    start_call(
        head,
        Hinted::new(stream, hint),
        content_type,
        deadline,
        &shared.routes,
        CallSource {
            parent: None,
            socket: shared.socket.as_ref(),
        },
        || (),
    );
}

#[cfg(test)]
mod tests;
