//! Serving calls over HTTP/3: a QUIC endpoint on the current slot, its
//! connections, and their request streams.

mod connection;
mod endpoint;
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
use crate::routing::{Lane, SlotId};
use crate::rt;
use crate::server::adapter::{Adapted, adapt};
use crate::server::builder::{
    CallSource, Config, Malformed, PeerCerts, Router, SlotRoutes, no_override, prepare,
    refuse_call, start_call,
};
use crate::server::load::SlotLoad;
use crate::server::redirect::{Hinted, Placed, Routed};
use crate::server::relay;
use crate::server::shutdown::{Shutdown, Watch};
use crate::server::slots::Gate;
use crate::server::{Listener, ListenerOptions};
use crate::transport::Error;
use crate::transport::http3::{cid, reuseport};

/// HTTP/3's code for closing a connection without an error.
const H3_NO_ERROR: u32 = 0x100;

impl Router {
    /// Serves over HTTP/3 on UDP `addr`, on the current slot, until the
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
        mut self,
        addr: SocketAddr,
        signal: impl Future<Output = ()>,
    ) -> Result<(), Error> {
        self.on_port(addr)?;
        self.check_settings()?;
        let socket = bind_udp(addr)?;
        self.serve_h3(socket, no_override(signal), Gate::default())
            .await
    }

    /// Serves over HTTP/3 on a UDP socket the application bound itself (for
    /// example with `SO_REUSEPORT`, one per slot), until `signal` completes.
    ///
    /// Then it stops accepting connections, tells every client to open no
    /// more calls (GOAWAY), and returns once the calls in flight have ended.
    pub async fn serve_http3_with_socket(
        self,
        socket: std::net::UdpSocket,
        signal: impl Future<Output = ()>,
    ) -> Result<(), Error> {
        let socket = from_std(socket)?;
        self.serve_h3(socket, no_override(signal), Gate::default())
            .await
    }

    /// Serves over HTTP/3 on a compio UDP socket the application bound
    /// itself, until `signal` completes, as
    /// [`serve_http3_with_socket`](Self::serve_http3_with_socket) does. The
    /// socket belongs to the current slot's runtime.
    pub(in crate::server) async fn serve_h3(
        mut self,
        socket: compio::net::UdpSocket,
        signal: impl Future<Output = Option<Duration>>,
        gate: Gate,
    ) -> Result<(), Error> {
        // An HTTP/3-only server's lane is its UDP port.
        let lane = socket
            .local_addr()
            .map_or(Lane::Portless, |addr| Lane::Port(addr.port()));
        self.routes.slot.set_lane(lane);
        self.check_settings()?;
        let quic = quic_config(&self.config)?;
        let mut routes = self.routes;
        routes.slot.check();
        routes.observer.serve(socket.local_addr().ok());
        routes.authz.serve();
        routes.load = Rc::new(SlotLoad::new(self.config.load_shed));
        let routes = Rc::new(routes);
        // Takes the calls other slots hand to this one, until serving ends.
        let _handed = {
            let weak = Rc::downgrade(&routes);
            routes.slot.serve(move |parcel| {
                if let Some(routes) = weak.upgrade() {
                    crate::server::driver::start_handed(parcel, &routes, ());
                } // coverage: unreachable (race: a handed parcel arrives after the server ended)
            })?
        };
        let mut config = self.config;
        config.start_metrics();
        run(socket, quic, signal, routes, Rc::new(config), gate.pass()).await
    }

    /// Serves h2 on TCP and HTTP/3 on UDP, both on `addr`'s port, with the
    /// same services, on the current slot, until the process ends. h2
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
        mut self,
        addr: SocketAddr,
        signal: impl Future<Output = ()>,
    ) -> Result<(), Error> {
        self.on_port(addr)?;
        self.check_settings()?;
        let (listener, socket) = bind_tcp_and_udp(addr, ListenerOptions::new).await?;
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
    /// The socket belongs to the current slot's runtime.
    async fn serve_with_http3_compio_listeners(
        self,
        listener: Listener,
        socket: compio::net::UdpSocket,
        signal: impl Future<Output = ()>,
    ) -> Result<(), Error> {
        // Boxed, as in `serve_with_listener`: awaited in place, the serving
        // future would sit beside this one's arguments, doubling it.
        Box::pin(self.serve_h2_h3(listener, socket, no_override(signal), Gate::default())).await
    }

    /// Fails if this server's TLS config can't serve QUIC (no TLS 1.3, say):
    /// `PerSlot` checks it before a slot reports ready, so the start fails
    /// rather than the server once it serves.
    pub(in crate::server) fn check_http3(&self) -> Result<(), Error> {
        quic_config(&self.config).map(drop)
    }

    /// [`serve_with_http3_compio_listeners`](Self::serve_with_http3_compio_listeners),
    /// with a signal that may give the shutdown a grace of its own,
    /// overriding [`Server::shutdown_grace`](crate::server::Server::shutdown_grace).
    pub(super) async fn serve_h2_h3(
        mut self,
        listener: Listener,
        socket: compio::net::UdpSocket,
        signal: impl Future<Output = Option<Duration>>,
        gate: Gate,
    ) -> Result<(), Error> {
        self.routes.slot.set_lane(Lane::of(&listener));
        self.check_settings()?;
        let quic = quic_config(&self.config)?;
        // h2 responses point clients at HTTP/3 on this port, for a day.
        let port = socket.local_addr()?.port();
        self.config.alt_svc = HeaderValue::from_str(&format!("h3=\":{port}\"; ma=86400")).ok();
        let (routes, config) = self.ready(Some(&listener));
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
        // h2's slot driver takes the calls other slots hand this one.
        let mut h2 = pin!(crate::server::driver::run_slot(
            Some(listener),
            fired(stop.watch()),
            routes.clone(),
            config.clone(),
            gate.clone(),
        ));
        let opened = gate.opened();
        let mut h3 = pin!(run(
            socket,
            quic,
            fired(stop.watch()),
            routes,
            config,
            opened
        ));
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
pub(super) async fn bind_tcp_and_udp(
    addr: SocketAddr,
    options: impl Fn() -> ListenerOptions,
) -> Result<(Listener, compio::net::UdpSocket), Error> {
    bind_twins(addr, || Listener::bind(addr, options())).await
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
pub(super) fn bind_udp(addr: SocketAddr) -> Result<compio::net::UdpSocket, Error> {
    std::net::UdpSocket::bind(addr)
        .and_then(from_std)
        .map_err(|source| Error::Bind { addr, source })
}

/// Takes over a std UDP socket on the current slot.
pub(super) fn from_std(socket: std::net::UdpSocket) -> std::io::Result<compio::net::UdpSocket> {
    socket.set_nonblocking(true)?;
    // Where the kernel attaches control messages on arrival, a datagram
    // queued before compio-quic turns them on panics the slot that reads
    // it. See `udp`.
    #[cfg(any(target_vendor = "apple", target_os = "freebsd"))]
    udp::prime(&socket)?;
    compio::net::UdpSocket::from_std(socket)
}

/// Binds `slots` UDP sockets on `addr`, one per slot, sharing the port with
/// `SO_REUSEPORT` (with port 0, the port the first one got), for
/// [`Router::serve_http3_with_socket`] on each slot: socket `i` for the
/// server of slot `i`, which names that slot with
/// [`Server::slot`](crate::server::Server::slot).
///
/// On Linux the sockets carry a classic BPF program (no privileges needed)
/// that sends each datagram to the slot its QUIC connection ID names, so a
/// connection stays on its slot when the client's address changes (NAT
/// rebinding), and a steering client can pick its slot. Datagrams that name
/// no slot are spread by the kernel's hash. Elsewhere, or if the program
/// can't attach (logged once), every datagram is hashed, and a client
/// whose address changes may lose its connection.
///
/// Each slot's server must name its slot (with `slot`) and keep
/// [`http3_steering`](crate::server::Server::http3_steering) on. Sockets
/// bound any other way get no steering.
/// [`PerSlot`](crate::server::PerSlot) does all of this for its servers
/// with [`Server::http3`](crate::server::Server::http3).
pub fn bind_http3_per_slot(
    addr: SocketAddr,
    slots: usize,
) -> Result<Vec<std::net::UdpSocket>, Error> {
    let sockets = reuseport::bind(addr, slots).map_err(|source| Error::Bind { addr, source })?;
    if let Some(first) = sockets.first() {
        reuseport::steer(first);
    } // coverage: unreachable (bind always returns at least one socket)
    Ok(sockets)
}

/// The QUIC endpoint of `slot`: it issues connection IDs that name the slot,
/// so a reuseport program sends the connection's datagrams to this slot's
/// socket whatever address the client sends from (`transport::http3::cid`).
/// Without a slot (or past the layout's 65,536), quinn's random IDs.
fn endpoint_config(slot: Option<SlotId>) -> EndpointConfig {
    let mut config = EndpointConfig::default();
    if let Some(slot) = slot.and_then(|slot| u16::try_from(slot.get()).ok()) {
        config.cid_generator(move || Box::new(cid::SlotCids::new(slot)));
    }
    config
}

/// The slot this server's connection IDs name, if they name one.
fn cid_slot(config: &Config, routes: &SlotRoutes) -> Option<SlotId> {
    if !config.http3_steering {
        return None;
    }
    config.http3_slot.or_else(|| routes.slot.slot_id())
}

/// This slot, when a connection's first Initial named it: the client
/// steered the connection here.
fn steered_to(slot: Option<SlotId>, original: &[u8]) -> Option<SlotId> {
    let slot = slot?;
    (cid::decode(original).map(u32::from) == Some(slot.get())).then_some(slot)
}

use self::connection::*;
use self::endpoint::*;

#[cfg(test)]
mod tests;
