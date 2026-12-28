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
use crate::routing::SlotId;
use crate::rt;
use crate::server::adapter::{Adapted, adapt};
use crate::server::builder::{
    Config, Malformed, PeerCerts, Router, SlotRoutes, prepare, refuse_call, serve_relayed,
};
use crate::server::listen_defaults;
use crate::server::load::SlotLoad;
use crate::server::shutdown::{Shutdown, Watch};
use crate::server::slots::Gate;
use crate::server::{Listener, ListenerOptions};
use crate::transport::Error;
use crate::transport::http3::accept_gate::AcceptGate;
use crate::transport::http3::{cid, reuseport};

/// HTTP/3's code for closing a connection without an error.
const H3_NO_ERROR: u32 = 0x100;

impl Router {
    /// Serves HTTP/3 alone, on `socket`, once `gate` opens, until `signal`:
    /// then it stops accepting connections, tells every client to open no
    /// more calls (GOAWAY), and returns once the calls in flight have ended.
    pub(in crate::server) async fn serve_h3(
        self,
        socket: compio::net::UdpSocket,
        signal: impl Future<Output = Option<Duration>>,
        gate: Gate,
    ) -> Result<(), Error> {
        let quic = quic_config(&self.config)?;
        let mut routes = self.routes;
        routes.observer.serve(socket.local_addr().ok());
        routes.authz.serve();
        routes.load = Rc::new(SlotLoad::new(self.config.load_shed));
        routes.read_wait = self.config.handshake_timeout;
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

    /// Fails if this server's TLS config can't serve QUIC (no TLS 1.3, say):
    /// checked before anything is bound.
    pub(in crate::server) fn check_http3(&self) -> Result<(), Error> {
        quic_config(&self.config).map(drop)
    }

    /// Serves h2 on `listener` and HTTP/3 on `socket`, with the same
    /// services, once `gate` opens, until `signal`. h2 responses advertise
    /// HTTP/3 with `alt-svc`, so clients can move to it. One shutdown drains
    /// both.
    pub(super) async fn serve_h2_h3(
        mut self,
        listener: Listener,
        socket: compio::net::UdpSocket,
        signal: impl Future<Output = Option<Duration>>,
        gate: Gate,
    ) -> Result<(), Error> {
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

/// A TCP listener and a UDP socket on `addr`'s port, the UDP socket on IPv6
/// alone for `only_v6`. With port 0, TCP picks the port, which a UDP socket
/// may already hold (TCP and UDP ports are separate; a QUIC client's
/// socket, say): then both close and TCP picks again, up to
/// [`reuseport::PORT_ZERO_ATTEMPTS`] times. A port asked for that is still
/// held is waited for, on either protocol ([`listen_defaults::while_held`]).
pub(super) async fn bind_tcp_and_udp(
    addr: SocketAddr,
    only_v6: bool,
    options: impl Fn() -> ListenerOptions,
) -> Result<(Listener, compio::net::UdpSocket), Error> {
    let wait = listen_defaults::held_port_wait(addr);
    bind_twins(addr, wait, only_v6, || Listener::bind(addr, options())).await
}

/// [`bind_tcp_and_udp`], with `listen` binding each TCP listener on
/// `addr`, and each bind waiting up to `wait` while the port is held.
async fn bind_twins<F>(
    addr: SocketAddr,
    wait: Duration,
    only_v6: bool,
    mut listen: impl FnMut() -> F,
) -> Result<(Listener, compio::net::UdpSocket), Error>
where
    F: Future<Output = std::io::Result<Listener>>,
{
    let mut attempt = 1;
    loop {
        let listener = listen_defaults::while_held(wait, &mut listen)
            .await
            .map_err(|source| Error::Bind { addr, source })?;
        let udp = SocketAddr::new(addr.ip(), listener.local_addr()?.port());
        let bind = move || async move { udp_socket(udp, only_v6) };
        let socket = listen_defaults::while_held(wait, bind).await;
        let in_use = matches!(&socket, Err(error) if error.kind() == std::io::ErrorKind::AddrInUse);
        if !(in_use && addr.port() == 0 && attempt < reuseport::PORT_ZERO_ATTEMPTS) {
            let socket = socket.map_err(|source| Error::Bind { addr: udp, source })?;
            return Ok((listener, socket));
        }
        attempt += 1;
    }
}

/// A UDP socket bound to `addr` for HTTP/3: on IPv6, for both IP versions
/// as the TCP listener, or IPv6 alone for `only_v6`. A port asked for that
/// is still held is waited for ([`listen_defaults::while_held`]).
pub(super) async fn bind_udp(
    addr: SocketAddr,
    only_v6: bool,
) -> Result<compio::net::UdpSocket, Error> {
    let wait = listen_defaults::held_port_wait(addr);
    listen_defaults::while_held(wait, move || async move { udp_socket(addr, only_v6) })
        .await
        .map_err(|source| Error::Bind { addr, source })
}

/// A UDP socket bound to `addr` ([`std_udp_socket`]), taken over on the
/// current slot.
fn udp_socket(addr: SocketAddr, only_v6: bool) -> std::io::Result<compio::net::UdpSocket> {
    std_udp_socket(addr, only_v6).and_then(from_std)
}

/// A std UDP socket bound to `addr`, on IPv6 for both IP versions, or IPv6
/// alone for `only_v6`.
fn std_udp_socket(addr: SocketAddr, only_v6: bool) -> std::io::Result<std::net::UdpSocket> {
    let socket = socket2::Socket::new(
        socket2::Domain::for_address(addr),
        socket2::Type::DGRAM,
        Some(socket2::Protocol::UDP),
    )?;
    listen_defaults::set_ip_versions(&socket, addr, only_v6)?;
    socket.bind(&addr.into())?;
    Ok(socket.into())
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
    routes.slot.slot_id()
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
