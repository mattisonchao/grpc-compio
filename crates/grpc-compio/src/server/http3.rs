//! Serving calls over HTTP/3: a QUIC endpoint on the current core, its
//! connections, and their request streams.

mod stream;

use std::future::{Future, poll_fn};

use std::cell::Cell;
use std::net::SocketAddr;
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use compio::quic::crypto::rustls::QuicServerConfig;
use compio::quic::h3::server::RequestResolver;
use compio::quic::{Endpoint, EndpointConfig, Incoming, ServerConfig, TransportConfig, VarInt};

use self::stream::H3ServerStream;
use crate::codec::Chunk;
use crate::request::ConnectInfo;
use crate::rt;
use crate::server::builder::{Config, PeerCerts, Router, Routes, prepare, start_call};
use crate::server::shutdown::{Shutdown, Watch};
use crate::transport::Error;
use crate::server::relay;

/// HTTP/3's code for closing a connection without an error.
const H3_NO_ERROR: u32 = 0x100;

impl Router {
    /// Serves over HTTP/3 on UDP `addr`, on the current core, until the
    /// process ends.
    ///
    /// HTTP/3 runs over TLS only: it takes the server's
    /// [`tls_config`](crate::transport::Server::tls_config), with ALPN `h3`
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
        let socket =
            std::net::UdpSocket::bind(addr).map_err(|source| Error::Bind { addr, source })?;
        self.serve_http3_with_socket(socket, signal).await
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
        let quic = quic_config(&self.config)?;
        socket.set_nonblocking(true)?;
        let socket = compio::net::UdpSocket::from_std(socket)?;
        let endpoint = Endpoint::new(socket, EndpointConfig::default(), Some(quic), None)?;
        let local = endpoint.local_addr()?;

        let closing = Shutdown::default();
        let routes = Rc::new(self.routes);
        let config = Rc::new(self.config);
        // Takes the calls other cores hand to this one, until serving ends.
        let _handed = {
            let weak = Rc::downgrade(&routes);
            routes.core.serve(move |parcel| {
                if let Some(routes) = weak.upgrade() {
                    crate::transport::driver::start_handed(parcel, &routes);
                }
            })
        };
        {
            let waiter = closing.watch();
            let mut signal = pin!(signal);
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
                if signal.as_mut().poll(cx).is_ready() {
                    closing.fire();
                }
                accepting.as_mut().poll(cx)
            })
            .await;
        }
        closing.fire();
        closing.drained().await;
        endpoint.close(VarInt::from_u32(H3_NO_ERROR), b"");
        let _ = rt::timeout(config.handshake_timeout, endpoint.shutdown()).await;
        Ok(())
    }
}

/// The QUIC settings of the endpoint, from the server's.
fn quic_config(config: &Config) -> Result<ServerConfig, Error> {
    let tls = config
        .tls
        .as_ref()
        .ok_or_else(|| Error::Tls("HTTP/3 needs a TLS config (Server::tls_config)".to_owned()))?;
    let crypto = QuicServerConfig::try_from(tls.rustls_config(crate::transport::http3::ALPN))
        .map_err(|e| Error::Tls(format!("HTTP/3 needs TLS 1.3: {e}")))?;
    let mut transport = TransportConfig::default();
    transport
        .stream_receive_window(VarInt::from_u32(config.initial_stream_window_size))
        .receive_window(VarInt::from_u32(config.initial_connection_window_size));
    if let Some(max) = config.max_concurrent_streams {
        transport.max_concurrent_bidi_streams(VarInt::from_u32(max));
    }
    if let Some(interval) = config.keepalive_interval {
        transport.keep_alive_interval(Some(interval));
    }
    let mut quic = ServerConfig::with_crypto(Arc::new(crypto));
    quic.transport_config(Arc::new(transport));
    Ok(quic)
}

/// Serves the calls of one QUIC connection until the client closes it, or
/// the shutdown starts and its calls end.
async fn serve_connection(
    incoming: Incoming,
    local: SocketAddr,
    routes: Rc<Routes>,
    config: Rc<Config>,
    waiter: Watch,
) {
    let remote = incoming.remote_address();
    let handshake = async {
        let connection = incoming.await.map_err(|e| e.to_string())?;
        let h3 = compio::quic::h3::server::builder()
            .build::<_, Chunk>(connection.clone())
            .await
            .map_err(|e| e.to_string())?;
        Ok::<_, String>((connection, h3))
    };
    let (connection, mut h3) = match waiter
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
    // The client's certificates, when the TLS configuration asks for them.
    let peer_certs = connection
        .peer_identity()
        .map(|certs| std::sync::Arc::new(*certs));
    let shared = Rc::new(Shared {
        info: ConnectInfo {
            local: Some(local),
            remote: Some(remote),
        },
        peer_certs,
        routes,
        config,
    });
    // Ends the calls of the connection once it has gone.
    let gone = Shutdown::default();
    let in_flight = Rc::new(InFlight::default());
    let mut draining = false;
    loop {
        let accepted = {
            let mut accept = pin!(h3.accept());
            poll_fn(|cx| {
                if !draining && waiter.poll_fired(cx).is_ready() {
                    return Poll::Ready(None);
                }
                // Draining, with no call left: done, without waiting for
                // the client to close (it may be gone, and QUIC would wait
                // out its idle timeout).
                if draining && in_flight.is_idle(cx) {
                    return Poll::Ready(Some(Ok(None)));
                }
                accept.as_mut().poll(cx).map(Some)
            })
            .await
        };
        match accepted {
            None => {
                draining = true;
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
    peer_certs: Option<PeerCerts>,
    routes: Rc<Routes>,
    config: Rc<Config>,
}

/// Reads the head of a request and starts its call.
async fn start_request(
    resolver: RequestResolver<compio::quic::Connection, Chunk>,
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
    let (send, recv) = stream.split();
    let window = shared.config.initial_stream_window_size as usize;
    let mut stream = H3ServerStream::new(send, recv, window, gone);
    // The call counts as open on its connection until its response is out.
    stream.hold_until_sent(open);
    let (head, ()) = request.into_parts();
    let Some((mut head, content_type, deadline)) = prepare(
        head,
        &mut stream,
        shared.info,
        shared.peer_certs.as_ref(),
        &shared.config,
    ) else {
        return;
    };
    if !shared
        .routes
        .core
        .admit(&mut head, &mut stream, &content_type)
    {
        return;
    }
    // A call whose key another core owns goes there. Its h3 stream isn't
    // `Send`, so this core keeps it and relays it to the owner's stream.
    if let Some(owner) = shared.routes.core.owner_elsewhere(&mut head) {
        let (relayed, end) = relay::pair();
        let routes = &shared.routes;
        let _ended = routes
            .core
            .hand_off(head, relayed, &content_type, deadline, owner);
        relay::run(end, stream).await;
        return;
    }
    start_call(
        head,
        stream,
        content_type,
        deadline,
        &shared.routes,
        None,
        || (),
    );
}
