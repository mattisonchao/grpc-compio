use super::*;

/// The task of one accepted connection: CONNECT steering when the server
/// routes calls, then TLS when configured, then HTTP/2. `steered`: another
/// slot already steered it here. `ended` tells the slot when the task is
/// over.
pub(super) async fn connection_task(
    accepted: Accepted,
    steered: Option<SlotId>,
    routes: Rc<SlotRoutes>,
    config: Rc<Config>,
    goaway: Watch,
    ended: EndedGuard,
) {
    let _ended = ended;
    tracing::debug!(steered = steered.map(display), "connection accepted");
    // compio-sim's RPC faults (`rt::sim::fault`): the connection is closed,
    // held without a word, delayed, or told to go away once HTTP/2 starts.
    #[cfg(compio_sim)]
    let (goaway, _slot_goaway) = {
        use crate::rt::sim::fault::{self, Act};
        match fault::server_connection() {
            None | Some(Act::Fail(_)) => (goaway, None),
            Some(Act::Reset(_)) => return,
            Some(Act::Wait(None)) => {
                let _held = accepted;
                goaway.until(std::future::pending::<()>()).await;
                return;
            }
            Some(Act::Wait(Some(delay))) => {
                if goaway.until(rt::sleep(delay)).await.is_none() {
                    return;
                }
                (goaway, None)
            }
            Some(Act::GoAway) => {
                // The slot's watch stays, so its drain counts this connection.
                let gone = Shutdown::default();
                let fired = gone.watch();
                gone.fire();
                (fired, Some(goaway))
            }
        }
    };
    let is_local = accepted.is_local();
    let Accepted {
        conn: stream,
        mut info,
        custom,
    } = accepted;
    // Only TCP connections the server accepted itself are steered.
    let (mut stream, steered) = match (stream, routes.slot.steering()) {
        (Conn::Tcp(tcp), Some(slot)) if steered.is_none() && !custom => {
            match steering::steer(tcp, slot, routes.slot.lane(), &goaway).await {
                Steered::Here(stream, steered) => (stream, steered),
                Steered::Gone => return,
            }
        }
        (stream, _) => (stream, steered),
    };
    // Counted once, by the slot that serves it (gRFC A80).
    if let Conn::Tcp(tcp) = &mut stream {
        crate::transport::tcp_metrics::observe(tcp, &config.metrics);
    }
    if config.local_only {
        if !is_local {
            tracing::debug!(remote = ?info.remote, "refused: local credentials need a local peer");
            return;
        }
        info.auth = AuthInfo::local(info.remote.is_some());
    }
    let admission = match &config.gate {
        Some(gate) => gate.0.admit(&IncomingConnection::of(&info)),
        None => Admission::default(),
    };
    if admission.refused {
        tracing::debug!(remote = ?info.remote, "refused by the connection gate");
        return;
    }
    #[cfg_attr(not(all(feature = "tls", feature = "http1")), allow(unused_mut))]
    let mut conn = PerConnection {
        filter: admission.filter,
        drain: admission.drain,
        steered,
        #[cfg(feature = "http1")]
        alpn_http1: None,
    };
    // The handshaker secures what the gate leaves to the server.
    let handshake = matches!(admission.tls, TlsChoice::Server);
    #[cfg(feature = "tls")]
    let tls = match admission.tls {
        TlsChoice::Server => config.tls.clone(),
        TlsChoice::Plaintext => None,
        TlsChoice::Tls(tls) => Some(tls.0),
    };
    #[cfg(not(feature = "tls"))]
    let _ = admission.tls;
    #[cfg(feature = "tls")]
    if let Some(tls) = tls {
        info.auth = AuthInfo::TLS;
        let accept = async {
            #[cfg(feature = "http1")]
            if routes.http.is_some() {
                let (io, certs) = tls.accept_http1_only(stream).await?;
                return Ok((io, certs, Some(true)));
            }
            #[cfg(feature = "http1")]
            if config.accept_http1 {
                return tls.accept_with_http1(stream).await;
            }
            let (io, certs) = tls.accept(stream).await?;
            Ok::<_, io::Error>((io, certs, None))
        };
        let handshake = rt::timeout(tls.timeout(), accept);
        use crate::metrics::SERVER_TLS_HANDSHAKES;
        use crate::transport::tls::telemetry;
        // Each handshake that ends is counted (gRFC A118); one the server
        // gave up on as it shut down is not.
        let count = |result: &str, resumed: &str| {
            config
                .metrics
                .add_counter(&SERVER_TLS_HANDSHAKES, 1, &[result], &[resumed]);
        };
        let full = telemetry::resumption(None);
        let (io, certs, alpn_http1) = match goaway.until(handshake).await {
            None => {
                tracing::debug!(reason = "the server is shutting down", "connection closed");
                return;
            }
            Some(Ok(Ok(accepted))) => {
                tracing::debug!("TLS handshake done");
                count(telemetry::SUCCESS, accepted.0.resumption());
                accepted
            }
            Some(Ok(Err(error))) => {
                // A scanner or a broken client: not the server's problem,
                // so not a warning.
                tracing::debug!(%error, "TLS handshake failed");
                count(telemetry::result_of(&error), full);
                return;
            }
            Some(Err(_)) => {
                tracing::debug!("no TLS handshake in time");
                count(telemetry::HANDSHAKE_TIMEOUT, full);
                return;
            }
        };
        #[cfg(feature = "http1")]
        {
            conn.alpn_http1 = alpn_http1;
        }
        #[cfg(not(feature = "http1"))]
        let _: Option<bool> = alpn_http1;
        let security = Some(io.security());
        return run_connection(
            io,
            info,
            Secured {
                certs,
                extensions: None,
            },
            security,
            conn,
            routes,
            config,
            goaway,
        )
        .await;
    }
    if let Some(handshaker) = config.handshaker.as_ref().filter(|_| handshake) {
        info.auth = handshaker.auth_info();
        let handshaker = handshaker.get();
        let peer = IncomingConnection::of(&info);
        let handshake = rt::timeout(
            config.handshake_timeout,
            handshaker.handshake_boxed(BoxedIo::new(stream), &peer),
        );
        let (io, extensions) = match goaway.until(handshake).await {
            None => {
                tracing::debug!(reason = "the server is shutting down", "connection closed");
                return;
            }
            Some(Ok(Ok(secured))) => {
                tracing::debug!("handshake done");
                secured.into_parts()
            }
            Some(Ok(Err(error))) => {
                tracing::debug!(%error, "handshake failed");
                return;
            }
            Some(Err(_)) => {
                tracing::debug!("no handshake in time");
                return;
            }
        };
        let secured = Secured {
            certs: None,
            extensions: (!extensions.is_empty()).then_some(extensions),
        };
        return run_connection(io, info, secured, None, conn, routes, config, goaway).await;
    }
    run_connection(
        stream,
        info,
        Secured::default(),
        None,
        conn,
        routes,
        config,
        goaway,
    )
    .await;
}

/// Runs one connection: [`run_h2`], then closes it without leaving what
/// the client sent unread (see [`linger`]).
#[allow(clippy::too_many_arguments)]
pub(super) async fn run_connection<I>(
    io: I,
    info: ConnectInfo,
    secured: Secured,
    security: Option<Security>,
    conn: PerConnection,
    routes: Rc<SlotRoutes>,
    config: Rc<Config>,
    goaway: Watch,
) where
    I: AsyncRead + AsyncWrite + Unpin + 'static,
{
    #[cfg_attr(not(feature = "http1"), allow(unused_mut))]
    let (mut io, closing) = linger::Shared::new(io);
    #[cfg(feature = "http1")]
    if routes.http.is_some() {
        let peer = super::super::http1::Peer {
            info,
            certs: secured.certs.as_ref(),
            extensions: secured.extensions.as_ref(),
            socket: None,
            filter: conn.filter.as_deref(),
        };
        super::super::http_server::serve_connection(io, peer, &routes, &config, &goaway).await;
        linger::close(closing).await;
        return;
    }
    #[cfg(feature = "http1")]
    if config.accept_http1 {
        use super::super::http1::{Prefixed, Protocol};

        // TLS may have settled it (ALPN); otherwise the first bytes tell.
        let known = match conn.alpn_http1 {
            Some(true) => Some(Protocol::Http1),
            Some(false) => Some(Protocol::Http2),
            None => None,
        };
        let (protocol, prefix) = match known {
            Some(protocol) => (protocol, bytes::BytesMut::new()),
            None => {
                let sniffed = rt::timeout(
                    config.handshake_timeout,
                    super::super::http1::sniff(&mut io),
                );
                match goaway.until(sniffed).await {
                    Some(Ok(Ok(sniffed))) => sniffed,
                    None | Some(Err(_)) | Some(Ok(Err(_))) => {
                        // Nothing was sent on it: closed at once, no linger.
                        tracing::debug!("connection closed before its protocol was known");
                        return;
                    }
                }
            }
        };
        let lingers = match protocol {
            Protocol::Http2 => {
                let io = Prefixed::new(prefix, io);
                run_h2(io, info, secured, security, conn, routes, config, goaway).await
            }
            Protocol::Http1 => {
                let peer = super::super::http1::Peer {
                    info,
                    certs: secured.certs.as_ref(),
                    extensions: secured.extensions.as_ref(),
                    socket: None,
                    filter: conn.filter.as_deref(),
                };
                super::super::http1::serve(io, prefix, peer, &routes, &config, &goaway).await;
                true
            }
        };
        if lingers {
            linger::close(closing).await;
        }
        return;
    }
    // Only a connection that got past the HTTP/2 handshake lingers (#155).
    if run_h2(io, info, secured, security, conn, routes, config, goaway).await {
        linger::close(closing).await;
    }
}
