use super::*;

/// Dials `endpoint` through `proxy`: connects to the proxy, asks it for a
/// tunnel to the resolved `address` if there is one, else to `host:port`
/// (the proxy resolves the name), and starts TLS and HTTP/2 through it.
pub(super) async fn through_proxy(
    endpoint: &Endpoint,
    proxy: &Proxy,
    address: Option<SocketAddr>,
    host: String,
    port: u16,
    span: &Span,
    log: &Handshakes,
) -> Result<Dialed, Status> {
    let proxied = format!("proxy {}:{}", proxy.host(), proxy.port());
    let proxies = rt::lookup_host(proxy.bare_host(), proxy.port())
        .await
        .map_err(|e| unavailable(format!("resolve {proxied}: {e}")))?;
    let mut last = format!("dial {proxied}: no addresses");
    let mut stream = None;
    for at in proxies {
        tracing::debug!(proxy = %at, "connecting to the proxy");
        // The tunnel runs on this connection, so it gets the endpoint's
        // TCP options.
        match rt::TcpStream::connect_with(at, &endpoint.tcp_options()).await {
            Ok(connected) => {
                stream = Some((connected, at));
                break;
            }
            Err(e) => last = format!("dial {proxied} at {at}: {e}"),
        }
    }
    let (mut stream, remote) = stream.ok_or_else(|| unavailable(last))?;
    crate::transport::tcp_metrics::observe(&mut stream, &log.tcp);
    let local = stream.local_addr();
    let (host, port) = match address {
        Some(address) => (address.ip().to_string(), address.port()),
        None => (host, port),
    };
    let host = match host.parse::<std::net::Ipv6Addr>() {
        Ok(v6) => format!("[{v6}]"),
        Err(_) => host,
    };
    let rest = proxy::tunnel(&mut stream, proxy, &host, port)
        .await
        .map_err(|why| unavailable(format!("{proxied} to {host}:{port}: {why}")))?;
    span.record("peer", display(format_args!("{host}:{port} via {proxied}")));
    tracing::debug!("tunnel open");
    // The connection is to the proxy: channelz reports its address.
    let tunnel = proxy::Prefixed::new(rest, stream);
    let secured = match endpoint.steering() {
        // Steering runs inside the tunnel, to the port it goes to.
        Some(_) => {
            let mut tunnel = tunnel;
            let rest = steer(&mut tunnel, endpoint, port).await?;
            secure(proxy::Prefixed::new(rest, tunnel), endpoint, address, log).await?
        }
        None => secure(tunnel, endpoint, address, log).await?,
    };
    Ok(Dialed::new(secured, Some(local), Some(remote)))
}

/// Steers `io`, a new connection to the server through `port`, to the slot
/// `endpoint` steers to: sends `CONNECT slot-K` and reads the reply up to
/// the end of its head, then records the slot the reply names
/// (`X-Slot-Id`). Gives back what the server sent after the head. Anything
/// but `200` fails the dial, which backs the connection off.
pub(super) async fn steer<I>(io: &mut I, endpoint: &Endpoint, port: u16) -> Result<Bytes, Status>
where
    I: AsyncRead + AsyncWrite + Unpin,
{
    let Some(to) = endpoint.steering() else {
        return Ok(Bytes::new()); // coverage: unreachable (callers steer only when the endpoint steers)
    };
    let slot = to.slot();
    let request = proxy::Handshake::steer_request(slot, port);
    let (rest, answer) = proxy::exchange(io, request)
        .await
        .map_err(|why| unavailable(format!("steering to slot {slot}: {why}")))?;
    // The wire spec: anything but `200` is a failed connection.
    if answer.status() != Some(200) {
        return Err(unavailable(format!(
            "steering to slot {slot}: the server answered {:?}, not 200",
            answer.status()
        )));
    }
    let served = answer.header("x-slot-id").and_then(parse_owner_slot);
    to.served_by(served);
    match served {
        Some(served) if served == slot => tracing::debug!(%slot, "steered"),
        // coverage: unreachable (tracing arg: evaluated only when a subscriber takes the level)
        _ => tracing::debug!(
            %slot,
            served = served.map(display),
            "steered connection served by another slot"
        ),
    }
    Ok(rest)
}

/// Starts HTTP/2 on `io` (connected to `remote`, when it has an address),
/// through TLS or the handshaker when the endpoint has one.
pub(super) async fn secure<I>(
    io: I,
    endpoint: &Endpoint,
    remote: Option<SocketAddr>,
    log: &Handshakes,
) -> Result<(Rc<dyn ClientTransport>, Option<Security>), Status>
where
    I: AsyncRead + AsyncWrite + Unpin + 'static,
{
    if let Some(handshaker) = endpoint.handshaker() {
        let target =
            ConnectTarget::new(endpoint.uri().clone(), remote.into_iter().collect(), false);
        let (io, _) = handshaker
            .get()
            .handshake_boxed(BoxedIo::new(io), &target)
            .await
            .map_err(|e| {
                tracing::debug!(error = %e, "handshake failed");
                unavailable(format!("authentication handshake failed: {e}"))
            })?
            .into_parts();
        tracing::debug!("handshake done");
        // A handshaker leaves `addr` the only field, as plaintext does.
        #[allow(clippy::needless_update)]
        let peer = Peer {
            addr: remote,
            ..Peer::default()
        };
        return Ok((Http2::handshake(io, endpoint, peer).await?, None));
    }
    #[cfg(feature = "tls")]
    if let Some(tls) = endpoint.tls() {
        let handshake = tls.connect(io);
        let connected = match endpoint.get_tls_handshake_timeout() {
            Some(limit) => rt::timeout(limit, handshake).await.unwrap_or_else(|_| {
                Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    format!("the TLS handshake took longer than {limit:?}"),
                ))
            }),
            None => handshake.await,
        };
        let (io, certs) = connected.map_err(|e| {
            tracing::debug!(error = %e, "TLS handshake failed");
            log.push(telemetry::result_of(&e), telemetry::resumption(None));
            unavailable(format!("authentication handshake failed: {e}"))
        })?;
        tracing::debug!("TLS handshake done");
        log.push(telemetry::SUCCESS, io.resumption());
        let security = io.security();
        let peer = Peer {
            addr: remote,
            certs,
        };
        return Ok((Http2::handshake(io, endpoint, peer).await?, Some(security)));
    }
    #[cfg(not(feature = "tls"))]
    let _ = log;
    if endpoint.is_tls() {
        return Err(unavailable(format!(
            "{}: an https endpoint needs a TLS config (Endpoint::tls_config)",
            endpoint.uri()
        )));
    }
    // Without TLS, `addr` is the only field.
    #[allow(clippy::needless_update)]
    let peer = Peer {
        addr: remote,
        ..Peer::default()
    };
    Ok((Http2::handshake(io, endpoint, peer).await?, None))
}
