use super::*;

/// Serves HTTP/3 on `socket` until `signal` completes, then drains. The
/// signal may give the shutdown a grace, overriding the server's; once it
/// has passed, the calls still running are cancelled.
pub(super) async fn run(
    socket: compio::net::UdpSocket,
    quic: ServerConfig,
    signal: impl Future<Output = Option<Duration>>,
    routes: Rc<SlotRoutes>,
    config: Rc<Config>,
    ready: impl Future<Output = ()>,
) -> Result<(), Error> {
    ready.await;
    let endpoint = Endpoint::new(
        socket,
        endpoint_config(cid_slot(&config, &routes)),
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
        // Polled whenever this task wakes, which it shares with HTTP/2 when
        // both are served (see `AcceptGate`).
        let mut gate = AcceptGate::default();
        let mut accepting = pin!(async {
            loop {
                let next =
                    poll_fn(|cx| gate.poll(cx, |cx| pin!(endpoint.wait_incoming()).poll(cx)));
                let Some(Some(incoming)) = waiter.until(next).await else {
                    break;
                };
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
        let mut cancel = pin!(cancel_at.map(rt::sleep_until));
        poll_fn(|cx| {
            if let Some(sleeping) = cancel.as_mut().as_pin_mut()
                && sleeping.poll(cx).is_ready()
            {
                cancel.set(None);
                tracing::debug!("the shutdown's grace passed: cancelling the HTTP/3 calls");
                routes.stop.cancel();
            }
            // The handlers of shielded services may outlive their
            // connections: they are waited for too.
            std::task::ready!(closing.poll_drained(cx));
            routes.stop.poll_shielded(cx)
        })
        .await;
    }
    endpoint.close(VarInt::from_u32(H3_NO_ERROR), b"");
    let _ = rt::timeout(config.handshake_timeout, endpoint.shutdown()).await;
    Ok(())
}

/// The QUIC settings of the endpoint, from the server's.
pub(super) fn quic_config(config: &Config) -> Result<ServerConfig, Error> {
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
    // and steering keeps the connection on its slot by connection ID.
    quic.migration(true);
    Ok(quic)
}
